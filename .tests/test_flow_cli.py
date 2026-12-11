import json
import re
import sys
from contextlib import nullcontext

import httpx
import pytest

from pgpy import PGPMessage
from psycopg.errors import (
    InsufficientPrivilege,
    InvalidPassword,
)
from unittest.mock import Mock

from wa_agents import flows


@pytest.fixture
def cli( monkeypatch, tmp_path) :
    
    path = tmp_path / "support.json"
    path.write_text('{"version": "7.1", "screens": []}', encoding = "utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        [ "flows", "--waba-id", "123", "--flow-json", str(path) ],
    )
    monkeypatch.setenv( "WA_TOKEN", "test-token")
    provision = Mock(return_value = { "waba_id" : "123", "provisioned_at" : "now" })
    post      = Mock()
    get       = Mock(return_value = httpx.Response( 200, json = {}))
    monkeypatch.setattr( flows, "provision_flow_waba", provision)
    monkeypatch.setattr( flows.httpx, "post", post)
    monkeypatch.setattr( flows.httpx, "get", get)
    
    return path, provision, post


def test_cli_creates_and_publishes_without_rotating_key( cli, capsys) -> None :
    
    path, provision, post = cli
    post.side_effect = [
        httpx.Response( 200, json = { "id" : "456", "validation_errors" : [] }),
        httpx.Response( 200, json = { "success" : True }),
    ]
    flows.main()
    
    provision.assert_not_called()
    create, publish = post.call_args_list
    assert create.kwargs["url"] == f"{flows.META_GRAPH_API_URL}/123/flows"
    assert create.kwargs["headers"]["Authorization"] == "Bearer test-token"
    assert create.kwargs["json"] == {
        "name"       : "support",
        "categories" : [ "OTHER" ],
        "flow_json"  : path.read_text(encoding = "utf-8"),
        "publish"    : False,
    }
    assert publish.kwargs["url"] == f"{flows.META_GRAPH_API_URL}/456/publish"
    output = capsys.readouterr()
    assert "456" in output.err
    assert json.loads(output.out)["flow_status"] == "PUBLISHED"


@pytest.mark.parametrize( "trailing_slash", [ "", "/" ])
def test_cli_combines_provisioning_and_endpoint_flow(
    cli,
    capsys,
    trailing_slash : str,
) -> None :
    
    path, provision, post = cli
    path.write_text('{"data_api_version": "3.0", "screens": []}', encoding = "utf-8")
    sys.argv.extend([
        "--phone-number-id", "111",
        "--phone-number-id", "222",
        "--flow-name", "Support v2",
        "--flow-category", "CUSTOMER_SUPPORT",
        "--flow-category", "CONTACT_US",
        "--endpoint-base-uri", f"https://example.com/flows{trailing_slash}",
    ])
    post.side_effect = [
        httpx.Response( 400, text = "Invalid JSON"),
        httpx.Response( 200, json = { "id" : "456" }),
        httpx.Response( 200, json = { "success" : True }),
    ]
    flows.main()
    
    provision.assert_called_once_with(
        "123", [ "111", "222" ], manual_db_fallback = True, stored_public_key = None,
    )
    probe, create, _publish = post.call_args_list
    assert probe.args == ("https://example.com/flows/123",)
    assert probe.kwargs["content"] == b"{"
    payload = create.kwargs["json"]
    assert payload["name"] == "Support v2"
    assert payload["categories"] == [ "CUSTOMER_SUPPORT", "CONTACT_US" ]
    assert payload["endpoint_uri"] == "https://example.com/flows/123"
    output = capsys.readouterr()
    assert "Flow endpoint URI: https://example.com/flows/123" in output.err
    result = json.loads(output.out)
    assert result["provisioned_at"] == "now"
    assert result["flow_id"] == "456"
    assert result["endpoint_uri"] == "https://example.com/flows/123"


def test_cli_preserves_key_only_command( cli, capsys) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [ "flows", "--waba-id", "123", "--phone-number-id", "111" ]
    flows.main()
    
    provision.assert_called_once_with(
        "123", [ "111" ], manual_db_fallback = True, stored_public_key = None,
    )
    post.assert_not_called()
    assert json.loads(capsys.readouterr().out)["provisioned_at"] == "now"


@pytest.mark.parametrize("content", [ None, "{", "[]", '{"data_api_version": "3.0"}' ])
def test_cli_rejects_bad_input_before_side_effects( cli, content) -> None :
    
    path, provision, post = cli
    if content is None :
        path.unlink()
    else :
        path.write_text( content, encoding = "utf-8")
    sys.argv.extend([ "--phone-number-id", "111" ])
    
    with pytest.raises(SystemExit) as error :
        flows.main()
    
    assert error.value.code == 2
    provision.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize("stage", [ "create", "validation", "publish", "unconfirmed" ])
def test_cli_stops_on_meta_failure( cli, capsys, stage) -> None :
    
    _path, provision, post = cli
    created = { "id" : "456", "success" : True }
    failure = httpx.Response( 400, json = { "error" : { "message" : "Rejected" } })
    if stage == "validation" :
        created["validation_errors"] = [ { "message" : "Invalid screen" } ]
    post.side_effect = [
        failure if stage == "create" else httpx.Response( 200, json = created),
        failure if stage == "publish" else httpx.Response(
            200, json = { "success" : False },
        ),
    ]
    
    flows.httpx.get.return_value = httpx.Response(
        200,
        json = {
            "health_status" : {
                "entities" : [
                    { "errors" : [ { "error_description" : "endpoint_available: blocked" } ] }
                ],
            },
        },
    )
    if stage in { "publish", "unconfirmed" } :
        error_type = SystemExit
    else :
        error_type = RuntimeError
    with pytest.raises(error_type) as error :
        flows.main()
    
    provision.assert_not_called()
    assert post.call_count == ( 1 if stage in { "create", "validation" } else 2 )
    output = capsys.readouterr()
    assert not output.out
    if stage != "create" :
        assert "456" in output.err
    if stage in { "publish", "unconfirmed" } :
        assert "endpoint_available: blocked" in str(error.value)
        assert "--waba-id 123 --flow-id 456" in str(error.value)
        assert flows.httpx.get.call_args.kwargs["params"] == { "fields" : "health_status" }
    else :
        flows.httpx.get.assert_not_called()


@pytest.mark.parametrize( "status", [ "DRAFT", "PUBLISHED" ])
def test_cli_resumes_existing_flow( cli, capsys, status) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--waba-id", "123", "--flow-id", "456", "--phone-number-id", "111",
    ]
    flows.httpx.get.return_value = httpx.Response(
        200,
        json = {
            "status"                    : status,
            "validation_errors"         : [],
            "endpoint_uri"              : "https://example.com/flows/123",
            "whatsapp_business_account" : { "id" : "123" },
        },
    )
    post.side_effect = [
        httpx.Response( 400, text = "Invalid JSON"),
        httpx.Response( 200, json = { "success" : True }),
    ]
    
    flows.main()
    
    if status == "DRAFT" :
        provision.assert_called_once_with(
            "123", [ "111" ], manual_db_fallback = True, stored_public_key = None,
        )
        assert post.call_count == 2
        assert post.call_args_list[0].args == ("https://example.com/flows/123",)
        assert post.call_args.kwargs["url"] == f"{flows.META_GRAPH_API_URL}/456/publish"
    else :
        provision.assert_not_called()
        post.assert_not_called()
    result = json.loads(capsys.readouterr().out)
    assert result["flow_id"] == "456"
    assert result["flow_status"] == "PUBLISHED"
    assert result["endpoint_uri"] == "https://example.com/flows/123"


def test_cli_rejects_draft_from_another_waba( cli) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--waba-id", "123", "--flow-id", "456", "--phone-number-id", "111",
    ]
    flows.httpx.get.return_value = httpx.Response(
        200,
        json = { "status" : "DRAFT", "whatsapp_business_account" : { "id" : "999" } },
    )
    
    with pytest.raises(SystemExit) :
        flows.main()
    
    provision.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize( "existing_draft", [ False, True ])
def test_cli_stops_before_key_write_or_draft_mutation_on_gateway_error(
    cli, existing_draft,
) -> None :
    
    path, provision, post = cli
    endpoint = "https://example.com/flows/123"
    if existing_draft :
        sys.argv[:] = [ "flows", "--waba-id", "123", "--flow-id", "456" ]
        flows.httpx.get.return_value = httpx.Response(200, json = {
            "status"                    : "DRAFT",
            "endpoint_uri"              : endpoint,
            "whatsapp_business_account" : { "id" : "123" },
        })
    else :
        path.write_text('{"data_api_version": "3.0", "screens": []}', encoding = "utf-8")
        sys.argv.extend([ "--endpoint-base-uri", "https://example.com/flows" ])
    sys.argv.extend([ "--phone-number-id", "111" ])
    post.return_value = httpx.Response(
        403,
        headers = { "x-amzn-errortype" : "MissingAuthenticationTokenException" },
    )
    
    with pytest.raises( SystemExit, match = "HTTP 403 MissingAuthenticationTokenException") :
        flows.main()
    
    provision.assert_not_called()
    assert post.call_args_list[0].args == (endpoint,)
    assert post.call_count == 1


@pytest.mark.parametrize(
    "failure",
    [ None, "authentication", "permissions", "no-row" ],
)
def test_cli_key_write_attempts_once( monkeypatch, capsys, failure) -> None :
    
    private_key, public_key, fingerprint = "test-private", "test-public", "fingerprint"
    generate = Mock(return_value = ( private_key, public_key, fingerprint))
    connection = Mock()
    connection.execute.return_value.fetchone.return_value = (
        None if failure == "no-row" else { "id" : 1 }
    )
    if failure == "permissions" :
        connection.execute.side_effect = InsufficientPrivilege("denied")
    connect = Mock(return_value = nullcontext(connection))
    if failure == "authentication" :
        connect.side_effect = InvalidPassword("denied")
    upload = Mock()
    verify = Mock(return_value = httpx.Response(
        200,
        json = { "data" : [ { "business_public_key_signature_status" : "VALID" } ] },
    ))
    monkeypatch.setenv( "WA_TOKEN", "test-token")
    monkeypatch.setenv( "ENCRYPTION_KEY", "worker-secret")
    monkeypatch.setenv( "SUPABASE_DB_CONNECTION_URL_IPv4", "postgresql://test")
    monkeypatch.setattr( flows, "generate_flow_key_pair", generate)
    monkeypatch.setattr( flows, "connect", connect)
    monkeypatch.setattr( flows, "SyncSupabaseStorage", Mock(side_effect = AssertionError))
    monkeypatch.setattr( flows, "upload_flow_public_key", upload)
    monkeypatch.setattr( flows.httpx, "get", verify)
    
    if failure is None :
        result = flows.provision_flow_waba( "123", [ "111" ], manual_db_fallback = True)
        assert result["public_key_fingerprint"] == fingerprint
        upload.assert_called_once_with( "111", public_key)
    else :
        with pytest.raises(SystemExit) as exit_info :
            flows.provision_flow_waba( "123", [ "111" ], manual_db_fallback = True)
        assert exit_info.value.code == 1
        upload.assert_not_called()
        verify.assert_not_called()
    
    generate.assert_called_once()
    connect.assert_called_once_with("postgresql://test")
    if failure == "authentication" :
        connection.execute.assert_not_called()
    else :
        connection.execute.assert_called_once_with(
            flows.SQL_UPSERT_FLOW_WABA,
            {
                "waba_id"                : "123",
                "public_key"             : public_key,
                "public_key_fingerprint" : fingerprint,
                "private_key"            : private_key,
                "secret_key"             : "worker-secret",
            },
        )
    output = capsys.readouterr().err
    assert "worker-secret" not in output
    assert private_key not in output
    if failure is None :
        assert "INSERT INTO" not in output
    else :
        assert "INSERT INTO wa_agents.api_flow_encryption_keys" in output
        encoded = re.search( r"decode\('([0-9a-f]+)', 'hex'\)", output)
        assert encoded is not None
        encrypted = PGPMessage.from_blob(bytes.fromhex(encoded[1]))
        assert encrypted.decrypt("worker-secret").message == private_key
        assert "PASTE_WORKER_ENCRYPTION_KEY_HERE" not in output
        assert f"'{public_key}'" in output
        assert "ON CONFLICT (business)" in output
        assert "--stored-public-key flow-public-key.pem" in output


def test_cli_uploads_stored_key_and_publishes_without_database( monkeypatch, tmp_path) -> None :
    
    _private_key, public_key, _fingerprint = flows.generate_flow_key_pair()
    pem = tmp_path / "stored.pem"
    pem.write_bytes(public_key.replace("\n", "\r\n").encode("ascii"))
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "flows", "--waba-id", "123", "--flow-id", "456", "--phone-number-id", "111",
            "--stored-public-key", str(pem),
        ],
    )
    monkeypatch.setenv( "WA_TOKEN", "test-token")
    monkeypatch.setattr( flows, "connect", Mock(side_effect = AssertionError))
    monkeypatch.setattr( flows, "generate_flow_key_pair", Mock(side_effect = AssertionError))
    get = Mock(side_effect = [
        httpx.Response(200, json = {
            "status"                    : "DRAFT",
            "endpoint_uri"              : "https://example.com/flows/123",
            "whatsapp_business_account" : { "id" : "123" },
        }),
        httpx.Response(200, json = {
            "data" : [ { "business_public_key_signature_status" : "VALID" } ],
        }),
    ])
    post = Mock(side_effect = [
        httpx.Response( 400, text = "Invalid JSON"),
        httpx.Response( 200, json = { "success" : True }),
        httpx.Response( 200, json = { "success" : True }),
    ])
    monkeypatch.setattr( flows.httpx, "get", get)
    monkeypatch.setattr( flows.httpx, "post", post)
    
    flows.main()
    
    probe, upload, publish = post.call_args_list
    assert probe.args == ("https://example.com/flows/123",)
    assert upload.args[0].endswith("/111/whatsapp_business_encryption")
    assert upload.kwargs["data"] == { "business_public_key" : public_key }
    assert publish.kwargs["url"].endswith("/456/publish")
