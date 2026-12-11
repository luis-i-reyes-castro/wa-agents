import json
import sys
from contextlib import nullcontext

import httpx
import pytest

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
    monkeypatch.setattr(
        flows, "get_database_url", Mock(return_value = "postgresql://test"),
    )
    monkeypatch.setattr( flows, "get_encryption_key", Mock(return_value = "worker-secret"))
    monkeypatch.setattr( flows, "connect", Mock(return_value = nullcontext(Mock())))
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
    flows.connect.assert_not_called()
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
        httpx.Response( 200, json = { "id" : "456" }),
        httpx.Response( 400, text = "Invalid JSON"),
        httpx.Response( 200, json = { "success" : True }),
    ]
    flows.main()
    
    provision.assert_called_once_with(
        "123", [ "111", "222" ],
    )
    create, probe, _publish = post.call_args_list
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
        "123", [ "111" ],
    )
    post.assert_not_called()
    assert json.loads(capsys.readouterr().out)["provisioned_at"] == "now"


@pytest.mark.parametrize( "existing_draft", [ False, True ])
@pytest.mark.parametrize( "failure", [ None, "authentication", "permissions", "settings" ])
def test_cli_database_preflight( cli, failure, existing_draft) -> None :
    
    _path, provision, post = cli
    if existing_draft :
        sys.argv[:] = [ "flows", "--waba-id", "123", "--flow-id", "456" ]
        flows.httpx.get.return_value = httpx.Response(200, json = {
            "status"                    : "DRAFT",
            "whatsapp_business_account" : { "id" : "123" },
        })
    sys.argv.extend([ "--phone-number-id", "111" ])
    connection = Mock()
    flows.connect.return_value = nullcontext(connection)
    if failure == "authentication" :
        flows.connect.side_effect = InvalidPassword("denied")
    elif failure == "permissions" :
        connection.execute.side_effect = InsufficientPrivilege("denied")
    elif failure == "settings" :
        flows.get_encryption_key.side_effect = RuntimeError("Missing encryption key")
    post.side_effect = (
        [] if existing_draft else [ httpx.Response( 200, json = { "id" : "456" }) ]
    ) + [ httpx.Response( 200, json = { "success" : True }) ]
    
    if failure is None :
        flows.main()
        provision.assert_called_once_with( "123", [ "111" ])
    else :
        with pytest.raises( SystemExit, match = "Database preflight failed") :
            flows.main()
        provision.assert_not_called()
        post.assert_not_called()
        flows.httpx.get.assert_not_called()
    
    if failure == "settings" :
        flows.connect.assert_not_called()
    else :
        flows.connect.assert_called_once_with(
            "postgresql://test",
            connect_timeout = 10,
            options         = "-c statement_timeout=10000",
        )
    if failure in { None, "permissions" } :
        connection.execute.assert_called_once_with(
            "EXPLAIN " + flows.SQL_UPSERT_FLOW_WABA,
            {
                "waba_id"                : "123",
                "public_key"             : "preflight",
                "public_key_fingerprint" : "0" * 64,
                "private_key"            : "preflight",
                "secret_key"             : "worker-secret",
            },
        )
    else :
        connection.execute.assert_not_called()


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
            "123", [ "111" ],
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
@pytest.mark.parametrize( "failure", [ 403, 404, 502, "timeout" ])
def test_cli_preserves_setup_and_explains_pending_endpoint(
    cli, capsys, existing_draft, failure,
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
    probe_failure = (
        httpx.ConnectTimeout("Endpoint unavailable")
        if failure == "timeout" else
        httpx.Response(failure)
    )
    post.side_effect = (
        [ probe_failure ] if existing_draft else
        [ httpx.Response( 200, json = { "id" : "456" }), probe_failure ]
    )
    
    with pytest.raises(SystemExit) as error :
        flows.main()
    
    assert error.value.code == 0
    if existing_draft :
        provision.assert_not_called()
    else :
        provision.assert_called_once()
    assert post.call_args.args == (endpoint,)
    assert post.call_count == ( 1 if existing_draft else 2 )
    output = capsys.readouterr()
    result, _ = json.JSONDecoder().raw_decode(output.out)
    assert result["flow_id"] == "456"
    assert result["flow_status"] == "DRAFT"
    assert result["publication_pending"] is True
    if not existing_draft :
        assert result["provisioned_at"] == "now"
    assert endpoint in output.err
    assert "Implement or configure the Flow endpoint" in output.out
    assert "WhatsApp Manager → Flows →" in output.out
    assert "Health check (GOOD) → Publish" in output.out
    assert "--waba-id 123 --flow-id 456" in output.out


@pytest.mark.parametrize(
    "failure",
    [ "health", "health_details_unavailable", "permissions", "publish_timeout" ],
)
def test_cli_distinguishes_endpoint_health_from_other_publication_failures(
    cli, capsys, failure,
) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [ "flows", "--waba-id", "123", "--flow-id", "456" ]
    draft = httpx.Response(200, json = {
        "name"                      : "Support v2",
        "status"                    : "DRAFT",
        "endpoint_uri"              : "https://example.com/flows/123",
        "whatsapp_business_account" : { "id" : "123" },
    })
    health = httpx.Response(200, json = {
        "health_status" : {
            "entities" : [
                { "errors" : [ { "error_description" : "endpoint_available: blocked" } ] }
            ],
        },
    })
    if failure == "permissions" :
        health = httpx.Response( 200, json = {})
    elif failure == "health_details_unavailable" :
        health = httpx.ConnectTimeout("Graph health lookup timed out")
    flows.httpx.get.side_effect = [ draft, health ]
    publish_failure = httpx.Response(400, json = {
        "error" : {
            "message" : (
                "Endpoint health check failed"
                if failure == "health_details_unavailable" else "Publication rejected"
            ),
        },
    })
    if failure == "publish_timeout" :
        publish_failure = httpx.ReadTimeout("Graph publication timed out")
    post.side_effect = [ httpx.Response( 400, text = "Invalid JSON"), publish_failure ]
    
    with pytest.raises(SystemExit) :
        flows.main()
    
    provision.assert_not_called()
    assert post.call_count == 2
    assert post.call_args.kwargs["url"].endswith("/456/publish")
    output = capsys.readouterr()
    if failure in { "health", "health_details_unavailable" } :
        result, _ = json.JSONDecoder().raw_decode(output.out)
        assert result["publication_pending"] is True
        assert "Support v2 → Health check (GOOD) → Publish" in output.out
    else :
        assert not output.out
        assert "Implement or configure" not in output.err


@pytest.mark.parametrize(
    "failure",
    [ None, "authentication", "permissions", "no-row" ],
)
def test_key_provisioning_requires_persistence( monkeypatch, capsys, failure) -> None :
    
    private_key, public_key, fingerprint = "test-private", "test-public", "fingerprint"
    generate = Mock(return_value = ( private_key, public_key, fingerprint))
    storage = Mock()
    storage.upsert_flow_waba.return_value = None if failure == "no-row" else { "id" : 1 }
    storage_factory = Mock(return_value = storage)
    if failure == "authentication" :
        storage_factory.side_effect = InvalidPassword("denied")
    elif failure == "permissions" :
        storage.upsert_flow_waba.side_effect = InsufficientPrivilege("denied")
    upload = Mock()
    verify = Mock(return_value = httpx.Response(
        200,
        json = { "data" : [ { "business_public_key_signature_status" : "VALID" } ] },
    ))
    monkeypatch.setenv( "WA_TOKEN", "test-token")
    monkeypatch.setattr( flows, "generate_flow_key_pair", generate)
    monkeypatch.setattr( flows, "SyncSupabaseStorage", storage_factory)
    monkeypatch.setattr( flows, "upload_flow_public_key", upload)
    monkeypatch.setattr( flows.httpx, "get", verify)
    
    if failure is None :
        result = flows.provision_flow_waba(
            "123", [ "111" ], database_url = "postgresql://test",
        )
        assert result["public_key_fingerprint"] == fingerprint
        upload.assert_called_once_with( "111", public_key)
        verify.assert_called_once()
    else :
        exception = {
            "authentication" : InvalidPassword,
            "permissions"    : InsufficientPrivilege,
            "no-row"         : RuntimeError,
        }[failure]
        with pytest.raises(exception) :
            flows.provision_flow_waba( "123", [ "111" ], database_url = "postgresql://test")
        upload.assert_not_called()
        verify.assert_not_called()
    
    generate.assert_called_once()
    storage_factory.assert_called_once_with("postgresql://test")
    if failure == "authentication" :
        storage.upsert_flow_waba.assert_not_called()
    else :
        storage.upsert_flow_waba.assert_called_once_with(
            "123", public_key, fingerprint, private_key,
        )
    output = capsys.readouterr()
    assert not output.out
    assert not output.err
