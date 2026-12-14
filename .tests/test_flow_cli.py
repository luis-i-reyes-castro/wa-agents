import json
import sys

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
        [ "flows", "--create-draft", "--display-phone-number", "593000000000",
          "--flow-json", str(path),
          "--flow-key", "support", "--handler-key", "test-handler" ],
    )
    monkeypatch.setenv( "WA_TOKEN", "test-token")
    storage = Mock()
    storage.get_active_flow.return_value = None
    storage.get_wa_operator_by_display.return_value = {
        "waba_id" : "123", "phone_number_id" : "111",
    }
    storage.get_active_flows_by_name.return_value = [
        { "flow_id" : "456", "flow_key" : "support", "handler_key" : "test-handler" },
    ]
    storage.upsert_flow.return_value = { "id" : 1 }
    monkeypatch.setattr( flows, "SyncSupabaseStorage", Mock(return_value = storage))
    provision = Mock(return_value = { "waba_id" : "123", "provisioned_at" : "now" })
    post      = Mock()
    get       = Mock(return_value = httpx.Response( 200, json = {}))
    monkeypatch.setattr( flows, "provision_flow_waba", provision)
    monkeypatch.setattr( flows.httpx, "post", post)
    monkeypatch.setattr( flows.httpx, "get", get)
    
    return path, provision, post


def test_cli_creates_and_registers_draft_without_publication( cli, capsys) -> None :
    
    path, provision, post = cli
    post.return_value = httpx.Response(
        200, json = { "id" : "456", "validation_errors" : [] },
    )
    flows.main()
    
    provision.assert_called_once_with( "123", [ "111" ])
    post.assert_called_once()
    flows.httpx.get.assert_not_called()
    create = post.call_args
    assert create.kwargs["url"] == f"{flows.META_GRAPH_API_URL}/123/flows"
    assert create.kwargs["headers"]["Authorization"] == "Bearer test-token"
    assert create.kwargs["json"] == {
        "name"       : "support",
        "categories" : [ "CUSTOMER_SUPPORT" ],
        "flow_json"  : path.read_text(encoding = "utf-8"),
        "publish"    : False,
    }
    registrations = flows.SyncSupabaseStorage.return_value.upsert_flow.call_args_list
    assert [ call.kwargs["flow_status"] for call in registrations ] == [
        "DRAFT",
    ]
    assert registrations[0].kwargs == {
        "waba_id"           : "123",
        "flow_key"          : "support",
        "flow_id"           : "456",
        "flow_name"         : "support",
        "handler_key"       : "test-handler",
        "flow_status"       : "DRAFT",
        "flow_json_version" : "7.1",
        "data_api_version"  : "3.0",
        "endpoint_uri"      : None,
    }
    output = capsys.readouterr()
    assert "456" in output.err
    result = json.loads(output.out)
    assert result["flow_status"] == "DRAFT"
    assert result["publication_pending"] is True
    assert "--publish --display-phone-number" in output.err


@pytest.mark.parametrize( "origin", [ "https://example.com", "https://example.com/",
                                    "example.com" ])
def test_cli_combines_provisioning_and_endpoint_flow(
    cli,
    capsys,
    origin : str,
) -> None :
    
    path, provision, post = cli
    path.write_text('{"data_api_version": "3.0", "screens": []}', encoding = "utf-8")
    sys.argv.extend([
        "--flow-name", "support_v2",
        "--flow-category", "CUSTOMER_SUPPORT",
        "--flow-category", "CONTACT_US",
        "--endpoint-base-uri", origin,
    ])
    post.return_value = httpx.Response( 200, json = { "id" : "456" })
    events = Mock()
    events.attach_mock( provision, "provision")
    events.attach_mock( post, "post")
    events.attach_mock( flows.SyncSupabaseStorage.return_value.upsert_flow, "register")
    flows.main()
    
    provision.assert_called_once_with(
        "123", [ "111" ],
    )
    post.assert_called_once()
    flows.httpx.get.assert_not_called()
    payload = post.call_args.kwargs["json"]
    assert payload["name"] == "support_v2"
    assert payload["categories"] == [ "CUSTOMER_SUPPORT", "CONTACT_US" ]
    assert payload["endpoint_uri"] == "https://example.com/flows/123"
    output = capsys.readouterr()
    assert "Flow endpoint URI: https://example.com/flows/123" in output.err
    assert "exempt this endpoint from incoming payload filters" in output.err
    assert "Then run:" in output.err
    assert (
        "--publish --display-phone-number 593000000000 --flow-name support_v2"
        in output.err
    )
    result = json.loads(output.out)
    assert result["provisioned_at"] == "now"
    assert result["flow_id"] == "456"
    assert result["endpoint_uri"] == "https://example.com/flows/123"
    assert [ call[0] for call in events.mock_calls ] == [
        "provision", "post", "register",
    ]


@pytest.mark.parametrize( "retry", [ False, True ])
@pytest.mark.parametrize( "failure", [ None, "authentication", "permissions", "settings" ])
def test_cli_database_preflight( cli, failure, retry) -> None :
    
    _path, provision, post = cli
    if retry :
        sys.argv[:] = [
            "flows", "--publish", "--display-phone-number", "593000000000",
            "--flow-name", "support",
        ]
        flows.httpx.get.return_value = httpx.Response(200, json = {
            "status"                    : "DRAFT",
            "name"                      : "support",
            "whatsapp_business_account" : { "id" : "123" },
        })
    storage = flows.SyncSupabaseStorage.return_value
    if failure == "authentication" :
        storage.get_wa_operator_by_display.side_effect = InvalidPassword("denied")
    elif failure == "permissions" :
        storage.get_wa_operator_by_display.side_effect = InsufficientPrivilege("denied")
    elif failure == "settings" :
        storage.check_flow_waba_provisioning.side_effect = RuntimeError("Missing key")
    post.side_effect = (
        [] if retry else [ httpx.Response( 200, json = { "id" : "456" }) ]
    ) + [ httpx.Response( 200, json = { "success" : True }) ]
    
    if (
        ( failure is None ) or
        ( retry and failure == "settings" )
    ) :
        flows.main()
        if retry :
            provision.assert_not_called()
            storage.check_flow_waba_provisioning.assert_not_called()
        else :
            provision.assert_called_once_with( "123", [ "111" ])
            storage.check_flow_waba_provisioning.assert_called_once_with("123")
    else :
        with pytest.raises( SystemExit, match = "Database preflight failed") :
            flows.main()
        provision.assert_not_called()
        post.assert_not_called()
        flows.httpx.get.assert_not_called()
    


@pytest.mark.parametrize("content", [ None, "{", "[]", '{"data_api_version": "3.0"}' ])
def test_cli_rejects_bad_input_before_side_effects( cli, content) -> None :
    
    path, provision, post = cli
    if content is None :
        path.unlink()
    else :
        path.write_text( content, encoding = "utf-8")
    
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
    publishing = stage in { "publish", "unconfirmed" }
    if publishing :
        sys.argv[:] = [
            "flows", "--publish", "--display-phone-number", "593000000000",
            "--flow-name", "support",
        ]
        post.return_value = (
            failure if stage == "publish" else
            httpx.Response( 200, json = { "success" : False })
        )
        flows.httpx.get.side_effect = [
            httpx.Response(200, json = {
                "status"                    : "DRAFT",
                "name"                      : "support",
                "whatsapp_business_account" : { "id" : "123" },
            }),
            httpx.Response(200, json = {
                "health_status" : {
                    "entities" : [
                        { "errors" : [ { "error_description" : "blocked" } ] }
                    ],
                },
            }),
        ]
    else :
        post.return_value = (
            failure if stage == "create" else httpx.Response( 200, json = created)
        )
    if stage in { "publish", "unconfirmed" } :
        error_type = SystemExit
    else :
        error_type = RuntimeError
    with pytest.raises(error_type) as error :
        flows.main()
    
    if publishing :
        provision.assert_not_called()
    else :
        provision.assert_called_once_with( "123", [ "111" ])
    post.assert_called_once()
    output = capsys.readouterr()
    assert not output.out
    if stage != "create" :
        assert "456" in output.err
        registrations = flows.SyncSupabaseStorage.return_value.upsert_flow.call_args_list
        assert len(registrations) == 1
        assert registrations[0].kwargs["flow_status"] == "DRAFT"
    else :
        flows.SyncSupabaseStorage.return_value.upsert_flow.assert_not_called()
    if stage in { "publish", "unconfirmed" } :
        assert "blocked" in str(error.value)
        assert (
            "--publish --display-phone-number 593000000000 --flow-name"
            in str(error.value)
        )
        assert flows.httpx.get.call_args.kwargs["params"] == { "fields" : "health_status" }
    else :
        flows.httpx.get.assert_not_called()


@pytest.mark.parametrize( "status", [ "DRAFT", "PUBLISHED" ])
def test_cli_resumes_existing_flow( cli, capsys, status) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--publish", "--display-phone-number", "593000000000",
        "--flow-name", "support_v2",
    ]
    flows.httpx.get.return_value = httpx.Response(
        200,
        json = {
            "status"                    : status,
            "name"                      : "support_v2",
            "json_version"              : "7.2",
            "data_api_version"          : "3.0",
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
        provision.assert_not_called()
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
    storage = flows.SyncSupabaseStorage.return_value
    storage.get_wa_operator_by_display.assert_called_once_with("593000000000")
    storage.get_active_flows_by_name.assert_called_once_with( "123", "support_v2")
    registrations = flows.SyncSupabaseStorage.return_value.upsert_flow.call_args_list
    assert registrations[0].kwargs["flow_status"] == status
    assert registrations[0].kwargs["flow_key"] == "support"
    assert registrations[0].kwargs["handler_key"] == "test-handler"
    assert registrations[0].kwargs["flow_name"] == "support_v2"
    assert registrations[0].kwargs["flow_json_version"] == "7.2"
    assert len(registrations) == ( 2 if status == "DRAFT" else 1 )


def test_cli_rejects_draft_from_another_waba( cli) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--publish", "--display-phone-number", "593000000000",
        "--flow-name", "support_v2",
    ]
    flows.httpx.get.return_value = httpx.Response(
        200,
        json = { "status" : "DRAFT", "whatsapp_business_account" : { "id" : "999" } },
    )
    
    with pytest.raises(SystemExit) :
        flows.main()
    
    provision.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize( "failure", [ 403, 404, 502, "timeout" ])
def test_cli_publish_preserves_draft_when_endpoint_is_unavailable(
    cli, capsys, failure,
) -> None :
    
    _path, provision, post = cli
    endpoint = "https://example.com/flows/123"
    sys.argv[:] = [
        "flows", "--publish", "--display-phone-number", "593000000000",
        "--flow-name", "support_v2",
    ]
    flows.httpx.get.return_value = httpx.Response(200, json = {
        "status"                    : "DRAFT",
        "name"                      : "support_v2",
        "endpoint_uri"              : endpoint,
        "whatsapp_business_account" : { "id" : "123" },
    })
    post.side_effect = [
        httpx.ConnectTimeout("Endpoint unavailable")
        if failure == "timeout" else httpx.Response(failure)
    ]
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 0
    provision.assert_not_called()
    post.assert_called_once()
    assert post.call_args.args == (endpoint,)
    output = capsys.readouterr()
    result, _ = json.JSONDecoder().raw_decode(output.out)
    assert result["flow_status"] == "DRAFT"
    assert result["publication_pending"] is True
    assert "--publish --display-phone-number 593000000000 --flow-name" in output.out
    registrations = flows.SyncSupabaseStorage.return_value.upsert_flow.call_args_list
    assert len(registrations) == 1
    assert registrations[0].kwargs["flow_status"] == "DRAFT"


@pytest.mark.parametrize(
    "failure",
    [ "health", "health_details_unavailable", "permissions", "publish_timeout" ],
)
def test_cli_distinguishes_endpoint_health_from_other_publication_failures(
    cli, capsys, failure,
) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--publish", "--display-phone-number", "593000000000",
        "--flow-name", "support_v2",
    ]
    draft = httpx.Response(200, json = {
        "name"                      : "support_v2",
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
    registrations = flows.SyncSupabaseStorage.return_value.upsert_flow.call_args_list
    assert len(registrations) == 1
    assert registrations[0].kwargs["flow_status"] == "DRAFT"
    output = capsys.readouterr()
    if failure in { "health", "health_details_unavailable" } :
        result, _ = json.JSONDecoder().raw_decode(output.out)
        assert result["publication_pending"] is True
        assert "support_v2 → Health check (GOOD) → Publish" in output.out
    else :
        assert not output.out
        assert "Implement or configure" not in output.err


@pytest.mark.parametrize( "option", [ "--flow-key", "--handler-key" ])
def test_cli_requires_registration_keys_before_side_effects( cli, option) -> None :
    
    _path, provision, post = cli
    index = sys.argv.index(option)
    del sys.argv[index:index + 2]
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 2
    provision.assert_not_called()
    post.assert_not_called()
    flows.SyncSupabaseStorage.assert_not_called()


@pytest.mark.parametrize( "failure", [ "missing-key", "permissions" ])
def test_cli_stops_before_health_and_publication_if_registration_fails(
    cli,
    failure,
) -> None :
    
    _path, _provision, post = cli
    post.return_value = httpx.Response( 200, json = { "id" : "456" })
    register = flows.SyncSupabaseStorage.return_value.upsert_flow
    if failure == "missing-key" :
        register.return_value = None
        error = RuntimeError
    else :
        register.side_effect = InsufficientPrivilege("denied")
        error = InsufficientPrivilege
    with pytest.raises(error) :
        flows.main()
    assert post.call_count == 1
    register.assert_called_once()


def test_cli_registers_existing_invalid_draft_without_publishing( cli) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--publish", "--display-phone-number", "593000000000",
        "--flow-name", "support_v2",
    ]
    flows.httpx.get.return_value = httpx.Response(200, json = {
        "status"                    : "DRAFT",
        "validation_errors"         : [ { "message" : "Invalid screen" } ],
        "whatsapp_business_account" : { "id" : "123" },
    })
    with pytest.raises( RuntimeError, match = "registered but has validation errors") :
        flows.main()
    registration = flows.SyncSupabaseStorage.return_value.upsert_flow.call_args
    assert registration.kwargs["flow_status"] == "DRAFT"
    provision.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize(
    "origin",
    [
        "https://example.com/flows",
        "https://example.com?query=value",
        "https://example.com#fragment",
        "https://user:password@example.com",
        "https://@example.com",
        "https://example.com:invalid",
        "https://example.com:65536",
        "https://example.com:0",
        "https://exa mple.com",
        "http://example.com",
        "https://",
    ],
)
def test_cli_rejects_invalid_endpoint_origin_before_io( cli, origin) -> None :
    
    _path, provision, post = cli
    sys.argv.extend([ "--endpoint-base-uri", origin ])
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 2
    flows.SyncSupabaseStorage.assert_not_called()
    provision.assert_not_called()
    post.assert_not_called()


def test_cli_rejects_existing_flow_key_before_rotating_keys( cli) -> None :
    
    _path, provision, post = cli
    storage = flows.SyncSupabaseStorage.return_value
    storage.get_active_flow.return_value = { "flow_id" : "456" }
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 2
    storage.get_active_flow.assert_called_once_with( "123", "support")
    storage.check_flow_waba_provisioning.assert_not_called()
    storage.upsert_flow.assert_not_called()
    provision.assert_not_called()
    post.assert_not_called()
    flows.httpx.get.assert_not_called()


@pytest.mark.parametrize( "lookup, count", [ ( "phone", 0 ), ( "flow", 0 ), ( "flow", 2 ) ])
def test_cli_rejects_missing_or_ambiguous_lookup( cli, lookup, count) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--publish", "--display-phone-number", "593000000000",
        "--flow-name", "support",
    ]
    storage = flows.SyncSupabaseStorage.return_value
    if lookup == "phone" :
        storage.get_wa_operator_by_display.return_value = None
    else :
        storage.get_active_flows_by_name.return_value = [ { "flow_id" : "456" } ] * count
    with pytest.raises( SystemExit, match = "2") :
        flows.main()
    provision.assert_not_called()
    post.assert_not_called()
    flows.httpx.get.assert_not_called()
    storage.upsert_flow.assert_not_called()
    storage.check_flow_waba_provisioning.assert_not_called()


@pytest.mark.parametrize(
    "arguments",
    [
        [],
        [ "--create-draft", "--publish" ],
        [ "--create-draft" ],
        [ "--publish" ],
        [ "--publish", "--flow-name", "support", "--flow-json", "support.json" ],
        [ "--publish", "--flow-name", "support", "--handler-key", "other" ],
        [ "--publish", "--flow-name", "support", "--waba-id", "123" ],
        [ "--publish", "--flow-name", "support", "--phone-number-id", "111" ],
        [ "--publish", "--flow-name", "support", "--flow-id", "456" ],
    ],
)
def test_cli_rejects_invalid_modes_before_io( cli, arguments) -> None :
    
    _path, provision, post = cli
    sys.argv[:] = [
        "flows", "--display-phone-number", "593000000000", *(arguments),
    ]
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 2
    flows.SyncSupabaseStorage.assert_not_called()
    provision.assert_not_called()
    post.assert_not_called()
    flows.httpx.get.assert_not_called()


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
