import json
import sys

import httpx
import pytest

from datetime import (
    UTC,
    datetime,
)
from psycopg.errors import (
    InsufficientPrivilege,
    InvalidPassword,
)
from unittest.mock import Mock

from wa_agents import flows


@pytest.fixture
def cli( monkeypatch, tmp_path) :
    
    monkeypatch.chdir(tmp_path)
    path = tmp_path / "support.json"
    path.write_text('{"version": "7.1", "screens": []}', encoding = "utf-8")
    monkeypatch.setattr(
        sys,
        "argv",
        [ "flows", "--create-draft", "--display-phone-number", "593000000000",
          "--handler-key", "support" ],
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
    storage.get_latest_flow_endpoint_availability.return_value = None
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
        "handler_key"       : "support",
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
    assert payload["name"] == "support"
    assert payload["categories"] == [ "CUSTOMER_SUPPORT", "CONTACT_US" ]
    assert payload["endpoint_uri"] == "https://example.com/flows/123"
    output = capsys.readouterr()
    assert "Flow endpoint URI: https://example.com/flows/123" in output.err
    assert "exempt this endpoint from incoming payload filters" in output.err
    assert "Then run:" in output.err
    assert (
        "--publish --display-phone-number 593000000000 --flow-name support"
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
        httpx.Response( 200, json = { "success" : True }),
    ]
    
    flows.main()
    
    if status == "DRAFT" :
        provision.assert_not_called()
        post.assert_called_once()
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


@pytest.mark.parametrize( "mode", [ "--publish", "--update" ])
@pytest.mark.parametrize( "failure", [ "dns", "timeout", 403, 502 ])
def test_cli_publication_does_not_require_local_endpoint_access(
    update_cli, capsys, mode, failure,
) -> None :
    
    _path, provision, post = update_cli
    if mode == "--publish" :
        sys.argv[:] = [
            "flows", mode, "--display-phone-number", "593000000000",
            "--flow-name", "support",
        ]
    draft = flows.httpx.get.return_value.json()
    draft["status"] = "DRAFT"
    flows.httpx.get.return_value = httpx.Response( 200, json = draft)
    
    def respond( url, **kwargs) :
        if url == draft["endpoint_uri"] :
            if failure == "dns" :
                raise httpx.ConnectError("Name or service not known")
            if failure == "timeout" :
                raise httpx.ConnectTimeout("Endpoint unavailable")
            return httpx.Response(failure)
        assert url.startswith(flows.META_GRAPH_API_URL + "/")
        return httpx.Response( 200, json = { "success" : True })
    
    post.side_effect = respond
    flows.main()
    result = json.loads(capsys.readouterr().out)
    assert result["flow_status"] == "PUBLISHED"
    assert post.call_count == ( 2 if mode == "--update" else 1 )
    assert all(
        call.kwargs["url"] != draft["endpoint_uri"] for call in post.call_args_list
    )
    assert post.call_args.kwargs["url"] == f"{flows.META_GRAPH_API_URL}/456/publish"
    registrations = flows.SyncSupabaseStorage.return_value.upsert_flow.call_args_list
    assert [ call.kwargs["flow_status"] for call in registrations ] == [
        "DRAFT", "PUBLISHED",
    ]
    provision.assert_not_called()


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
    post.side_effect = [ publish_failure ]
    
    with pytest.raises(SystemExit) :
        flows.main()
    
    provision.assert_not_called()
    post.assert_called_once()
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


def test_cli_requires_handler_key_before_side_effects( cli) -> None :
    
    _path, provision, post = cli
    index = sys.argv.index("--handler-key")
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
        [ "--update", "--publish" ],
        [ "--download", "--publish" ],
        [ "--download" ],
        [ "--download", "--flow-name", "support", "--flow-json", "support.json" ],
        [ "--publish", "--flow-name", "support", "--output", "remote.json" ],
        [ "--update" ],
        [ "--update", "--flow-name", "support" ],
        [ "--update", "--flow-json", "support.json" ],
        [ "--update", "--flow-name", "support", "--flow-json", "support.json",
          "--handler-key", "other" ],
        [ "--create-draft" ],
        [ "--create-draft", "--handler-key", "support", "--flow-name", "other" ],
        [ "--create-draft", "--handler-key", "support", "--flow-json", "other.json" ],
        [ "--create-draft", "--handler-key", "support", "--flow-key", "other" ],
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


@pytest.fixture
def download_cli( cli) :
    
    sys.argv[:] = [
        "flows", "--download", "--display-phone-number", "593000000000",
        "--flow-name", "support",
    ]
    responses = [
        httpx.Response(200, json = {
            "name" : "support", "status" : "PUBLISHED",
            "whatsapp_business_account" : { "id" : "123" },
        }),
        httpx.Response(200, json = {
            "data" : [{
                "name" : "flow.json", "asset_type" : "FLOW_JSON",
                "download_url" : "https://cdn.example.com/flow.json?signed=secret",
            }],
        }),
        httpx.Response(200, content = (
            '{\r\n'
            '  "version": "7.3",\r\n'
            '  "screens": [{"id": "WELCOME", "title": "Más"}]\r\n'
            '}'
        ).encode("utf-8")),
    ]
    flows.httpx.get.side_effect = responses
    
    return cli, responses


@pytest.mark.parametrize( "status", [ "DRAFT", "PUBLISHED" ])
@pytest.mark.parametrize( "save_file", [ False, True ])
def test_cli_downloads_current_json_without_mutations(
    download_cli, capsysbinary, status, save_file,
) -> None :
    
    (path, provision, post), responses = download_cli
    metadata = responses[0].json()
    metadata.update( status = status, validation_errors = [{ "message" : "Old error" }])
    responses[0] = httpx.Response( 200, json = metadata)
    destination = path.with_name("downloaded.json")
    if save_file :
        sys.argv.extend([ "--output", str(destination) ])
    storage = flows.SyncSupabaseStorage.return_value
    events = Mock()
    events.attach_mock( storage.get_wa_operator_by_display, "phone")
    events.attach_mock( storage.get_active_flows_by_name, "lookup")
    events.attach_mock( flows.httpx.get, "get")
    flows.main()
    
    assert [ call[0] for call in events.mock_calls ] == [
        "phone", "lookup", "get", "get", "get",
    ]
    calls = flows.httpx.get.call_args_list
    assert calls[1].args == ( f"{flows.META_GRAPH_API_URL}/456/assets", )
    assert calls[1].kwargs["headers"]["Authorization"] == "Bearer test-token"
    assert calls[2].kwargs["url"] == "https://cdn.example.com/flow.json?signed=secret"
    assert "headers" not in calls[2].kwargs
    assert calls[2].kwargs["follow_redirects"] is True
    output = capsysbinary.readouterr()
    content = destination.read_bytes() if save_file else output.out
    assert content == responses[2].content
    assert json.loads(content) == responses[2].json()
    assert "Más".encode("utf-8") in content
    assert status.encode("ascii") in output.err
    assert b"signed=secret" not in output.err
    if save_file :
        assert not output.out
    assert json.loads(path.read_text())["version"] == "7.1"
    post.assert_not_called()
    provision.assert_not_called()
    storage.upsert_flow.assert_not_called()
    storage.check_flow_registration.assert_not_called()
    storage.check_flow_waba_provisioning.assert_not_called()


@pytest.mark.parametrize(
    "failure", [ "missing", "ambiguous", "database", "ownership" ],
)
def test_cli_download_stops_before_assets_on_lookup_failure(
    download_cli, failure,
) -> None :
    
    _cli, responses = download_cli
    storage = flows.SyncSupabaseStorage.return_value
    if failure in { "missing", "ambiguous" } :
        storage.get_active_flows_by_name.return_value *= 0 if failure == "missing" else 2
    elif failure == "database" :
        storage.get_wa_operator_by_display.side_effect = InvalidPassword("denied")
    else :
        metadata = responses[0].json()
        metadata["whatsapp_business_account"] = { "id" : "999" }
        responses[0] = httpx.Response( 200, json = metadata)
    with pytest.raises(SystemExit) :
        flows.main()
    assert flows.httpx.get.call_count == ( 1 if failure == "ownership" else 0 )
    storage.upsert_flow.assert_not_called()


@pytest.mark.parametrize(
    "failure",
    [ "assets-api", "missing", "ambiguous", "url", "http", "timeout", "json", "object" ],
)
def test_cli_download_failure_preserves_existing_file(
    download_cli, failure, capsys,
) -> None :
    
    (path, provision, post), responses = download_cli
    original = path.read_bytes()
    sys.argv.extend([ "--output", str(path) ])
    if failure == "assets-api" :
        responses[1] = httpx.Response(403, json = { "error" : { "message" : "Denied" } })
    elif failure in { "missing", "ambiguous", "url" } :
        assets = responses[1].json()
        if failure == "url" :
            del assets["data"][0]["download_url"]
        else :
            assets["data"] *= 0 if failure == "missing" else 2
        responses[1] = httpx.Response( 200, json = assets)
    elif failure == "http" :
        responses[2] = httpx.Response(403)
    elif failure == "timeout" :
        responses[2] = httpx.ReadTimeout("signed=secret")
    elif failure == "json" :
        responses[2] = httpx.Response( 200, text = "invalid JSON")
    else :
        responses[2] = httpx.Response( 200, json = [])
    error_type = SystemExit if failure == "timeout" else RuntimeError
    with pytest.raises(error_type) as error :
        flows.main()
    assert "signed=secret" not in str(error.value)
    assert path.read_bytes() == original
    assert not capsys.readouterr().out
    post.assert_not_called()
    provision.assert_not_called()
    flows.SyncSupabaseStorage.return_value.upsert_flow.assert_not_called()


@pytest.fixture
def update_cli( cli) :
    
    path, _provision, post = cli
    path.write_text(
        '{"version": "7.3", "data_api_version": "3.0", "screens": []}',
        encoding = "utf-8",
    )
    sys.argv[:] = [
        "flows", "--update", "--display-phone-number", "593000000000",
        "--flow-name", "support", "--flow-json", str(path),
    ]
    storage = flows.SyncSupabaseStorage.return_value
    storage.get_active_flows_by_name.return_value[0].update(
        flow_name = "support", flow_status = "PUBLISHED", flow_json_version = "7.1",
        data_api_version = "3.0", endpoint_uri = "https://example.com/flows/123",
    )
    flows.httpx.get.return_value = httpx.Response(200, json = {
        "status"                    : "PUBLISHED",
        "name"                      : "support",
        "json_version"              : "7.1",
        "endpoint_uri"              : "https://example.com/flows/123",
        "whatsapp_business_account" : { "id" : "123" },
    })
    post.side_effect = [
        httpx.Response( 200, json = { "success" : True, "validation_errors" : [] }),
        httpx.Response( 200, json = { "success" : True }),
    ]
    
    return cli


@pytest.mark.parametrize( "status", [ "DRAFT", "PUBLISHED" ])
def test_cli_updates_same_flow_and_republishes( update_cli, capsys, status) -> None :
    
    path, provision, post = update_cli
    draft = flows.httpx.get.return_value.json()
    draft.update( status = status, validation_errors = [ { "message" : "Old error" } ])
    flows.httpx.get.return_value = httpx.Response( 200, json = draft)
    storage = flows.SyncSupabaseStorage.return_value
    events = Mock()
    events.attach_mock( storage.get_wa_operator_by_display, "phone")
    events.attach_mock( storage.get_active_flows_by_name, "lookup")
    events.attach_mock( storage.check_flow_registration, "check")
    events.attach_mock( flows.httpx.get, "get")
    events.attach_mock( post, "post")
    events.attach_mock( storage.upsert_flow, "register")
    flows.main()
    
    assert [ call[0] for call in events.mock_calls ] == [
        "phone", "lookup", "check", "get", "post", "register", "post", "register",
    ]
    storage.check_flow_registration.assert_called_once_with(
        "123", storage.get_active_flows_by_name.return_value[0],
    )
    upload = post.call_args_list[0].kwargs
    assert upload["url"] == f"{flows.META_GRAPH_API_URL}/456/assets"
    assert upload["data"] == { "name" : "flow.json", "asset_type" : "FLOW_JSON" }
    assert upload["files"]["file"] == (
        "flow.json", path.read_text(encoding = "utf-8"), "application/json",
    )
    assert "Content-Type" not in upload["headers"]
    assert post.call_args.kwargs["url"] == f"{flows.META_GRAPH_API_URL}/456/publish"
    registrations = storage.upsert_flow.call_args_list
    assert [ call.kwargs["flow_status"] for call in registrations ] == [
        "DRAFT", "PUBLISHED",
    ]
    assert registrations[-1].kwargs["flow_json_version"] == "7.3"
    assert registrations[-1].kwargs["flow_key"] == "support"
    assert registrations[-1].kwargs["handler_key"] == "test-handler"
    provision.assert_not_called()
    storage.check_flow_waba_provisioning.assert_not_called()
    result = json.loads(capsys.readouterr().out)
    assert result["flow_id"] == "456"
    assert result["flow_status"] == "PUBLISHED"


@pytest.mark.parametrize(
    "failure", [ "connection", "permissions", "missing", "ambiguous" ],
)
def test_cli_update_preflight_stops_before_meta( update_cli, failure) -> None :
    
    _path, provision, post = update_cli
    storage = flows.SyncSupabaseStorage.return_value
    if failure == "connection" :
        storage.get_wa_operator_by_display.side_effect = InvalidPassword("denied")
    elif failure == "permissions" :
        storage.check_flow_registration.side_effect = InsufficientPrivilege("denied")
    else :
        storage.get_active_flows_by_name.return_value *= 0 if failure == "missing" else 2
    with pytest.raises(SystemExit) :
        flows.main()
    post.assert_not_called()
    flows.httpx.get.assert_not_called()
    provision.assert_not_called()
    storage.upsert_flow.assert_not_called()


@pytest.mark.parametrize( "failure", [ "validation", "rejected", "unconfirmed", "timeout" ])
def test_cli_update_upload_errors_stop_publication( update_cli, failure) -> None :
    
    _path, provision, post = update_cli
    error = RuntimeError
    if failure == "validation" :
        response = httpx.Response(200, json = {
            "success" : True, "validation_errors" : [ { "message" : "Invalid screen" } ],
        })
    elif failure == "rejected" :
        response = httpx.Response(400, json = {
            "error" : { "message" : "Flow cannot be updated" },
        })
    elif failure == "unconfirmed" :
        response = httpx.Response( 200, json = { "success" : False })
    else :
        response = httpx.ReadTimeout("Upload timed out")
        error = httpx.ReadTimeout
    post.side_effect = [ response ]
    with pytest.raises(error) :
        flows.main()
    post.assert_called_once()
    provision.assert_not_called()
    register = flows.SyncSupabaseStorage.return_value.upsert_flow
    if failure == "validation" :
        register.assert_called_once()
        assert register.call_args.kwargs["flow_status"] == "DRAFT"
    else :
        register.assert_not_called()


def test_cli_update_preserves_draft_when_meta_rejects_endpoint( update_cli, capsys) -> None :
    
    _path, provision, post = update_cli
    post.side_effect = [
        httpx.Response( 200, json = { "success" : True }),
        httpx.Response(400, json = {
            "error" : { "message" : "Endpoint health check failed" },
        }),
    ]
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 0
    assert post.call_count == 2
    register = flows.SyncSupabaseStorage.return_value.upsert_flow
    register.assert_called_once()
    assert register.call_args.kwargs["flow_status"] == "DRAFT"
    result, _ = json.JSONDecoder().raw_decode(capsys.readouterr().out)
    assert result["publication_pending"] is True
    assert result["flow_id"] == "456"
    provision.assert_not_called()


@pytest.mark.parametrize( "failure", [ "waba", "status", "endpoint" ])
def test_cli_update_rejects_unsuitable_flow( update_cli, failure) -> None :
    
    _path, _provision, post = update_cli
    draft = flows.httpx.get.return_value.json()
    if failure == "waba" :
        draft["whatsapp_business_account"] = { "id" : "999" }
    elif failure == "status" :
        draft["status"] = "DEPRECATED"
    else :
        del draft["endpoint_uri"]
    flows.httpx.get.return_value = httpx.Response( 200, json = draft)
    with pytest.raises(SystemExit) :
        flows.main()
    post.assert_not_called()
    flows.SyncSupabaseStorage.return_value.upsert_flow.assert_not_called()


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


@pytest.fixture
def health_cli( cli) :
    
    sys.argv[:] = [
        "flows", "--health-check", "--display-phone-number", "593000000000",
        "--flow-name", "support",
    ]
    private_key, public_key, _fingerprint = flows.generate_flow_key_pair()
    metadata = {
        "name" : "support", "status" : "PUBLISHED",
        "whatsapp_business_account" : { "id" : "123" },
        "endpoint_uri" : "https://example.com/flows/123",
        "data_api_version" : "3.0",
        "health_status" : { "can_send_message" : "AVAILABLE", "entities" : [] },
    }
    keys = { "data" : [{
        "business_public_key" : public_key,
        "business_public_key_signature_status" : "VALID",
    }] }
    flows.httpx.get.side_effect = lambda *a, **kw: httpx.Response(
        200, json = keys if "whatsapp_business_encryption" in a[0] else metadata,
    )
    
    def endpoint( url, **kwargs) :
        assert url == metadata["endpoint_uri"]
        assert "headers" not in kwargs  # Never forward the Graph bearer token.
        request, aes_key, iv = flows.decrypt_flow_request(
            flows.WhatsApp_IB_Encrypted_FlowRequest.model_validate(kwargs["json"]),
            private_key,
        )
        assert request.action == "ping"
        assert request.version == "3.0"
        return httpx.Response(200, text = flows.encrypt_flow_response(
            { "data" : { "status" : "active" } }, aes_key, iv,
        ))
    
    flows.httpx.post.side_effect = endpoint
    return metadata, keys


@pytest.mark.parametrize( "status", [ "DRAFT", "PUBLISHED" ])
def test_cli_health_check_encrypted_round_trip( health_cli, capsys, status) -> None :
    
    metadata, _keys = health_cli
    metadata["status"] = status
    storage = flows.SyncSupabaseStorage.return_value
    events = Mock()
    events.attach_mock( storage.get_wa_operator_by_display, "phone")
    events.attach_mock( storage.get_active_flows_by_name, "lookup")
    events.attach_mock( flows.httpx.get, "get")
    events.attach_mock( flows.httpx.post, "ping")
    flows.main()
    result = json.loads(capsys.readouterr().out)
    assert result["healthy"] is True
    assert result["local_endpoint_health"] == { "status" : "active" }
    assert [ call[0] for call in events.mock_calls ] == [
        "phone", "lookup", "get", "get", "ping",
    ]
    fields = flows.httpx.get.call_args_list[0].kwargs["params"]["fields"]
    assert "health_status.phone_number(111)" in fields
    storage.upsert_flow.assert_not_called()
    storage.check_flow_registration.assert_not_called()
    storage.check_flow_waba_provisioning.assert_not_called()
    flows.provision_flow_waba.assert_not_called()
    storage.get_latest_flow_endpoint_availability.assert_not_called()


@pytest.mark.parametrize("failure", [
    "BLOCKED", "THROTTLED", "DEPRECATED", "limited", "unknown", "validation",
    "missing-key", "invalid-signature", "bad-key", "missing-endpoint",
    "http", "timeout", "plaintext", "bad-tag", "inactive", "wrong-shape",
])
def test_cli_health_check_reports_failures( health_cli, capsys, failure) -> None :
    
    metadata, keys = health_cli
    post = flows.httpx.post
    if failure in { "BLOCKED", "THROTTLED", "DEPRECATED" } :
        metadata["status"] = failure
        metadata["health_status"]["can_send_message"] = "BLOCKED"
    elif failure in { "limited", "unknown" } :
        metadata["health_status"] = (
            { "can_send_message" : "LIMITED" } if failure == "limited" else {}
        )
    elif failure == "validation" :
        metadata["validation_errors"] = [{ "message" : "Invalid screen" }]
    elif failure == "missing-key" :
        keys["data"] = []
    elif failure == "invalid-signature" :
        keys["data"][0]["business_public_key_signature_status"] = "INVALID"
    elif failure == "bad-key" :
        keys["data"][0]["business_public_key"] = "not PEM"
    elif failure == "missing-endpoint" :
        del metadata["endpoint_uri"]
    elif failure == "timeout" :
        post.side_effect = httpx.ReadTimeout("sensitive-request-details")
    elif failure in { "inactive", "wrong-shape" } :
        # Use the real endpoint response function and change its logical response.
        original = flows.encrypt_flow_response
        with pytest.MonkeyPatch.context() as patch :
            patch.setattr(flows, "encrypt_flow_response", lambda data, key, iv: original(
                { "data" : { "status" : "inactive" } } if failure == "inactive" else [],
                key, iv,
            ))
            with pytest.raises(SystemExit) as error :
                flows.main()
        assert error.value.code == 1
        assert json.loads(capsys.readouterr().out)["healthy"] is False
        return
    else :
        post.side_effect = None
        post.return_value = httpx.Response(
            503 if failure == "http" else 200,
            text = "AAAA" if failure == "bad-tag" else '{"data":{"status":"active"}}',
        )
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 1
    output = capsys.readouterr()
    result = json.loads(output.out)
    assert result["healthy"] is False
    assert "sensitive-request-details" not in output.out + output.err
    flows.SyncSupabaseStorage.return_value.upsert_flow.assert_not_called()
    flows.provision_flow_waba.assert_not_called()


def test_cli_health_check_static_flow( health_cli, capsys) -> None :
    
    metadata, _keys = health_cli
    del metadata["endpoint_uri"], metadata["data_api_version"]
    flows.main()
    result = json.loads(capsys.readouterr().out)
    assert result["healthy"] is True
    assert result["local_endpoint_health"]["status"] == "not_required"
    flows.httpx.post.assert_not_called()
    assert flows.httpx.get.call_count == 1


@pytest.mark.parametrize( "failure", [ "database", "missing", "ambiguous" ])
def test_cli_health_check_preflight( health_cli, failure) -> None :
    
    storage = flows.SyncSupabaseStorage.return_value
    if failure == "database" :
        storage.get_wa_operator_by_display.side_effect = InvalidPassword("denied")
    else :
        storage.get_active_flows_by_name.return_value *= 0 if failure == "missing" else 2
    with pytest.raises(SystemExit) :
        flows.main()
    flows.httpx.get.assert_not_called()
    flows.httpx.post.assert_not_called()


@pytest.mark.parametrize( "lookup", [ "found", "missing", "denied" ])
def test_cli_failed_health_reports_last_webhook( health_cli, capsys, lookup) -> None :
    
    metadata, _keys = health_cli
    metadata["health_status"] = {
        "can_send_message" : "BLOCKED",
        "entities" : [{
            "entity_type" : "FLOW", "id" : "456", "can_send_message" : "BLOCKED",
            "errors" : [{ "error_description" : "endpoint_available: blocked" }],
        }],
    }
    storage = flows.SyncSupabaseStorage.return_value
    latest = storage.get_latest_flow_endpoint_availability
    event = {
        "event" : "ENDPOINT_AVAILABILITY", "flow_id" : "456",
        "availability" : 100, "threshold" : 90, "alert_state" : "DEACTIVATED",
        "message" : "Flow endpoint availability successfully recovered.",
    }
    if lookup == "found" :
        latest.return_value = {
            "payload_id" : 17,
            "received_at" : datetime( 2026, 12, 17, tzinfo = UTC),
            "event_data" : event,
        }
    elif lookup == "denied" :
        latest.side_effect = InsufficientPrivilege("sensitive-db-details")
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 1
    output = capsys.readouterr()
    result = json.loads(output.out)
    latest.assert_called_once_with( "123", "456")
    assert "sensitive-db-details" not in output.out + output.err
    if lookup == "found" :
        assert result["last_availability_webhook"]["event_data"] == event
        assert result["last_availability_webhook"]["received_at"] == (
            "2026-12-17T00:00:00+00:00"
        )
        assert "historical" in output.err
    elif lookup == "missing" :
        assert result["last_availability_webhook"] is None
        assert "No endpoint-availability webhook" in output.err
    else :
        assert "InsufficientPrivilege" in result["availability_webhook_error"]


@pytest.mark.parametrize( "failure", [ "meta", "connection" ])
def test_cli_health_check_api_failure_does_not_imply_endpoint_unavailability(
    health_cli, capsys, failure,
) -> None :
    
    flows.httpx.get.side_effect = (
        flows.MetaGraphError("denied") if failure == "meta" else
        httpx.ConnectError("sensitive-request-details")
    )
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 1
    result = json.loads(capsys.readouterr().out)
    assert result["healthy"] is False
    assert result["local_endpoint_health"]["status"] == "unknown"
    assert "Meta health lookup failed" in result["meta_health_error"]
    assert "last_availability_webhook" not in result
    storage = flows.SyncSupabaseStorage.return_value
    storage.get_latest_flow_endpoint_availability.assert_not_called()
    flows.httpx.post.assert_not_called()


@pytest.fixture
def compare_cli( download_cli) :
    
    (path, _provision, _post), responses = download_cli
    path.write_bytes(responses[2].content)
    sys.argv[1] = "--compare"
    sys.argv.extend([ "--flow-json", str(path) ])
    return download_cli


@pytest.mark.parametrize( "status", [ "DRAFT", "PUBLISHED" ])
@pytest.mark.parametrize("difference", [
    "none", "whitespace", "keys", "unicode", "value", "array-order", "type",
])
def test_cli_compare_reports_byte_canonical_or_content_match(
    compare_cli, capsys, status, difference,
) -> None :
    
    (path, provision, post), responses = compare_cli
    metadata = responses[0].json()
    metadata["status"] = status
    responses[0] = httpx.Response( 200, json = metadata)
    remote = responses[2].json()
    if difference == "whitespace" :
        path.write_text(json.dumps( remote, ensure_ascii = False, indent = 4) + "\n")
    elif difference == "keys" :
        local = { "screens" : remote["screens"], "version" : remote["version"] }
        path.write_text(json.dumps(local))
    elif difference == "unicode" :
        path.write_text(json.dumps( remote, ensure_ascii = True))
    elif difference == "value" :
        remote["screens"][0]["title"] = "Changed title"
        responses[2] = httpx.Response( 200, json = remote)
    elif difference == "array-order" :
        remote["screens"].append({ "id" : "SECOND" })
        path.write_text(json.dumps(remote))
        remote["screens"].reverse()
        responses[2] = httpx.Response( 200, json = remote)
    elif difference == "type" :
        remote["screens"][0]["required"] = True
        path.write_text(json.dumps(remote))
        remote["screens"][0]["required"] = 1
        responses[2] = httpx.Response( 200, json = remote)
    original = path.read_bytes()
    files_before = set(path.parent.iterdir())
    
    if difference in { "value", "array-order", "type" } :
        with pytest.raises(SystemExit) as error :
            flows.main()
        assert error.value.code == 1
        expected = "Files differ: their canonical JSON representations are different."
    else :
        flows.main()
        expected = (
            "Files are identical byte-by-byte." if difference == "none" else
            "Files differ byte-by-byte, but their canonical JSON representations "
            "are identical."
        )
    output = capsys.readouterr()
    assert output.out.strip() == expected
    assert path.read_bytes() == original
    assert set(path.parent.iterdir()) == files_before
    assert flows.httpx.get.call_count == 3
    assert "headers" not in flows.httpx.get.call_args.kwargs
    storage = flows.SyncSupabaseStorage.return_value
    storage.upsert_flow.assert_not_called()
    storage.check_flow_registration.assert_not_called()
    storage.check_flow_waba_provisioning.assert_not_called()
    provision.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize("failure", [
    "missing-argument", "missing-file", "invalid-json", "not-object", "output",
])
def test_cli_compare_rejects_invalid_input_before_io( compare_cli, failure) -> None :
    
    (path, provision, post), _responses = compare_cli
    if failure == "missing-argument" :
        del sys.argv[-2:]
    elif failure == "missing-file" :
        path.unlink()
    elif failure == "invalid-json" :
        path.write_text("{")
    elif failure == "not-object" :
        path.write_text("[]")
    else :
        sys.argv.extend([ "--output", str(path) ])
    with pytest.raises(SystemExit) as error :
        flows.main()
    assert error.value.code == 2
    flows.SyncSupabaseStorage.assert_not_called()
    flows.httpx.get.assert_not_called()
    provision.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize( "failure", [ "database", "http", "invalid-json" ])
def test_cli_compare_does_not_report_a_match_when_lookup_fails(
    compare_cli, failure, capsys,
) -> None :
    
    (path, _provision, post), responses = compare_cli
    original = path.read_bytes()
    storage = flows.SyncSupabaseStorage.return_value
    if failure == "database" :
        storage.get_wa_operator_by_display.side_effect = InvalidPassword("denied")
    elif failure == "http" :
        responses[2] = httpx.Response(503)
    else :
        responses[2] = httpx.Response( 200, text = "{")
    with pytest.raises( SystemExit if failure == "database" else RuntimeError) :
        flows.main()
    assert not capsys.readouterr().out
    assert path.read_bytes() == original
    storage.upsert_flow.assert_not_called()
    post.assert_not_called()


@pytest.mark.parametrize( "local_available", [ False, True ])
@pytest.mark.parametrize( "meta_available", [ False, True ])
def test_cli_health_checks_report_each_network_separately(
    health_cli, capsys, local_available, meta_available,
) -> None :
    
    metadata, _keys = health_cli
    if not meta_available :
        metadata["health_status"] = {
            "can_send_message" : "BLOCKED",
            "entities" : [{
                "entity_type" : "FLOW", "id" : "456", "can_send_message" : "BLOCKED",
                "errors" : [{ "error_description" : "endpoint_available: blocked" }],
            }],
        }
    if not local_available :
        flows.httpx.post.side_effect = httpx.ConnectError("Local DNS lookup failed")
    if local_available and meta_available :
        flows.main()
    else :
        with pytest.raises(SystemExit) as error :
            flows.main()
        assert error.value.code == 1
    output = capsys.readouterr()
    result = json.loads(output.out)
    assert result["local_endpoint_health"]["status"] == (
        "active" if local_available else "failed"
    )
    assert result["meta_endpoint_health"]["status"] == (
        "available" if meta_available else "unavailable"
    )
    assert "Local endpoint:" in output.err
    assert "Meta endpoint:" in output.err
    flows.httpx.post.assert_called_once()
    lookup = flows.SyncSupabaseStorage.return_value.get_latest_flow_endpoint_availability
    if meta_available :
        lookup.assert_not_called()
        assert "last_availability_webhook" not in result
    else :
        lookup.assert_called_once_with( "123", "456")
        assert result["last_availability_webhook"] is None


@pytest.mark.parametrize( "entity_type", [ "WABA", "BUSINESS", "APP", "FLOW" ])
def test_cli_health_account_restrictions_do_not_fetch_availability_webhook(
    health_cli, capsys, entity_type,
) -> None :
    
    metadata, _keys = health_cli
    metadata["health_status"] = {
        "can_send_message" : "BLOCKED",
        "entities" : [{
            "entity_type" : entity_type, "can_send_message" : "BLOCKED",
            "errors" : [{ "error_description" : "app_check: connect an app" }],
        }],
    }
    with pytest.raises(SystemExit) :
        flows.main()
    result = json.loads(capsys.readouterr().out)
    assert result["local_endpoint_health"]["status"] == "active"
    assert result["meta_endpoint_health"]["status"] == "unknown"
    storage = flows.SyncSupabaseStorage.return_value
    storage.get_latest_flow_endpoint_availability.assert_not_called()


def test_cli_health_reports_missing_endpoint_on_both_checks( health_cli, capsys) -> None :
    
    metadata, _keys = health_cli
    del metadata["endpoint_uri"]
    with pytest.raises(SystemExit) :
        flows.main()
    result = json.loads(capsys.readouterr().out)
    assert result["local_endpoint_health"]["status"] == "not_configured"
    assert result["meta_endpoint_health"]["status"] == "not_configured"
    flows.httpx.post.assert_not_called()


def test_cli_health_attempts_local_ping_when_meta_health_lookup_fails(
    health_cli, capsys,
) -> None :
    
    metadata, keys = health_cli
    storage = flows.SyncSupabaseStorage.return_value
    storage.get_active_flows_by_name.return_value[0].update(
        endpoint_uri = metadata["endpoint_uri"], data_api_version = "3.0",
    )
    flows.httpx.get.side_effect = [
        flows.MetaGraphError("Health lookup denied"),
        httpx.Response( 200, json = keys),
    ]
    with pytest.raises(SystemExit) :
        flows.main()
    result = json.loads(capsys.readouterr().out)
    assert result["local_endpoint_health"]["status"] == "active"
    assert result["meta_endpoint_health"]["status"] == "unknown"
    assert result["endpoint_uri_source"] == "database"
    storage.get_latest_flow_endpoint_availability.assert_not_called()
    flows.httpx.post.assert_called_once()
