import json
import sys

import httpx
import pytest

from unittest.mock import Mock

from wa_agents import flows
from wa_agents.io_functions import MetaGraphError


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
    monkeypatch.setattr( flows, "provision_flow_waba", provision)
    monkeypatch.setattr( flows.httpx, "post", post)
    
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
        httpx.Response( 200, json = { "id" : "456" }),
        httpx.Response( 200, json = { "success" : True }),
    ]
    flows.main()
    
    provision.assert_called_once_with( "123", [ "111", "222" ])
    payload = post.call_args_list[0].kwargs["json"]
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
    
    provision.assert_called_once_with( "123", [ "111" ])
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
    
    with pytest.raises(( MetaGraphError, RuntimeError)) :
        flows.main()
    
    provision.assert_not_called()
    assert post.call_count == ( 1 if stage in { "create", "validation" } else 2 )
    output = capsys.readouterr()
    assert not output.out
    if stage != "create" :
        assert "456" in output.err
