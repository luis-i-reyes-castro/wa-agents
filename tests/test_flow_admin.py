"""
Flow administration authentication and subprocess boundaries; no live services required.
"""

import asyncio
import os
import unittest

from fastapi.responses import PlainTextResponse
from fastapi.testclient import TestClient
from pathlib import Path
from pydantic import ValidationError
from types import SimpleNamespace
from unittest.mock import (
    AsyncMock,
    Mock,
    patch,
)

from wa_agents.api_server import WhatsAppAPIServer
from wa_agents.api_worker import WhatsAppAPIWorker
from wa_agents.flow_admin import (
    FlowAdminCommand,
    FlowAdminResult,
    run_flow_command,
)


class Handler :
    HANDLER_KEY = "test"


class FlowAdminRouteTests (unittest.TestCase) :

    def setUp(self) -> None :

        queue = SimpleNamespace(
            storage = SimpleNamespace(database_url = "postgresql://test"),
        )
        self.worker = WhatsAppAPIWorker( handler_cls = Handler, queue = queue)
        self.client = TestClient(self.worker)
        self.command = {
            "operation" : "publish", "display_phone_number" : "593999999999",
            "flow_name" : "test",
        }
        self.headers = { "Authorization" : "Bearer admin-secret" }
        environment = patch.dict( os.environ, { "ADMIN_TOKEN" : "admin-secret" })
        environment.start()
        self.addCleanup(environment.stop)
        runner = patch( "wa_agents.api_worker.run_flow_command", new_callable = AsyncMock)
        self.run_command = runner.start()
        self.addCleanup(runner.stop)
        self.run_command.return_value = FlowAdminResult(
            exit_code = 0, stdout = '{"flow_status":"PUBLISHED"}\n', stderr = "",
        )

    def test_unauthorized_requests_do_not_execute(self) -> None :

        for authorization in ( None, "Basic admin-secret", "Bearer wrong", "Bearer" ) :
            with self.subTest(authorization = authorization) :
                headers = { "Authorization" : authorization } if authorization else {}
                response = self.client.post(
                    url = "/admin/flows", json = self.command, headers = headers,
                )
                self.assertEqual( response.status_code, 401)
                self.assertEqual( response.headers["www-authenticate"], "Bearer")
        self.run_command.assert_not_called()

    def test_missing_or_blank_configuration_fails_closed(self) -> None :

        for token in ( None, "", "   " ) :
            if token is None :
                os.environ.pop("ADMIN_TOKEN")
            else :
                os.environ["ADMIN_TOKEN"] = token
            response = self.client.post(
                url = "/admin/flows", json = self.command, headers = self.headers,
            )
            self.assertEqual( response.status_code, 503)
        self.run_command.assert_not_called()

    def test_authorized_command_uses_worker_database(self) -> None :

        response = self.client.post(
            url = "/admin/flows", json = self.command, headers = self.headers,
        )
        self.assertEqual( response.status_code, 200)
        self.assertEqual( response.json(), self.run_command.return_value.model_dump())
        self.run_command.assert_awaited_once_with(
            FlowAdminCommand(**(self.command)), "postgresql://test",
        )

    def test_invalid_inputs_do_not_execute(self) -> None :

        for changes in (
            { "operation" : "delete" },
            { "flow_json" : "{}" },
            { "output" : "/etc/passwd" },
            { "database_url" : "postgresql://other" },
            { "flow_name" : None },
        ) :
            with self.subTest(changes = changes) :
                response = self.client.post(
                    url     = "/admin/flows",
                    json    = self.command | changes,
                    headers = self.headers,
                )
                self.assertEqual( response.status_code, 422)
        self.run_command.assert_not_called()

    def test_cli_nonzero_status_is_preserved(self) -> None :

        self.run_command.return_value = FlowAdminResult(
            exit_code = 1, stdout = "", stderr = "Meta rejected publication",
        )
        response = self.client.post(
            url = "/admin/flows", json = self.command, headers = self.headers,
        )
        self.assertEqual( response.status_code, 200)
        self.assertEqual( response.json()["exit_code"], 1)

    def test_timeout_reports_possible_partial_completion(self) -> None :

        self.run_command.side_effect = TimeoutError
        response = self.client.post(
            url = "/admin/flows", json = self.command, headers = self.headers,
        )
        self.assertEqual( response.status_code, 504)
        self.assertIn( "changes may have completed", response.json()["detail"])

    def test_meta_data_endpoint_does_not_require_admin_token(self) -> None :

        self.worker.flow_service.handle = AsyncMock(
            return_value = PlainTextResponse("encrypted-response"),
        )
        response = self.client.post( "/flows/123", json = { "encrypted" : "payload" })
        self.assertEqual( response.status_code, 200)
        self.worker.flow_service.handle.assert_awaited_once_with(
            "123", { "encrypted" : "payload" },
        )

    def test_combined_server_includes_protected_route(self) -> None :

        server = WhatsAppAPIServer(
            apps        = ( { "app" : "test", "id" : "123", "secret" : "secret" }, ),
            handler_cls = Handler,
            queue       = self.worker.queue,
        )
        response = TestClient(server).post( "/admin/flows", json = self.command)
        self.assertEqual( response.status_code, 401)


class FlowAdminExecutionTests (unittest.IsolatedAsyncioTestCase) :

    async def test_all_operations_use_isolated_files_and_literal_arguments(self) -> None :

        content = '{\r\n  "version": "7.1", "screens": []\r\n}\r\n'
        for operation in (
            "create-draft", "publish", "update", "health-check", "download", "compare",
        ) :
            with self.subTest(operation = operation) :
                options = {
                    "operation" : operation, "display_phone_number" : "593999999999",
                }
                if operation == "create-draft" :
                    options.update(
                        handler_key       = "test",
                        flow_json         = content,
                        flow_category     = [ "CUSTOMER_SUPPORT", "OTHER" ],
                        endpoint_base_uri = "https://worker.example.com",
                    )
                else :
                    options["flow_name"] = "--help; $(false)"
                    if operation in { "update", "compare" } :
                        options["flow_json"] = content

                directories = []

                async def launch( *arguments, **kwargs) :

                    directory = Path(kwargs["cwd"])
                    directories.append(directory)
                    self.assertIn( f"--{operation}", arguments)
                    self.assertEqual(
                        kwargs["env"]["SUPABASE_DB_CONNECTION_URL_IPv4"],
                        "postgresql://worker",
                    )
                    self.assertNotIn( "ADMIN_TOKEN", kwargs["env"])
                    if operation == "create-draft" :
                        self.assertEqual(
                            ( directory / "test.json" ).read_bytes(), content.encode(),
                        )
                        self.assertIn( "--flow-category=OTHER", arguments)
                        self.assertIn(
                            "--endpoint-base-uri=https://worker.example.com", arguments,
                        )
                    else :
                        self.assertIn( "--flow-name=--help; $(false)", arguments)
                        if "flow_json" in options :
                            self.assertEqual(
                                ( directory / "flow.json" ).read_bytes(), content.encode(),
                            )
                            self.assertIn( "--flow-json=flow.json", arguments)
                    return SimpleNamespace(
                        returncode  = 1,
                        communicate = AsyncMock(
                            return_value = ( content.encode(), b"note" ),
                        ),
                    )

                with patch( "asyncio.create_subprocess_exec", side_effect = launch) :
                    result = await run_flow_command(
                        FlowAdminCommand(**options), "postgresql://worker",
                    )
                self.assertEqual( result.exit_code, 1)
                self.assertEqual( result.stdout, content)
                self.assertEqual( result.stderr, "note")
                self.assertFalse(directories[0].exists())

    async def test_interrupted_command_kills_and_reaps_child(self) -> None :

        command = FlowAdminCommand(
            operation = "download", display_phone_number = "123", flow_name = "test",
        )
        for error in ( asyncio.CancelledError, TimeoutError ) :
            with self.subTest(error = error) :
                process = SimpleNamespace(
                    returncode  = None,
                    communicate = AsyncMock(side_effect = [ error, ( b"", b"" ) ]),
                    kill        = Mock(),
                )
                with patch( "asyncio.create_subprocess_exec", return_value = process) :
                    with self.assertRaises(error) :
                        await run_flow_command( command, "postgresql://worker")
                process.kill.assert_called_once()
                self.assertEqual( process.communicate.await_count, 2)

    async def test_real_cli_preflight_without_database_or_meta(self) -> None :

        command = FlowAdminCommand(
            operation            = "create-draft",
            display_phone_number = "123",
            handler_key          = "test",
            flow_json            = "{}",
            endpoint_base_uri    = "http://invalid.example.com",
        )
        result = await run_flow_command( command, "postgresql://unused")
        self.assertEqual( result.exit_code, 2)
        self.assertIn( "Invalid --endpoint-base-uri", result.stderr)
        self.assertNotIn( "Traceback", result.stderr)

    def test_creation_rejects_paths_and_invalid_json(self) -> None :

        for changes in (
            { "handler_key" : "../escape" },
            { "handler_key" : "/absolute" },
            { "handler_key" : "nested/name" },
            { "flow_json" : None },
            { "flow_json" : "[]" },
            { "flow_json" : "not JSON" },
            { "flow_json" : '{"value":"\ud800"}' },
        ) :
            with self.subTest(changes = changes) :
                data = {
                    "operation" : "create-draft", "display_phone_number" : "123",
                    "handler_key" : "test", "flow_json" : "{}",
                }
                with self.assertRaises(ValidationError) :
                    FlowAdminCommand.model_validate(data | changes)
