"""
Flow administration authentication and subprocess boundaries; no live services required.
"""

import asyncio
import httpx
import json
import os
import unittest

from contextlib import (
    redirect_stderr,
    redirect_stdout,
)
from fastapi.responses import PlainTextResponse
from fastapi.testclient import TestClient
from io import StringIO
from pathlib import Path
from pydantic import ValidationError
from types import SimpleNamespace
from unittest.mock import (
    AsyncMock,
    Mock,
    patch,
)

from wa_agents import flows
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
            _fetch_one = AsyncMock(side_effect = AssertionError("Unexpected database I/O")),
        )
        self.worker = WhatsAppAPIWorker(
            handler_cls = Handler, queue = queue, enable_admin = True,
        )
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
                health = self.client.get( "/admin/health", headers = headers)
                self.assertEqual( health.status_code, 401)
                self.assertEqual( health.headers["www-authenticate"], "Bearer")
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
            health = self.client.get( "/admin/health", headers = self.headers)
            self.assertEqual( health.status_code, 503)
        self.run_command.assert_not_called()

    def test_admin_health_identifies_service_without_external_io(self) -> None :

        with patch("wa_agents.api_worker.SyncSupabaseStorage") as storage :
            storage.return_value.get_api_worker_configuration.return_value = None
            worker = WhatsAppAPIWorker(
                title         = "TIA WhatsApp Worker",
                enable_admin  = True,
                configuration = "tia-wa-worker",
                handler_cls   = Handler,
                queue         = self.worker.queue,
            )
            storage.reset_mock()
            response = TestClient(worker).get( "/admin/health", headers = self.headers)
            storage.assert_not_called()
        self.assertEqual( response.status_code, 200)
        self.assertEqual( response.headers["cache-control"], "no-store")
        self.assertEqual( response.json(), {
            "authenticated"        : True,
            "service"              : "TIA WhatsApp Worker",
            "worker_configuration" : "tia-wa-worker",
            "handler_keys"         : [ "test" ],
            "flow_endpoint_path"   : "/flows/{waba_id}",
        })
        self.worker.queue._fetch_one.assert_not_called()
        self.run_command.assert_not_called()

    def test_authorized_command_uses_worker_database(self) -> None :

        for operation in ( "publish", "reprovision-keys" ) :
            with self.subTest(operation = operation) :
                self.run_command.reset_mock()
                command = self.command | { "operation" : operation }
                response = self.client.post(
                    url = "/admin/flows", json = command, headers = self.headers,
                )
                self.assertEqual( response.status_code, 200)
                self.assertEqual(
                    response.json(), self.run_command.return_value.model_dump(),
                )
                self.run_command.assert_awaited_once_with(
                    FlowAdminCommand(**command), "postgresql://test",
                )

    def test_reprovision_requires_auth_and_rejects_creation_options(self) -> None :

        command = self.command | { "operation" : "reprovision-keys" }
        response = self.client.post( "/admin/flows", json = command)
        self.assertEqual( response.status_code, 401)
        for changes in (
            { "flow_name" : None },
            { "handler_key" : "test" },
            { "flow_json" : "{}" },
            { "flow_category" : [ "OTHER" ] },
            { "endpoint_base_uri" : "https://worker.example.com" },
        ) :
            with self.subTest(changes = changes) :
                response = self.client.post(
                    url = "/admin/flows", json = command | changes, headers = self.headers,
                )
                self.assertEqual( response.status_code, 422)
        self.run_command.assert_not_called()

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
            enable_admin = True,
            apps        = ( { "app" : "test", "id" : "123", "secret" : "secret" }, ),
            handler_cls = Handler,
            queue       = self.worker.queue,
        )
        response = TestClient(server).post( "/admin/flows", json = self.command)
        self.assertEqual( response.status_code, 401)
        health = TestClient(server).get("/admin/health")
        self.assertEqual( health.status_code, 401)
        health = TestClient(server).get( "/admin/health", headers = self.headers)
        self.assertEqual( health.status_code, 200)
        self.assertTrue(health.json()["authenticated"])
        self.assertIsNone(health.json()["worker_configuration"])
        self.run_command.assert_not_called()


class FlowAdminExecutionTests (unittest.IsolatedAsyncioTestCase) :

    async def test_all_operations_use_isolated_files_and_literal_arguments(self) -> None :

        content = '{\r\n  "version": "7.1", "screens": []\r\n}\r\n'
        for operation in (
            "create-draft", "reprovision-keys", "publish", "update",
            "health-check", "download", "compare",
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
                    self.assertNotIn( "NEW_ENCRYPTION_KEY", kwargs["env"])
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

                with (
                    patch.dict( os.environ, { "NEW_ENCRYPTION_KEY" : "replacement" }),
                    patch( "asyncio.create_subprocess_exec", side_effect = launch),
                ) :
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


class FlowReprovisionTests (unittest.TestCase) :

    def setUp(self) -> None :

        self.storage = Mock(database_url = "postgresql://worker")
        self.storage.get_wa_operator_by_display.return_value = {
            "waba_id" : "123", "phone_number_id" : "456",
        }
        self.registration = {
            "flow_id" : "789", "flow_key" : "test", "handler_key" : "test",
        }
        self.storage.get_active_flows_by_name.return_value = [ self.registration ]
        self.metadata = {
            "name" : "test", "status" : "DRAFT",
            "whatsapp_business_account" : { "id" : "123" },
            "endpoint_uri" : "https://worker.example.com/flows/123",
        }
        self.signature = "VALID"
        self.generate = Mock(return_value = ( "private", "public", "f" * 64 ))
        self.upload = Mock()
        self.stdout = StringIO()
        self.stderr = StringIO()

        def graph_get( url, **kwargs) :

            payload = (
                { "data" : [ { "business_public_key_signature_status" : self.signature } ] }
                if url.endswith("/whatsapp_business_encryption") else self.metadata
            )
            return httpx.Response( 200, json = payload)

        self.graph_get = Mock(side_effect = graph_get)
        self.graph_post = Mock(side_effect = AssertionError("Unexpected Flow mutation"))
        for context in (
            patch.multiple(
                flows,
                SyncSupabaseStorage    = Mock(return_value = self.storage),
                generate_flow_key_pair = self.generate,
                upload_flow_public_key = self.upload,
                write_headers          = Mock(return_value = {}),
            ),
            patch.object( flows.httpx, "get", self.graph_get),
            patch.object( flows.httpx, "post", self.graph_post),
            patch.object( flows.sys, "argv", [
                "flows", "--reprovision-keys",
                "--display-phone-number=593999999999", "--flow-name=test",
            ]),
            redirect_stdout(self.stdout),
            redirect_stderr(self.stderr),
        ) :
            self.enterContext(context)

    def test_replaces_database_keys_and_uploads_without_changing_flow(self) -> None :

        for status in ( "DRAFT", "PUBLISHED" ) :
            with self.subTest(status = status) :
                self.metadata["status"] = status
                self.stdout.seek(0)
                self.stdout.truncate()
                self.storage.reset_mock()
                self.upload.reset_mock()
                flows.main()
                self.storage.check_flow_waba_provisioning.assert_called_once_with("123")
                self.storage.upsert_flow_waba.assert_called_once_with(
                    "123", "public", "f" * 64, "private",
                )
                self.upload.assert_called_once_with( "456", "public")
                self.storage.upsert_flow.assert_not_called()
                self.graph_post.assert_not_called()
                result = json.loads(self.stdout.getvalue())
                self.assertEqual( result["flow_id"], "789")
                self.assertEqual( result["flow_status"], status)
                self.assertEqual( result["phone_number_ids"], [ "456" ])
                self.assertEqual( result["public_key_fingerprint"], "f" * 64)
                self.assertNotIn( "private", result)
                self.assertIn( "shared WABA key", self.stderr.getvalue())

    def test_missing_or_ambiguous_registration_stops_before_meta(self) -> None :

        for matches in ( [], [ self.registration, self.registration ] ) :
            with self.subTest(matches = len(matches)) :
                self.storage.get_active_flows_by_name.return_value = matches
                with self.assertRaises(SystemExit) as raised :
                    flows.main()
                self.assertEqual( raised.exception.code, 2)
        self.graph_get.assert_not_called()
        self.generate.assert_not_called()
        self.upload.assert_not_called()

    def test_key_preflight_failure_stops_before_meta_and_generation(self) -> None :

        self.storage.check_flow_waba_provisioning.side_effect = RuntimeError("no access")
        with self.assertRaisesRegex( SystemExit, "Database preflight failed") :
            flows.main()
        self.graph_get.assert_not_called()
        self.generate.assert_not_called()
        self.upload.assert_not_called()

    def test_wrong_waba_or_ineligible_status_does_not_replace_keys(self) -> None :

        for changes in (
            { "whatsapp_business_account" : { "id" : "other" } },
            { "status" : "DEPRECATED" },
        ) :
            with self.subTest(changes = changes) :
                with patch.dict( self.metadata, changes) :
                    with self.assertRaises(SystemExit) as raised :
                        flows.main()
                self.assertEqual( raised.exception.code, 2)
        self.generate.assert_not_called()
        self.upload.assert_not_called()
        self.storage.upsert_flow_waba.assert_not_called()

    def test_failed_database_write_does_not_upload(self) -> None :

        self.storage.upsert_flow_waba.return_value = None
        with self.assertRaisesRegex( RuntimeError, "Unable to persist") :
            flows.main()
        self.upload.assert_not_called()

    def test_failed_upload_or_verification_reports_partial_completion(self) -> None :

        for upload_error in ( httpx.ConnectError("unavailable"), None ) :
            with self.subTest(upload_error = upload_error) :
                self.upload.side_effect = upload_error
                self.signature = "INVALID"
                self.storage.reset_mock()
                with self.assertRaisesRegex( RuntimeError, "Flow key") :
                    flows.main()
                self.storage.upsert_flow_waba.assert_called_once()
                self.storage.upsert_flow.assert_not_called()
                self.assertEqual( self.stdout.getvalue(), "")
                self.assertIn( "may already have changed", self.stderr.getvalue())
