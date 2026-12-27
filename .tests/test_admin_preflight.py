"""
Admin opt-in and SQL privilege checks; --database-url must name a disposable database.
"""

import argparse
import json
import os
import psycopg
import unittest

from fastapi import (
    HTTPException,
    status,
)
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import ValidationError
from types import SimpleNamespace
from typing import get_args
from unittest.mock import (
    AsyncMock,
    patch,
)
from uuid import uuid4

from wa_agents.admin_preflight import (
    FLOW_SCRIPTS,
    MaintenanceAdminOperation,
    SQL_DIRECTORY,
    SQLPrivilege,
    run_admin_preflight,
    sql_privileges,
)
from wa_agents.admin_requests import MAINTENANCE_SCRIPTS
from wa_agents.api_server import WhatsAppAPIServer
from wa_agents.api_worker import (
    WhatsAppAPIWorker,
    create_key_maintenance_app,
)
from wa_agents.flow_admin import FlowAdminOperation


DATABASE_URL = None
ADMIN_GETS = (
    "/admin/health", "/admin/db/health",
    "/admin/check-key",
    "/admin/flows/preflight?operation=publish",
    "/admin/maintenance/preflight?operation=reset-contact",
)
ADMIN_POSTS = (
    "/admin/init-key-check", "/admin/rotate-key",
    "/admin/flows", "/admin/reset-contact", "/admin/reset-phone-number",
    "/admin/close-cases-and-flow-sessions",
)


class Handler :
    HANDLER_KEY = "test"


class AdminOptInTests (unittest.TestCase) :

    def setUp(self) -> None :
        
        self.queue = SimpleNamespace(
            storage = SimpleNamespace(database_url = "postgresql://worker"),
        )
        self.headers = { "Authorization" : "Bearer admin-secret" }

    def test_worker_and_server_default_to_no_admin_routes(self) -> None :
        
        for App in ( WhatsAppAPIWorker, WhatsAppAPIServer ) :
            for token in ( "", "admin-secret" ) :
                with self.subTest( App = App.__name__, token = bool(token)) :
                    with patch.dict( os.environ, { "ADMIN_TOKEN" : token }) :
                        options = (
                            { "apps" : ( { "app" : "test", "id" : "123", "secret" : "test" }, ) }
                            if App is WhatsAppAPIServer else {}
                        )
                        app = App( handler_cls = Handler, queue = self.queue, **options)
                        client = TestClient(app)
                        for path in ADMIN_GETS :
                            self.assertEqual(
                                client.get( path, headers = self.headers).status_code, 404,
                            )
                        for path in ADMIN_POSTS :
                            self.assertEqual(
                                client.post( path, headers = self.headers).status_code, 404,
                            )
                        self.assertFalse(any(
                            route.path.startswith("/admin/") for route in app.routes
                        ))
                        self.assertTrue(any(
                            route.path == "/flows/{waba_id}" for route in app.routes
                        ))

    def test_enabled_preflights_require_token_and_use_worker_database(self) -> None :
        
        for App in ( WhatsAppAPIWorker, WhatsAppAPIServer ) :
            with self.subTest(App = App.__name__) :
                options = (
                    { "apps" : ( { "app" : "test", "id" : "123", "secret" : "test" }, ) }
                    if App is WhatsAppAPIServer else {}
                )
                client = TestClient(App(
                    handler_cls = Handler,
                    queue = self.queue,
                    enable_admin = True,
                    **options,
                ))
                with (
                    patch.dict( os.environ, { "ADMIN_TOKEN" : "admin-secret" }),
                    patch(
                        "wa_agents.api_worker.run_admin_preflight",
                        new_callable = AsyncMock,
                    ) as runner,
                ) :
                    runner.return_value = JSONResponse({ "connected" : True })
                    for path in ADMIN_GETS[1:] :
                        self.assertEqual( client.get(path).status_code, 401)
                        self.assertEqual(client.get(
                            path, headers = { "Authorization" : "Bearer wrong" },
                        ).status_code, 401)
                    runner.assert_not_called()
                    self.assertEqual(client.get(
                        "/admin/db/health", headers = self.headers,
                    ).status_code, 200)
                    runner.assert_awaited_with("postgresql://worker")
                    for operation, scripts in FLOW_SCRIPTS.items() :
                        response = client.get(
                            f"/admin/flows/preflight?operation={operation}",
                            headers = self.headers,
                        )
                        self.assertEqual( response.status_code, 200)
                        runner.assert_awaited_with(
                            database_url = "postgresql://worker",
                            operation = operation,
                            scripts = scripts,
                        )
                    for operation in get_args(MaintenanceAdminOperation) :
                        response = client.get(
                            f"/admin/maintenance/preflight?operation={operation}",
                            headers = self.headers,
                        )
                        self.assertEqual( response.status_code, 200)
                        runner.assert_awaited_with(
                            database_url = "postgresql://worker",
                            operation = operation,
                            scripts = (
                                "admin_maintenance_preflight.sql",
                                MAINTENANCE_SCRIPTS[operation.replace( "-", "_")],
                            ),
                        )
                    runner.reset_mock()
                    for path in (
                        "/admin/flows/preflight",
                        "/admin/flows/preflight?operation=delete",
                        "/admin/maintenance/preflight?operation=../../escape",
                    ) :
                        self.assertEqual(client.get(
                            path, headers = self.headers,
                        ).status_code, 422)
                    os.environ["ADMIN_TOKEN"] = ""
                    for path in ADMIN_GETS :
                        self.assertEqual(client.get(
                            path, headers = self.headers,
                        ).status_code, 503)
                    runner.assert_not_called()


class PrivilegeAnalysisTests (unittest.TestCase) :

    def test_requirements_are_frozen_models_and_deduplicate(self) -> None :
        
        script = "SELECT * FROM wa_agents.api_contacts;"
        requirements = sql_privileges(script + script)
        
        self.assertEqual( len(requirements), 2)
        for requirement in requirements :
            self.assertIsInstance( requirement, SQLPrivilege)
            with self.assertRaises(ValidationError) :
                requirement.privilege = "DELETE"

    def test_all_operations_have_analyzable_packaged_queries(self) -> None :
        
        self.assertEqual( set(FLOW_SCRIPTS), set(get_args(FlowAdminOperation)))
        scripts = { filename for files in FLOW_SCRIPTS.values() for filename in files }
        scripts.update(MAINTENANCE_SCRIPTS.values())
        scripts.add("admin_maintenance_preflight.sql")
        for filename in scripts :
            with self.subTest(filename = filename) :
                requirements = sql_privileges(( SQL_DIRECTORY / filename ).read_text())
                self.assertTrue(requirements)
                self.assertIn(
                    SQLPrivilege(
                        object_type    = "schema",
                        schema_name    = "wa_agents",
                        privilege      = "USAGE",
                    ),
                    requirements,
                )

    def test_upsert_requires_insert_update_and_select_without_cte_grants(self) -> None :
        
        requirements = sql_privileges(( SQL_DIRECTORY / "upsert_flow.sql" ).read_text())
        self.assertEqual(
            { r.privilege for r in requirements if r.object_name == "api_flows" },
            { "SELECT", "INSERT", "UPDATE" },
        )
        self.assertFalse(any(r.object_name.lower().startswith("cte_") for r in requirements))
        requirements = sql_privileges(
            ( SQL_DIRECTORY / "upsert_flow_waba.sql" ).read_text(),
        )
        self.assertIn(
            SQLPrivilege(
                object_type    = "function",
                schema_name    = "wa_agents",
                object_name    = "encrypt_text",
                privilege      = "EXECUTE",
                argument_count = 2,
            ),
            requirements,
        )

    def test_locking_and_conditional_updates_are_included(self) -> None :
        
        requirements = sql_privileges(
            ( SQL_DIRECTORY / "admin_maintenance_preflight.sql" ).read_text(),
        )
        self.assertIn(
            SQLPrivilege(
                object_type    = "table",
                schema_name    = "wa_agents",
                object_name    = "api_phone_numbers",
                privilege      = "UPDATE",
            ),
            requirements,
        )
        requirements = sql_privileges(
            ( SQL_DIRECTORY / "close_cases_and_flow_sessions.sql" ).read_text(),
        )
        self.assertIn(
            SQLPrivilege(
                object_type    = "table",
                schema_name    = "wa_agents",
                object_name    = "api_flow_sessions",
                privilege      = "UPDATE",
            ),
            requirements,
        )
        self.assertFalse(any(r.privilege == "DELETE" for r in requirements))

    def test_reset_deletes_and_subquery_reads_are_included(self) -> None :
        
        requirements = sql_privileges(( SQL_DIRECTORY / "reset_contact.sql" ).read_text())
        self.assertEqual( len([ r for r in requirements if r.privilege == "DELETE" ]), 9)
        self.assertIn(
            SQLPrivilege(
                object_type    = "table",
                schema_name    = "wa_agents",
                object_name    = "api_contacts",
                privilege      = "SELECT",
            ),
            requirements,
        )
        self.assertNotIn(
            SQLPrivilege(
                object_type    = "table",
                schema_name    = "wa_agents",
                object_name    = "api_contacts",
                privilege      = "DELETE",
            ),
            requirements,
        )

    def test_dynamic_or_unsupported_sql_fails_closed(self) -> None :
        
        for script in (
            "DO $$ BEGIN EXECUTE 'DELETE FROM wa_agents.api_contacts'; END; $$;",
            "TRUNCATE wa_agents.api_contacts;",
            "SELECT * INTO new_table FROM wa_agents.api_contacts;",
            "SELECT * FROM unqualified_table;",
        ) :
            with self.subTest(script = script) :
                with self.assertRaises(ValueError) :
                    sql_privileges(script)


class PreflightFailureTests (unittest.IsolatedAsyncioTestCase) :

    async def test_connection_failure_does_not_leak_credentials(self) -> None :
        
        with patch(
            "wa_agents.admin_preflight.AsyncConnection.connect",
            new_callable = AsyncMock,
        ) as connect :
            connect.side_effect = psycopg.OperationalError("password=private-secret")
            with self.assertRaises(HTTPException) as raised :
                await run_admin_preflight("postgresql://unused")
        self.assertEqual( raised.exception.status_code, 503)
        self.assertNotIn( "private-secret", raised.exception.detail)

    async def test_analysis_failure_does_not_report_success_or_connect(self) -> None :
        
        with (
            patch( "wa_agents.admin_preflight.sql_privileges", side_effect = ValueError),
            patch("wa_agents.admin_preflight.AsyncConnection.connect") as connect,
        ) :
            with self.assertRaises(HTTPException) as raised :
                await run_admin_preflight(
                    "postgresql://unused", scripts = FLOW_SCRIPTS["publish"],
                )
        self.assertEqual( raised.exception.status_code, 500)
        connect.assert_not_called()


class PrivilegeDatabaseTests (unittest.IsolatedAsyncioTestCase) :

    def setUp(self) -> None :
        
        if not DATABASE_URL :
            self.skipTest("Pass --database-url for a disposable PostgreSQL database")
        self.db = psycopg.connect( DATABASE_URL, autocommit = True)
        self.addCleanup(self.db.close)
        self.role = "admin_check_" + uuid4().hex
        password = uuid4().hex
        self.db.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(
            sql.Identifier(self.role), sql.Literal(password),
        ))
        self.addCleanup(
            self.db.execute,
            sql.SQL("DROP ROLE {}").format(sql.Identifier(self.role)),
        )
        self.addCleanup(
            self.db.execute,
            sql.SQL("DROP OWNED BY {}").format(sql.Identifier(self.role)),
        )
        self.database_url = make_conninfo(
            conninfo = DATABASE_URL, user = self.role, password = password,
        )

    def grant( self, privileges : str, target : str) -> None :
        
        self.db.execute(sql.SQL("GRANT {} ON {} TO {}").format(
            sql.SQL(privileges), sql.SQL(target), sql.Identifier(self.role),
        ))

    async def test_connection_and_missing_schema_grant(self) -> None :
        
        response = await run_admin_preflight(self.database_url)
        self.assertEqual( response.status_code, 200)
        self.assertEqual( json.loads(response.body)["role"], self.role)
        response = await run_admin_preflight(
            self.database_url, scripts = FLOW_SCRIPTS["publish"],
        )
        self.assertEqual( response.status_code, 403)
        self.assertTrue(any(
            check["object_type"] == "schema"
            for check in json.loads(response.body)["missing"]
        ))

    async def test_select_only_role_can_compare_but_cannot_upsert_or_reset(self) -> None :
        
        self.grant( "USAGE", "SCHEMA wa_agents")
        self.grant( "SELECT", "ALL TABLES IN SCHEMA wa_agents")
        response = await run_admin_preflight(
            self.database_url, scripts = FLOW_SCRIPTS["compare"],
        )
        self.assertEqual( response.status_code, 200)
        response = await run_admin_preflight(
            self.database_url, scripts = FLOW_SCRIPTS["create-draft"],
        )
        self.assertEqual( response.status_code, 403)
        missing = json.loads(response.body)["missing"]
        self.assertEqual(
            { check["privilege"] for check in missing }, { "INSERT", "UPDATE" },
        )
        self.grant( "UPDATE", "ALL TABLES IN SCHEMA wa_agents")
        response = await run_admin_preflight(
            self.database_url, scripts = (
                "admin_maintenance_preflight.sql", "close_cases_and_flow_sessions.sql",
            ),
        )
        self.assertEqual( response.status_code, 200)
        response = await run_admin_preflight(
            self.database_url, scripts = (
                "admin_maintenance_preflight.sql", "reset_contact.sql",
            ),
        )
        self.assertEqual( response.status_code, 403)
        self.assertEqual(
            { row["privilege"] for row in json.loads(response.body)["missing"] },
            { "DELETE" },
        )

    async def test_connection_options_preserve_effective_role(self) -> None :
        
        response = await run_admin_preflight(make_conninfo(
            DATABASE_URL, options = f"-c role={self.role}",
        ))
        self.assertEqual( json.loads(response.body)["role"], self.role)

    def test_key_operations_honor_the_restricted_preflight_role(self) -> None :
        
        environment = {
            "SUPABASE_DB_CONNECTION_URL_IPv4" : make_conninfo(
                DATABASE_URL, options = f"-c role={self.role}",
            ),
            "ADMIN_TOKEN"        : "admin",
            "ENCRYPTION_KEY"     : "current",
            "NEW_ENCRYPTION_KEY" : "replacement",
        }
        with patch.dict( os.environ, environment), TestClient(
            create_key_maintenance_app(),
            headers = { "Authorization" : "Bearer admin" },
        ) as client :
            self.assertEqual( client.get("/admin/db/health").json()["role"], self.role)
            for method, path in (
                ( "GET",  "/admin/check-key" ),
                ( "POST", "/admin/init-key-check" ),
                ( "POST", "/admin/rotate-key" ),
            ) :
                with self.subTest(path = path) :
                    response = client.request( method, path)
                    self.assertEqual(
                        response.status_code, status.HTTP_503_SERVICE_UNAVAILABLE,
                    )

    async def test_missing_object_is_reported_without_aborting_other_checks(self) -> None :
        
        with patch("wa_agents.admin_preflight.sql_privileges") as analyze :
            analyze.return_value = {
                SQLPrivilege(
                    object_type    = "table",
                    schema_name    = "wa_agents",
                    object_name    = "missing_table",
                    privilege      = "SELECT",
                ),
            }
            response = await run_admin_preflight(
                self.database_url, scripts = ( "get_active_flow.sql", ),
            )
        self.assertEqual( response.status_code, 403)
        self.assertFalse(json.loads(response.body)["missing"][0]["object_exists"])

    async def test_function_execute_permission_is_required(self) -> None :
        
        self.grant( "USAGE", "SCHEMA wa_agents")
        self.grant( "SELECT, INSERT, UPDATE", "ALL TABLES IN SCHEMA wa_agents")
        self.db.execute(
            "REVOKE EXECUTE ON FUNCTION wa_agents.encrypt_text(text, text) FROM PUBLIC"
        )
        self.addCleanup(
            self.db.execute,
            "GRANT EXECUTE ON FUNCTION wa_agents.encrypt_text(text, text) TO PUBLIC",
        )
        response = await run_admin_preflight(
            self.database_url, scripts = FLOW_SCRIPTS["reprovision-keys"],
        )
        self.assertEqual( response.status_code, 403)
        self.assertEqual(
            { row["privilege"] for row in json.loads(response.body)["missing"] },
            { "EXECUTE" },
        )

    async def test_all_grants_pass_without_writes(self) -> None :
        
        self.grant( "USAGE", "SCHEMA wa_agents")
        self.grant( "SELECT, INSERT, UPDATE, DELETE", "ALL TABLES IN SCHEMA wa_agents")
        before = self.db.execute(
            "SELECT last_value, is_called FROM wa_agents.api_flows_id_seq"
        ).fetchone()
        for scripts in FLOW_SCRIPTS.values() :
            response = await run_admin_preflight( self.database_url, scripts = scripts)
            self.assertEqual( response.status_code, 200)
        for script in MAINTENANCE_SCRIPTS.values() :
            response = await run_admin_preflight(
                self.database_url, scripts = ( "admin_maintenance_preflight.sql", script ),
            )
            self.assertEqual( response.status_code, 200)
        after = self.db.execute(
            "SELECT last_value, is_called FROM wa_agents.api_flows_id_seq"
        ).fetchone()
        self.assertEqual( before, after)


if __name__ == "__main__" :
    parser = argparse.ArgumentParser()
    parser.add_argument("--database-url")
    args, remaining = parser.parse_known_args()
    DATABASE_URL = args.database_url
    unittest.main(argv = [ __file__, *(remaining) ])
