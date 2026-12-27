"""
Maintenance API regressions. Use --database-url only with a disposable database.
"""

import argparse
import os
import psycopg
import unittest

from fastapi import (
    HTTPException,
    status,
)
from fastapi.testclient import TestClient
from pathlib import Path
from psycopg import sql
from types import SimpleNamespace
from unittest.mock import (
    AsyncMock,
    patch,
)
from uuid import uuid4

from sofia_utils.psycopg import (
    close_async_database_connection_pool,
    load_sql_script,
)
from wa_agents.admin_requests import (
    AdminRequestResult,
    CloseCasesRequest,
    ContactMaintenanceRequest,
    PhoneResetRequest,
    run_admin_request,
)
from wa_agents.api_server import WhatsAppAPIServer
from wa_agents.api_worker import (
    WhatsAppAPIWorker,
    create_key_maintenance_app,
)
from wa_agents.supabase import async_pooled_connection


DATABASE_URL = None
SQL_DIRECTORY = Path(__file__).resolve().parents[1] / "wa_agents/sql"
ROUTES = {
    "reset-contact" : {
        "business_display_phone_number" : "123", "contact_identifier" : "456",
    },
    "reset-phone-number" : { "business_display_phone_number" : "123" },
    "close-cases-and-flow-sessions" : {
        "business_display_phone_number" : "all", "contact_identifier" : "456",
        "close_flow_sessions" : False,
    },
}


class Handler :
    HANDLER_KEY = "maintenance-test"


class KeyRouteTests (unittest.TestCase) :
    
    def setUp(self) -> None :
        
        environment = patch.dict( os.environ, {
            "SUPABASE_DB_CONNECTION_URL_IPv4" : "postgresql://maintenance",
            "ADMIN_TOKEN"                     : "test-admin",
            "ENCRYPTION_KEY"                  : "secret-current",
            "NEW_ENCRYPTION_KEY"              : "secret-next",
        })
        environment.start()
        self.addCleanup(environment.stop)
        self.headers = { "Authorization" : "Bearer test-admin" }
        self.client = TestClient(create_key_maintenance_app())
    
    def test_maintenance_surface_and_authentication(self) -> None :
        
        routes = (
            ( "GET",  "/admin/health" ),
            ( "GET",  "/admin/db/health" ),
            ( "GET",  "/admin/check-key" ),
            ( "POST", "/admin/init-key-check" ),
            ( "POST", "/admin/rotate-key" ),
        )
        with self.client as client :
            self.assertEqual(
                { route.path for route in client.app.routes },
                { path for _, path in routes } | { "/healthz" },
            )
            for method, path in routes :
                self.assertEqual( client.request( method, path).status_code, 401)
                with patch.dict( os.environ, { "ADMIN_TOKEN" : " " }) :
                    self.assertEqual( client.request( method, path).status_code, 503)
            self.assertEqual( client.post("/flows/123").status_code, 404)
    
    def test_key_routes_reject_client_inputs_without_echoing_them(self) -> None :
        
        with patch("wa_agents.admin_requests._run_key_request") as runner :
            for method, path in (
                ( "GET",  "/admin/check-key" ),
                ( "POST", "/admin/init-key-check" ),
                ( "POST", "/admin/rotate-key" ),
            ) :
                for inputs in (
                    { "json" : { "key" : "client-secret" } },
                    { "params" : { "key" : "client-secret" } },
                    { "content" : b"client-secret" },
                ) :
                    response = self.client.request(
                        method  = method,
                        url     = path,
                        headers = self.headers,
                        **inputs,
                    )
                    self.assertEqual( response.status_code, status.HTTP_400_BAD_REQUEST)
                    self.assertNotIn( "client-secret", response.text)
            runner.assert_not_called()
    
    def test_normal_apps_cannot_rotate_even_with_replacement_configured(self) -> None :
        
        queue = SimpleNamespace(
            storage = SimpleNamespace(database_url = "postgresql://worker"),
        )
        for App in ( WhatsAppAPIWorker, WhatsAppAPIServer ) :
            options = {}
            if App is WhatsAppAPIServer :
                options["apps"] = ( { "app" : "test", "id" : "123", "secret" : "s" }, )
            client = TestClient(App(
                enable_admin = True,
                handler_cls  = Handler,
                queue        = queue,
                **options,
            ))
            self.assertEqual( client.get("/admin/check-key").status_code, 401)
            self.assertEqual( client.post("/admin/init-key-check").status_code, 401)
            response = client.post( "/admin/rotate-key", headers = self.headers)
            self.assertEqual( response.status_code, 404)
            with patch("wa_agents.maintenance.initialize_key_check") as initialize :
                initialize.return_value = False
                response = client.post( "/admin/init-key-check", headers = self.headers)
                self.assertEqual( response.json(), { "success" : True, "created" : False })
                initialize.assert_called_once_with( "postgresql://worker", "secret-current")
    
    def test_rotation_configuration_and_redacted_errors(self) -> None :
        
        with patch("wa_agents.maintenance.rotate_key") as rotate :
            for name, value, code in (
                ( "ENCRYPTION_KEY", " ", 503 ),
                ( "NEW_ENCRYPTION_KEY", "", 503 ),
                ( "NEW_ENCRYPTION_KEY", "secret-current", 409 ),
            ) :
                with patch.dict( os.environ, { name : value }) :
                    response = self.client.post(
                        "/admin/rotate-key", headers = self.headers,
                    )
                    self.assertEqual( response.status_code, code)
            rotate.assert_not_called()
            
            for error, code in (
                ( psycopg.errors.LockNotAvailable, 409 ),
                ( psycopg.errors.QueryCanceled, 504 ),
                ( psycopg.errors.InsufficientPrivilege, 503 ),
                ( ValueError, 409 ),
            ) :
                rotate.side_effect = error("secret-current secret-next database-url")
                response = self.client.post( "/admin/rotate-key", headers = self.headers)
                self.assertEqual( response.status_code, code)
                self.assertNotIn( "secret-", response.text)
                self.assertNotIn( "database-url", response.text)


class MaintenanceRouteTests (unittest.TestCase) :

    def setUp(self) -> None :
        
        self.queue = SimpleNamespace(
            storage = SimpleNamespace(database_url = "postgresql://worker"),
        )
        worker = WhatsAppAPIWorker(
            handler_cls  = Handler,
            queue        = self.queue,
            enable_admin = True,
        )
        self.client = TestClient(worker)
        self.headers = { "Authorization" : "Bearer test-admin" }
        environment = patch.dict( os.environ, { "ADMIN_TOKEN" : "test-admin" })
        environment.start()
        self.addCleanup(environment.stop)
        runner = patch(
            "wa_agents.api_worker.run_admin_request", new_callable = AsyncMock,
        )
        self.runner = runner.start()
        self.runner.return_value = AdminRequestResult(notices = [ "committed" ])
        self.addCleanup(runner.stop)

    def test_every_route_requires_same_authentication(self) -> None :
        
        for route, body in ROUTES.items() :
            for token in ( "", "Bearer wrong", "Basic test-admin" ) :
                response = self.client.post(
                    url     = f"/admin/{route}",
                    json    = body,
                    headers = { "Authorization" : token },
                )
                self.assertEqual( response.status_code, 401)
        self.runner.assert_not_called()

    def test_disabled_admin_never_executes(self) -> None :
        
        os.environ["ADMIN_TOKEN"] = ""
        for route, body in ROUTES.items() :
            response = self.client.post(
                url = f"/admin/{route}", json = body, headers = self.headers,
            )
            self.assertEqual( response.status_code, 503)
        self.runner.assert_not_called()

    def test_routes_forward_explicit_scope_to_worker_database(self) -> None :
        
        for route, body in ROUTES.items() :
            response = self.client.post(
                url = f"/admin/{route}", json = body, headers = self.headers,
            )
            self.assertEqual( response.status_code, 200)
            self.assertEqual(
                response.json(), { "success" : True, "notices" : [ "committed" ] },
            )
            arguments = self.runner.call_args.kwargs
            self.assertEqual( arguments["operation"], route.replace( "-", "_"))
            self.assertEqual( arguments["database_url"], "postgresql://worker")
            self.assertEqual( arguments["command"].model_dump(), body)

    def test_invalid_or_implicit_scope_never_executes(self) -> None :
        
        for route, body in ROUTES.items() :
            for invalid in ( {}, body | { "sql" : "DELETE" }, body | {
                "business_display_phone_number" : "",
            } ) :
                response = self.client.post(
                    url = f"/admin/{route}", json = invalid, headers = self.headers,
                )
                self.assertEqual( response.status_code, 422)
        response = self.client.post(
            url     = "/admin/reset-phone-number",
            json    = { "business_display_phone_number" : "all" },
            headers = self.headers,
        )
        self.assertEqual( response.status_code, 422)
        self.runner.assert_not_called()

    def test_combined_server_protects_maintenance_routes(self) -> None :
        
        server = WhatsAppAPIServer(
            enable_admin = True,
            apps        = ( { "app" : "test", "id" : "123", "secret" : "secret" }, ),
            handler_cls = Handler,
            queue       = self.queue,
        )
        for route, body in ROUTES.items() :
            response = TestClient(server).post( f"/admin/{route}", json = body)
            self.assertEqual( response.status_code, 401)


class MaintenanceDatabaseTests (unittest.IsolatedAsyncioTestCase) :

    async def asyncSetUp(self) -> None :
        
        if not DATABASE_URL :
            self.skipTest("Pass --database-url for a disposable database")
        self.db = psycopg.connect( DATABASE_URL, autocommit = True)
        self.addCleanup(self.db.close)
        self.addAsyncCleanup(close_async_database_connection_pool)
        self.number = str(uuid4().int)
        self.identifier = str(uuid4().int)
        self.business = self.db.execute(
            "INSERT INTO wa_agents.api_businesses (waba_id) VALUES (%s) RETURNING id",
            ( self.number, ),
        ).fetchone()[0]
        self.addCleanup(
            self.db.execute,
            "DELETE FROM wa_agents.api_businesses WHERE id = %s", ( self.business, ),
        )
        self.config = self.db.execute(
            "INSERT INTO wa_agents.case_handler_configurations "
            "(handler_key, case_stale_hours, response_delay_seconds, "
            "max_response_delay_seconds, burst_decay_minutes) "
            "VALUES (%s, 48, 1, 2, 60) RETURNING id", ( self.number, ),
        ).fetchone()[0]
        self.addCleanup(
            self.db.execute,
            "DELETE FROM wa_agents.case_handler_configurations WHERE id = %s",
            ( self.config, ),
        )
        self.key = self.db.execute(
            "INSERT INTO wa_agents.api_flow_encryption_keys "
            "(business, public_key, public_key_fingerprint, private_key_encrypted) "
            "VALUES (%s, 'fixture', %s, %s) RETURNING id",
            ( self.business, self.number, b"fixture" ),
        ).fetchone()[0]
        self.flow = self.db.execute(
            "INSERT INTO wa_agents.api_flows "
            "(flow_waba, flow_key, flow_id, flow_name, handler_key) "
            "VALUES (%s, 'test', %s, 'test', %s) RETURNING id",
            ( self.key, self.number, self.number ),
        ).fetchone()[0]
        self.phone = self.add_phone( self.number, "active")
        self.contact = self.add_contact( self.phone, self.identifier)
        self.command = ContactMaintenanceRequest(
            business_display_phone_number = self.number,
            contact_identifier            = self.identifier,
        )

    def add_phone( self, number, registration_status) :
        
        return self.db.execute(
            "INSERT INTO wa_agents.api_phone_numbers "
            "(business, phone_number_id, display_phone_number, registration_status) "
            "VALUES (%s, %s, %s, %s) RETURNING id",
            ( self.business, str(uuid4().int), number, registration_status ),
        ).fetchone()[0]

    def add_contact( self, phone, identifier) :
        
        contact = self.db.execute(
            "INSERT INTO wa_agents.api_contacts (phone_number, wa_id, user_id) "
            "VALUES (%s, %s, %s) RETURNING id",
            ( phone, identifier, f"US.{identifier}" ),
        ).fetchone()[0]
        self.db.execute(
            "INSERT INTO wa_agents.api_contact_profiles (contact, profile_name) "
            "VALUES (%s, 'Fixture')", ( contact, ),
        )
        self.db.execute(
            "INSERT INTO wa_agents.case_handler_routes_by_contact "
            "(contact, handler_config) "
            "VALUES (%s, %s)", ( contact, self.config ),
        )
        self.db.execute(
            "INSERT INTO wa_agents.case_handler_case_manifests (contact, case_index) "
            "VALUES (%s, 1)", ( contact, ),
        )
        payload = self.db.execute(
            "INSERT INTO wa_agents.api_inbound_payloads (contact, data_raw, data_hash) "
            "VALUES (%s, '{}', %s) RETURNING id", ( contact, uuid4().hex ),
        ).fetchone()[0]
        msg_id = f"wamid.{uuid4().hex}"
        self.db.execute(
            "INSERT INTO wa_agents.api_inbound_messages "
            "(contact, payload, msg_id, msg_ts, msg_type, msg_data) "
            "VALUES (%s, %s, %s, now(), 'text', '{}')", ( contact, payload, msg_id ),
        )
        queue = self.db.execute(
            "INSERT INTO wa_agents.api_to_case_handler_queue (msg_id) "
            "VALUES (%s) RETURNING id", ( msg_id, ),
        ).fetchone()[0]
        self.db.execute(
            "INSERT INTO wa_agents.case_handler_contact_burst_scores "
            "(contact, score, last_queue_row, last_received_at) VALUES (%s, 5, %s, now())",
            ( contact, queue ),
        )
        self.db.execute(
            "INSERT INTO wa_agents.api_flow_sessions "
            "(flow, phone_number, contact, flow_token_encrypted, flow_token_hash, "
            "expires_at, session_status) "
            "VALUES (%s, %s, %s, %s, %s, now() + interval '1 hour', 'active')",
            ( self.flow, phone, contact, b"fixture", uuid4().hex ),
        )
        return contact

    def count( self, table, contact) :
        
        return self.db.execute(
            sql.SQL("SELECT count(*) FROM wa_agents.{} WHERE contact = %s").format(
                sql.Identifier(table),
            ),
            ( contact, ),
        ).fetchone()[0]

    async def test_reset_contact_preserves_routes_keys_and_other_contacts(self) -> None :
        
        other = self.add_contact( self.phone, str(uuid4().int))
        result = await run_admin_request(
            "reset_contact", self.command, DATABASE_URL,
        )
        self.assertTrue(result.success)
        for table in (
            "case_handler_case_manifests", "api_contact_profiles", "api_flow_sessions",
            "api_inbound_messages", "case_handler_contact_burst_scores",
        ) :
            self.assertEqual( self.count( table, self.contact), 0)
            self.assertEqual( self.count( table, other), 1)
        self.assertEqual( self.count( "case_handler_routes_by_contact", self.contact), 1)
        self.assertIsNotNone(self.db.execute(
            "SELECT id FROM wa_agents.api_contacts WHERE id = %s", ( self.contact, ),
        ).fetchone())
        self.assertIsNotNone(self.db.execute(
            "SELECT id FROM wa_agents.api_flows WHERE id = %s", ( self.flow, ),
        ).fetchone())

    async def test_phone_reset_ignores_retired_registration(self) -> None :
        
        retired = self.add_phone( self.number, "retired")
        previous = self.add_contact( retired, self.identifier)
        second = self.add_contact( self.phone, str(uuid4().int))
        command = PhoneResetRequest(business_display_phone_number = self.number)
        await run_admin_request( "reset_phone_number", command, DATABASE_URL)
        self.assertEqual( self.count( "api_contact_profiles", self.contact), 0)
        self.assertEqual( self.count( "api_contact_profiles", second), 0)
        self.assertEqual( self.count( "api_contact_profiles", previous), 1)

    async def test_close_preserves_history_and_honors_flow_flag(self) -> None :
        
        command = CloseCasesRequest(
            **(self.command.model_dump()), close_flow_sessions = False,
        )
        result = await run_admin_request(
            "close_cases_and_flow_sessions", command, DATABASE_URL,
        )
        self.assertIn( "Closed 1 case(s)", result.notices[0])
        self.assertEqual( self.count( "api_inbound_messages", self.contact), 1)
        self.assertEqual(self.db.execute(
            "SELECT is_open FROM wa_agents.case_handler_case_manifests "
            "WHERE contact = %s",
            ( self.contact, ),
        ).fetchone(), ( False, ))
        self.assertEqual(self.db.execute(
            "SELECT score FROM wa_agents.case_handler_contact_burst_scores "
            "WHERE contact = %s",
            ( self.contact, ),
        ).fetchone(), ( 0.0, ))
        self.assertEqual(self.db.execute(
            "SELECT session_status FROM wa_agents.api_flow_sessions WHERE contact = %s",
            ( self.contact, ),
        ).fetchone(), ( "active", ))
        command.close_flow_sessions = True
        await run_admin_request(
            "close_cases_and_flow_sessions", command, DATABASE_URL,
        )
        self.assertEqual(self.db.execute(
            "SELECT session_status FROM wa_agents.api_flow_sessions WHERE contact = %s",
            ( self.contact, ),
        ).fetchone(), ( "superseded", ))

    async def test_all_scope_and_user_id_matching(self) -> None :
        
        other_phone = self.add_phone( str(uuid4().int), "active")
        other_contact = self.add_contact( other_phone, self.identifier)
        self.command.business_display_phone_number = "all"
        self.command.contact_identifier = f"US.{self.identifier}"
        await run_admin_request( "reset_contact", self.command, DATABASE_URL)
        self.assertEqual( self.count( "api_contact_profiles", self.contact), 0)
        self.assertEqual( self.count( "api_contact_profiles", other_contact), 0)

    async def test_missing_and_ambiguous_scope_roll_back(self) -> None :
        
        self.command.contact_identifier = "missing"
        with self.assertRaises(HTTPException) as error :
            await run_admin_request( "reset_contact", self.command, DATABASE_URL)
        self.assertEqual( error.exception.status_code, 409)
        retired = self.add_phone( self.number, "retired")
        self.add_contact( retired, self.identifier)
        self.command.contact_identifier = self.identifier
        with self.assertRaises(HTTPException) as error :
            await run_admin_request( "reset_contact", self.command, DATABASE_URL)
        self.assertEqual( error.exception.status_code, 409)
        self.assertEqual( self.count( "api_contact_profiles", self.contact), 1)

    async def test_active_worker_blocks_every_operation(self) -> None :
        
        self.db.execute(
            "INSERT INTO wa_agents.case_handler_contact_leases (contact, owner_token) "
            "VALUES (%s, %s)", ( self.contact, uuid4() ),
        )
        for operation, command in (
            ( "reset_contact", self.command ),
            ( "reset_phone_number", PhoneResetRequest(
                business_display_phone_number = self.number,
            ) ),
            ( "close_cases_and_flow_sessions", CloseCasesRequest(
                **(self.command.model_dump()),
            ) ),
        ) :
            with self.assertRaises(HTTPException) as error :
                await run_admin_request( operation, command, DATABASE_URL)
            self.assertEqual( error.exception.status_code, 409)
            self.assertIn( "active worker lease", error.exception.detail)
        self.assertEqual( self.count( "api_contact_profiles", self.contact), 1)

    async def test_registration_lock_prevents_queue_claims(self) -> None :
        
        claim_sql = load_sql_script(SQL_DIRECTORY / "claim_next_case_handler_message.sql")
        claim_params = {
            "owner_token" : uuid4(), "handler_keys" : [ self.number ],
            "fallback_handler_key" : None, "max_retries" : 2,
        }
        async with async_pooled_connection(DATABASE_URL) as connection :
            await connection.execute(
                "SELECT set_config('wa_agents.admin_business_phone', %s, true), "
                "set_config('wa_agents.admin_contact', %s, true), "
                "set_config('wa_agents.admin_active_only', 'false', true)",
                ( self.number, self.identifier ),
            )
            await connection.execute(load_sql_script(
                SQL_DIRECTORY / "admin_maintenance_preflight.sql",
            ))
            claimed = self.db.execute( claim_sql, claim_params).fetchone()
            self.assertIsNone(claimed)
        self.assertIsNotNone(self.db.execute( claim_sql, claim_params).fetchone())

    async def test_sql_metacharacters_remain_literal_data(self) -> None :
        
        identifier = "x'$$;--"
        target = self.add_contact( self.phone, identifier)
        self.command.contact_identifier = identifier
        await run_admin_request( "reset_contact", self.command, DATABASE_URL)
        self.assertEqual( self.count( "api_contact_profiles", target), 0)
        self.assertEqual( self.count( "api_contact_profiles", self.contact), 1)

    async def test_late_failure_rolls_back_earlier_deletions(self) -> None :
        
        self.db.execute("""
            CREATE FUNCTION wa_agents.admin_test_reject_delete() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test failure'; END; $$;
            CREATE TRIGGER admin_test_reject_delete BEFORE DELETE
            ON wa_agents.api_contact_profiles FOR EACH ROW
            EXECUTE FUNCTION wa_agents.admin_test_reject_delete();
        """)
        try :
            with self.assertRaises(HTTPException) :
                await run_admin_request( "reset_contact", self.command, DATABASE_URL)
            self.assertEqual( self.count( "case_handler_case_manifests", self.contact), 1)
            self.assertEqual( self.count( "api_inbound_messages", self.contact), 1)
            self.assertEqual( self.count( "api_flow_sessions", self.contact), 1)
        finally :
            self.db.execute(
                "DROP FUNCTION wa_agents.admin_test_reject_delete() CASCADE",
            )


if __name__ == "__main__" :
    
    parser = argparse.ArgumentParser()
    parser.add_argument("--database-url")
    options, remaining = parser.parse_known_args()
    DATABASE_URL = options.database_url
    unittest.main(argv = [ __file__, *(remaining) ])
