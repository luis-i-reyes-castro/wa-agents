"""
Flow session duration integration tests for a disposable PostgreSQL database.
Run with --database-url; each test rebuilds the wa_agents schema.
"""

import argparse
import os
import unittest

from datetime import timedelta
from pathlib import Path
from psycopg import connect
from psycopg.errors import CheckViolation
from unittest.mock import patch
from uuid import uuid4

from sofia_utils.psycopg import (
    close_async_database_connection_pool,
    close_sync_database_connection_pool,
)
from wa_agents.flows import flow_token_hash
from wa_agents.supabase import (
    AsyncSupabaseStorage,
    SyncSupabaseStorage,
)


DATABASE_URL = None
SQL_DIR = Path(__file__).resolve().parents[1] / "wa_agents" / "sql"
MIGRATION = SQL_DIR / ".migrations" / "2026-12-28_01_flow_expiration.sql"


class FlowSessionTests (unittest.IsolatedAsyncioTestCase) :

    def setUp(self) -> None :
        
        if not DATABASE_URL :
            self.skipTest("Pass --database-url for a disposable database")
        self.db = connect( DATABASE_URL, autocommit = True)
        self.addCleanup(self.db.close)
        self.addCleanup(close_sync_database_connection_pool)
        self.addAsyncCleanup(close_async_database_connection_pool)
        self.enterContext(patch.dict( os.environ, { "ENCRYPTION_KEY" : "test-key" }))
        self.db.execute("DROP SCHEMA IF EXISTS wa_agents CASCADE")
        self.db.execute(( SQL_DIR / "abc_DDL.sql" ).read_text())
        self.storage = SyncSupabaseStorage(DATABASE_URL)
        self.async_storage = AsyncSupabaseStorage(DATABASE_URL)
        phone = self.storage.upsert_business(
            waba_id              = "100",
            phone_number_id      = "200",
            display_phone_number = "300",
        )
        self.storage.activate_phone_number("200")
        contact = self.storage.upsert_contact(
            business = phone["id"],
            wa_id    = "400",
            user_id  = None,
        )
        self.storage.upsert_flow_waba(
            waba_id                = "100",
            public_key             = "test-public-key",
            public_key_fingerprint = "a" * 64,
            private_key            = "test-private-key",
        )
        flow = self.storage.upsert_flow(
            waba_id     = "100",
            flow_key    = "test-flow",
            flow_id     = "500",
            flow_name   = "test-flow",
            handler_key = "test-handler",
        )
        self.params = {
            "flow"          : flow["id"],
            "business"      : phone["id"],
            "contact"       : contact["id"],
            "session_state" : { "step" : "start" },
        }
        self.db.execute(
            "INSERT INTO wa_agents.case_handler_configurations "
            "(handler_key, case_stale_hours, response_delay_seconds, "
            "max_response_delay_seconds, burst_decay_minutes, flow_expiration) "
            "VALUES ('unrelated-handler', 48, 1, 2, 60, INTERVAL '2 hours')"
        )

    async def test_sync_and_async_session_durations(self) -> None :
        
        previous = None
        scenarios = [
            ( False, None, timedelta(hours = 24) ),
            ( True, None, timedelta(hours = 24) ),
            ( True, "30 minutes", timedelta(minutes = 30) ),
            ( True, "48 hours", timedelta(hours = 48) ),
            ( True, None, timedelta(hours = 24) ),
        ]
        for configured, duration, expected in scenarios :
            if configured :
                self.db.execute(
                    "INSERT INTO wa_agents.case_handler_configurations "
                    "(handler_key, case_stale_hours, response_delay_seconds, "
                    "max_response_delay_seconds, burst_decay_minutes, flow_expiration) "
                    "VALUES ('test-handler', 48, 1, 2, 60, %s::INTERVAL) "
                    "ON CONFLICT (handler_key) DO UPDATE "
                    "SET flow_expiration = EXCLUDED.flow_expiration",
                    ( duration, ),
                )
            
            for storage in ( self.storage, self.async_storage ) :
                with self.subTest(
                    configured = configured,
                    duration   = duration,
                    adapter    = type(storage).__name__,
                ) :
                    token = uuid4().hex
                    session = storage.create_flow_session(
                        flow_token      = token,
                        flow_token_hash = flow_token_hash(token),
                        **(self.params),
                    )
                    if storage is self.async_storage :
                        session = await session
                    self.assertEqual(
                        session["expires_at"] - session["created_at"], expected,
                    )
                    self.assertEqual( session["session_state"], { "step" : "start" })
                    self.assertEqual( session["session_status"], "created")
                    if previous :
                        stored = self.storage.get_flow_session(previous["flow_token_hash"])
                        self.assertEqual( stored["expires_at"], previous["expires_at"])
                        self.assertEqual( stored["session_status"], "superseded")
                    previous = session

    def test_nonpositive_durations_are_rejected(self) -> None :
        
        for duration in ( "0 seconds", "-1 second" ) :
            with self.subTest(duration = duration), self.assertRaises(CheckViolation) :
                self.db.execute(
                    "UPDATE wa_agents.case_handler_configurations "
                    "SET flow_expiration = %s::INTERVAL "
                    "WHERE handler_key = 'unrelated-handler'",
                    ( duration, ),
                )

    def test_migration_preserves_rows_and_skips_rerun(self) -> None :
        
        token = uuid4().hex
        session = self.storage.create_flow_session(
            flow_token      = token,
            flow_token_hash = flow_token_hash(token),
            **(self.params),
        )
        self.db.execute(
            "ALTER TABLE wa_agents.case_handler_configurations DROP COLUMN flow_expiration"
        )
        self.db.execute(MIGRATION.read_text())
        self.assertEqual(
            self.db.execute(
                "SELECT handler_key, flow_expiration "
                "FROM wa_agents.case_handler_configurations"
            ).fetchall(),
            [ ( "unrelated-handler", None ) ],
        )
        record = self.db.execute(
            "SELECT id, created_at, filename, sql FROM wa_agents.migrations "
            "WHERE filename = %s", ( MIGRATION.name, ),
        ).fetchall()
        self.assertEqual( len(record), 1)
        self.assertIsNone(record[0][3])
        self.db.execute(MIGRATION.read_text())
        self.assertEqual(
            self.db.execute(
                "SELECT id, created_at, filename, sql FROM wa_agents.migrations "
                "WHERE filename = %s", ( MIGRATION.name, ),
            ).fetchall(),
            record,
        )
        stored = self.storage.get_flow_session(flow_token_hash(token))
        self.assertEqual( stored["expires_at"], session["expires_at"])
        self.assertEqual( stored["session_status"], "created")
        with self.assertRaises(CheckViolation) :
            self.db.execute(
                "UPDATE wa_agents.case_handler_configurations "
                "SET flow_expiration = INTERVAL '0 seconds'"
            )
        self.db.execute(( SQL_DIR / "abc_DDL.sql" ).read_text())


if __name__ == "__main__" :
    parser = argparse.ArgumentParser(description = __doc__)
    parser.add_argument("--database-url")
    options, remaining = parser.parse_known_args()
    DATABASE_URL = options.database_url
    unittest.main(argv = [ __file__, *(remaining) ])
