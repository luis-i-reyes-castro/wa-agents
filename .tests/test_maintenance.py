"""
Maintenance integration tests for a disposable PostgreSQL database built from abc_DDL.sql.
The tests clear package tables; never supply a deployment database URL.
"""

import argparse
import os
import unittest

from concurrent.futures import ThreadPoolExecutor
from contextlib import (
    redirect_stderr,
    redirect_stdout,
)
from fastapi import status
from fastapi.testclient import TestClient
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from psycopg import (
    Error as DatabaseError,
    connect,
    sql,
)
from psycopg.conninfo import make_conninfo

from wa_agents.api_worker import create_key_maintenance_app
from wa_agents.maintenance import (
    ENCRYPTED_COLUMNS,
    KEY_CHECK_COLUMN,
    KEY_MARKER,
    MAINTENANCE_LOCK,
    check_key,
    initialize_key_check,
    main,
    migrate,
    rotate_key,
)


DATABASE_URL = None
BOOTSTRAP = (
    Path(__file__).resolve().parents[1] / "wa_agents" / "sql" / ".migrations"
    / "2026-12-22_01_maintenance_tables.sql"
)


class MaintenanceTests (unittest.TestCase) :

    def setUp(self) -> None :
        
        if not DATABASE_URL :
            self.skipTest("Pass --database-url for a disposable database")
        self.db = connect( DATABASE_URL, autocommit = True)
        self.addCleanup(self.db.close)
        self.db.execute(BOOTSTRAP.read_text())
        self.db.execute(
            "TRUNCATE wa_agents.api_businesses, wa_agents.migrations, "
            "wa_agents.encryption_key_check CASCADE"
        )
        self.db.execute("DROP TABLE IF EXISTS wa_agents.maintenance_test")
        self.directory = TemporaryDirectory(dir = Path(__file__).parent)
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "test.sql"

    def write_migration( self, statement : str, filename : str = "test.sql") -> str :
        """
        Build a standalone migration using the same contract as packaged SQL files.
        """
        
        source = f"""DO $tracked$
DECLARE
  v_filename CONSTANT TEXT := '{filename}';
BEGIN
  PERFORM pg_advisory_xact_lock({MAINTENANCE_LOCK});
  IF EXISTS (SELECT 1 FROM wa_agents.migrations WHERE filename = v_filename) THEN
    RETURN;
  END IF;
  {statement}
  INSERT INTO wa_agents.migrations (filename) VALUES (v_filename);
END $tracked$;
"""
        self.path.write_text(source)
        return source

    def seed_ciphertext(self) -> None :
        
        business = self.db.execute(
            "INSERT INTO wa_agents.api_businesses (waba_id) VALUES ('123') RETURNING id"
        ).fetchone()[0]
        self.db.execute(
            "INSERT INTO wa_agents.api_embedded_signup_data (business, business_token) "
            "VALUES (%s, wa_agents.encrypt_text('business-token', 'old-key'))",
            ( business, ),
        )
        waba = self.db.execute(
            "INSERT INTO wa_agents.api_flow_encryption_keys "
            "(business, public_key, public_key_fingerprint, private_key_encrypted) "
            "VALUES (%s, 'public', 'fingerprint', "
            "wa_agents.encrypt_text('private-key', 'old-key')) RETURNING id",
            ( business, ),
        ).fetchone()[0]
        phone = self.db.execute(
            "INSERT INTO wa_agents.api_phone_numbers "
            "(business, phone_number_id, display_phone_number) "
            "VALUES (%s, '456', '456') RETURNING id",
            ( business, ),
        ).fetchone()[0]
        contact = self.db.execute(
            "INSERT INTO wa_agents.api_contacts (phone_number, wa_id) "
            "VALUES (%s, '789') RETURNING id", ( phone, ),
        ).fetchone()[0]
        flow = self.db.execute(
            "INSERT INTO wa_agents.api_flows "
            "(flow_waba, flow_key, flow_id, flow_name, handler_key) "
            "VALUES (%s, 'test', '111', 'test', 'test') RETURNING id", ( waba, ),
        ).fetchone()[0]
        self.db.execute(
            "INSERT INTO wa_agents.api_flow_sessions "
            "(flow, phone_number, contact, expires_at, "
            "flow_token_hash, flow_token_encrypted) "
            "VALUES (%s, %s, %s, now() + interval '1 hour', 'hash', "
            "wa_agents.encrypt_text('launch-token', 'old-key'))",
            ( flow, phone, contact ),
        )

    def test_missing_valid_wrong_and_mismatched_marker(self) -> None :
        
        self.assertIsNone(check_key( DATABASE_URL, "old-key"))
        self.assertTrue(initialize_key_check( DATABASE_URL, "old-key"))
        self.assertTrue(check_key( DATABASE_URL, "old-key"))
        self.assertFalse(check_key( DATABASE_URL, "wrong-key"))
        self.assertFalse(initialize_key_check( DATABASE_URL, "old-key"))
        with self.assertRaises(DatabaseError) :
            initialize_key_check( DATABASE_URL, "wrong-key")
        self.db.execute(
            "UPDATE wa_agents.encryption_key_check "
            "SET marker_encrypted = wa_agents.encrypt_text('different', 'old-key')"
        )
        self.assertFalse(check_key( DATABASE_URL, "old-key"))
        with self.assertRaises(ValueError) :
            rotate_key( DATABASE_URL, "old-key", "new-key")
        self.db.execute(
            "UPDATE wa_agents.encryption_key_check SET marker_encrypted = 'broken'::BYTEA"
        )
        self.assertFalse(check_key( DATABASE_URL, "old-key"))

    def test_singleton_constraint(self) -> None :
        
        with self.assertRaises(DatabaseError) :
            self.db.execute(
                "INSERT INTO wa_agents.encryption_key_check VALUES (2, 'invalid'::BYTEA)"
            )

    def test_initialization_checks_existing_data(self) -> None :
        
        self.seed_ciphertext()
        with self.assertRaises(DatabaseError) :
            initialize_key_check( DATABASE_URL, "wrong-key")
        self.assertIsNone(check_key( DATABASE_URL, "wrong-key"))
        self.assertTrue(initialize_key_check( DATABASE_URL, "old-key"))

    def test_initialization_checks_every_column(self) -> None :
        
        self.seed_ciphertext()
        self.db.execute(
            "UPDATE wa_agents.api_flow_sessions SET flow_token_encrypted = "
            "wa_agents.encrypt_text('launch-token', 'different-key')"
        )
        with self.assertRaises(DatabaseError) :
            initialize_key_check( DATABASE_URL, "old-key")
        self.assertIsNone(check_key( DATABASE_URL, "old-key"))

    def test_admin_key_lifecycle_and_rollback(self) -> None :
        
        self.seed_ciphertext()
        environment = {
            "SUPABASE_DB_CONNECTION_URL_IPv4" : DATABASE_URL,
            "ADMIN_TOKEN"                     : "admin",
            "ENCRYPTION_KEY"                  : "old-key",
            "NEW_ENCRYPTION_KEY"              : "new-key",
        }
        with patch.dict( os.environ, environment), TestClient(
            create_key_maintenance_app(),
            headers = { "Authorization" : "Bearer admin" },
        ) as client :
            self.assertEqual( client.get("/healthz").json(), { "healthy" : True })
            self.assertTrue(client.get("/admin/db/health").json()["connected"])
            self.assertEqual( client.get("/admin/check-key").json(), {
                "initialized" : False, "valid" : None, "new_key_valid" : None,
            })
            self.assertEqual( client.post("/admin/rotate-key").status_code, 409)
            with patch.dict( os.environ, { "ENCRYPTION_KEY" : "wrong" }) :
                self.assertEqual( client.post("/admin/init-key-check").status_code, 409)
            for created in ( True, False ) :
                self.assertEqual( client.post("/admin/init-key-check").json(), {
                    "success" : True, "created" : created,
                })
            
            self.db.execute(
                "UPDATE wa_agents.api_flow_sessions SET flow_token_encrypted = 'broken'"
            )
            self.assertEqual( client.post("/admin/rotate-key").status_code, 409)
            self.assertEqual( client.get("/admin/check-key").json(), {
                "initialized" : True, "valid" : True, "new_key_valid" : False,
            })
            self.db.execute(
                "UPDATE wa_agents.api_flow_sessions SET flow_token_encrypted = "
                "wa_agents.encrypt_text('launch-token', 'old-key')"
            )
            response = client.post("/admin/rotate-key")
            self.assertEqual( response.status_code, status.HTTP_200_OK)
            self.assertEqual( response.headers["cache-control"], "no-store")
            result = response.json()
            self.assertTrue(result["success"])
            self.assertEqual( result["counts"], {
                table : 1 for table, _ in ( *(ENCRYPTED_COLUMNS), KEY_CHECK_COLUMN )
            })
            self.assertIn( "Key rotation succeeded", result["message"])
            steps = result["next_steps"]
            self.assertIn( "new_key_valid=true", steps[0])
            self.assertIn( "NEW_ENCRYPTION_KEY into ENCRYPTION_KEY", steps[2])
            self.assertIn( "empty string", steps[3])
            self.assertIn( "valid=true", steps[-1])
            self.assertNotIn( "old-key", response.text)
            self.assertNotIn( "new-key", response.text)
            retry = client.post("/admin/rotate-key")
            self.assertEqual( retry.status_code, status.HTTP_409_CONFLICT)
            self.assertNotIn( "next_steps", retry.json())
            self.assertEqual( client.get("/admin/check-key").json(), {
                "initialized" : True, "valid" : False, "new_key_valid" : True,
            })
            self.assertTrue(check_key( DATABASE_URL, "new-key"))

    def test_rotation_preserves_values(self) -> None :
        
        self.seed_ciphertext()
        initialize_key_check( DATABASE_URL, "old-key")
        counts = rotate_key( DATABASE_URL, "old-key", "new-key")
        self.assertEqual( list(counts.values()), [ 1, 1, 1, 1 ])
        self.assertTrue(check_key( DATABASE_URL, "new-key"))
        self.assertFalse(check_key( DATABASE_URL, "old-key"))
        values = []
        for table, column in ( *(ENCRYPTED_COLUMNS), KEY_CHECK_COLUMN ) :
            values.append(self.db.execute(
                sql.SQL("SELECT wa_agents.decrypt_text({}, %s) FROM {}").format(
                    sql.Identifier(column), sql.Identifier( "wa_agents", table),
                ),
                ( "new-key", ),
            ).fetchone()[0])
        self.assertEqual(
            values, [ "business-token", "private-key", "launch-token", KEY_MARKER ],
        )

    def test_failed_rotation_rolls_back_earlier_updates(self) -> None :
        
        self.seed_ciphertext()
        initialize_key_check( DATABASE_URL, "old-key")
        self.db.execute(
            "UPDATE wa_agents.api_flow_sessions SET flow_token_encrypted = 'broken'::BYTEA"
        )
        before = self.db.execute(
            "SELECT business_token FROM wa_agents.api_embedded_signup_data"
        ).fetchone()[0]
        with self.assertRaises(DatabaseError) :
            rotate_key( DATABASE_URL, "old-key", "new-key")
        self.assertTrue(check_key( DATABASE_URL, "old-key"))
        self.assertEqual( before, self.db.execute(
            "SELECT business_token FROM wa_agents.api_embedded_signup_data"
        ).fetchone()[0])

    def test_caller_owned_rotation_is_rolled_back_with_outer_transaction(self) -> None :
        
        self.seed_ciphertext()
        initialize_key_check( DATABASE_URL, "old-key")
        with connect(DATABASE_URL) as conn :
            with self.assertRaises(RuntimeError) :
                with conn.transaction() :
                    rotate_key( conn, "old-key", "new-key")
                    self.assertTrue(check_key( conn, "new-key"))
                    raise RuntimeError("Rollback the caller's operation")
            self.assertFalse(conn.closed)
        self.assertTrue(check_key( DATABASE_URL, "old-key"))

    def test_caller_owned_check_recovers_from_wrong_key(self) -> None :
        
        initialize_key_check( DATABASE_URL, "old-key")
        with connect(DATABASE_URL) as conn :
            with conn.transaction() :
                self.assertFalse(check_key( conn, "wrong-key"))
                self.assertTrue(check_key( conn, "old-key"))

    def test_supplied_connection_requires_active_transaction(self) -> None :
        
        with connect( DATABASE_URL, autocommit = True) as conn :
            for operation, args in [
                ( check_key, ( "old-key", ) ),
                ( initialize_key_check, ( "old-key", ) ),
                ( rotate_key, ( "old-key", "new-key" ) ),
            ] :
                with self.assertRaises(ValueError) :
                    operation( conn, *(args))

    def test_rotation_requires_marker_and_distinct_keys(self) -> None :
        
        for old, new in [ ( "old", "new" ), ( "", "new" ), ( "old", "old" ) ] :
            with self.assertRaises(ValueError) :
                rotate_key( DATABASE_URL, old, new)

    def test_migration_records_exact_text_and_skips_rerun(self) -> None :
        
        source = "-- 'quoted' $migration$ UTF-8: ñ\r\n" + self.write_migration(
            "CREATE TABLE wa_agents.maintenance_test (value TEXT); "
            "INSERT INTO wa_agents.maintenance_test VALUES ('one');"
        ).replace(
            "\n", "\r\n",
        )
        self.path.write_bytes(source.encode("utf-8"))
        self.assertIn( "applied. SQL saved", migrate( DATABASE_URL, self.path))
        before = self.db.execute(
            "SELECT xmin, filename, sql FROM wa_agents.migrations"
        ).fetchone()
        self.assertEqual( before[1:], ( self.path.name, source ))
        
        self.path.write_bytes((source + " ").encode("utf-8"))
        with self.assertRaisesRegex( ValueError, "already applied, but the file differs") :
            migrate( DATABASE_URL, self.path)
        
        self.path.write_bytes(source.encode("utf-8"))
        message = migrate( DATABASE_URL, self.path)
        self.assertIn( "already applied. SQL matches exactly", message)
        self.assertEqual( self.db.execute(
            "SELECT xmin, filename, sql FROM wa_agents.migrations"
        ).fetchone(), before)

    def test_failed_migration_rolls_back_without_record(self) -> None :
        
        source = self.write_migration(
            "CREATE TABLE wa_agents.maintenance_test (id INT); PERFORM 1 / 0;"
        )
        with self.assertRaises(DatabaseError) :
            self.db.execute(source)
        with self.assertRaises(DatabaseError) :
            migrate( DATABASE_URL, self.path)
        self.assertIsNone(self.db.execute(
            "SELECT to_regclass('wa_agents.maintenance_test')"
        ).fetchone()[0])
        self.assertEqual( self.db.execute(
            "SELECT count(*) FROM wa_agents.migrations"
        ).fetchone()[0], 0)

    def test_failed_record_rolls_back_migration(self) -> None :
        
        source = self.write_migration(
            "CREATE TABLE wa_agents.maintenance_test (id INT); "
            "ALTER TABLE wa_agents.migrations "
            "ADD CONSTRAINT reject_test_migration CHECK (filename <> 'test.sql');"
        )
        with self.assertRaises(DatabaseError) :
            self.db.execute(source)
        with self.assertRaises(DatabaseError) :
            migrate( DATABASE_URL, self.path)
        self.assertIsNone(self.db.execute(
            "SELECT to_regclass('wa_agents.maintenance_test')"
        ).fetchone()[0])
        self.assertEqual( self.db.execute(
            "SELECT count(*) FROM wa_agents.migrations"
        ).fetchone()[0], 0)

    def test_transaction_control_cannot_escape(self) -> None :
        
        for statement in [ "COMMIT", "ROLLBACK", "BEGIN", "END" ] :
            with self.subTest(statement = statement) :
                self.path.write_text(
                    f"CREATE TABLE wa_agents.maintenance_test (id INT); {statement};"
                )
                with self.assertRaises(DatabaseError) :
                    migrate( DATABASE_URL, self.path)
                self.assertIsNone(self.db.execute(
                    "SELECT to_regclass('wa_agents.maintenance_test')"
                ).fetchone()[0])

    def test_bootstrap_records_itself(self) -> None :
        
        self.db.execute("DROP TABLE wa_agents.migrations, wa_agents.encryption_key_check")
        migrate( DATABASE_URL, BOOTSTRAP)
        migrate( DATABASE_URL, BOOTSTRAP)
        self.assertEqual( self.db.execute(
            "SELECT id, filename, sql FROM wa_agents.migrations"
        ).fetchall(), [ ( 1, BOOTSTRAP.name, BOOTSTRAP.read_text() ) ])

    def test_concurrent_migrations_apply_once(self) -> None :
        
        self.write_migration("CREATE TABLE wa_agents.maintenance_test (id INT);")
        with ThreadPoolExecutor(max_workers = 2) as executor :
            futures = [
                executor.submit( migrate, DATABASE_URL, self.path) for _ in range(2)
            ]
            messages = [ f.result() for f in futures ]
            self.assertEqual( sum("SQL saved" in msg for msg in messages), 1)
            self.assertEqual( sum("SQL matches exactly" in msg for msg in messages), 1)
        self.assertEqual( self.db.execute(
            "SELECT count(*) FROM wa_agents.migrations WHERE filename = 'test.sql'"
        ).fetchone()[0], 1)

    def test_pure_sql_records_filename_and_runner_attaches_contents(self) -> None :
        
        source = self.write_migration("CREATE TABLE wa_agents.maintenance_test (id INT);")
        self.db.execute(source)
        before = self.db.execute(
            "SELECT id, created_at, filename, sql FROM wa_agents.migrations"
        ).fetchone()
        self.assertEqual( before[2:], ( "test.sql", None ))
        self.db.execute(source)
        message = migrate( DATABASE_URL, self.path)
        self.assertIn( "already applied. Attached missing SQL", message)
        after = self.db.execute(
            "SELECT id, created_at, filename, sql FROM wa_agents.migrations"
        ).fetchone()
        self.assertEqual( before[:3], after[:3])
        self.assertEqual( after[3], source)

    def test_pure_sql_bootstrap_and_rerun(self) -> None :
        
        self.db.execute("DROP TABLE wa_agents.migrations, wa_agents.encryption_key_check")
        self.db.execute(BOOTSTRAP.read_text())
        self.db.execute(BOOTSTRAP.read_text())
        self.assertEqual( self.db.execute(
            "SELECT id, filename, sql FROM wa_agents.migrations"
        ).fetchall(), [ ( 1, BOOTSTRAP.name, None ) ])
        migrate( DATABASE_URL, BOOTSTRAP)
        self.assertEqual( self.db.execute(
            "SELECT sql FROM wa_agents.migrations"
        ).fetchone()[0], BOOTSTRAP.read_text())

    def test_missing_or_wrong_filename_rolls_back(self) -> None :
        
        for filename in [ None, "different.sql" ] :
            if filename :
                self.write_migration(
                    "CREATE TABLE wa_agents.maintenance_test (id INT);", filename,
                )
            else :
                self.path.write_text("CREATE TABLE wa_agents.maintenance_test (id INT);")
            with self.assertRaisesRegex( ValueError, "did not register 'test.sql'") :
                migrate( DATABASE_URL, self.path)
            self.assertIsNone(self.db.execute(
                "SELECT to_regclass('wa_agents.maintenance_test')"
            ).fetchone()[0])
            self.assertEqual( self.db.execute(
                "SELECT count(*) FROM wa_agents.migrations"
            ).fetchone()[0], 0)

    def test_failed_contents_update_rolls_back_sql_and_filename(self) -> None :
        
        self.write_migration("CREATE TABLE wa_agents.maintenance_test (id INT);")
        self.db.execute(
            "ALTER TABLE wa_agents.migrations ADD CONSTRAINT reject_contents "
            "CHECK (sql IS NULL)"
        )
        try :
            with self.assertRaises(DatabaseError) :
                migrate( DATABASE_URL, self.path)
            self.assertIsNone(self.db.execute(
                "SELECT to_regclass('wa_agents.maintenance_test')"
            ).fetchone()[0])
            self.assertEqual( self.db.execute(
                "SELECT count(*) FROM wa_agents.migrations"
            ).fetchone()[0], 0)
        finally :
            self.db.execute("ALTER TABLE wa_agents.migrations DROP CONSTRAINT reject_contents")

    def test_concurrent_sql_and_runner_apply_once(self) -> None :
        
        source = self.write_migration("CREATE TABLE wa_agents.maintenance_test (id INT);")
        with ThreadPoolExecutor(max_workers = 2) as executor :
            direct = executor.submit( self.db.execute, source)
            runner = executor.submit( migrate, DATABASE_URL, self.path)
            direct.result()
            runner.result()
        self.assertEqual( self.db.execute(
            "SELECT filename, sql FROM wa_agents.migrations"
        ).fetchall(), [ ( "test.sql", source ) ])

    def test_nested_transaction_control_cannot_escape(self) -> None :
        
        self.path.write_text(
            "CREATE TABLE wa_agents.maintenance_test (id INT); "
            "DO $$ BEGIN COMMIT; END $$;"
        )
        with self.assertRaises(DatabaseError) :
            migrate( DATABASE_URL, self.path)
        self.assertIsNone(self.db.execute(
            "SELECT to_regclass('wa_agents.maintenance_test')"
        ).fetchone()[0])

    def test_rls_cannot_hide_ciphertext_during_initialization(self) -> None :
        
        self.seed_ciphertext()
        self.db.execute("CREATE ROLE maintenance_rls_test LOGIN PASSWORD 'test-password'")
        try :
            self.db.execute("GRANT USAGE ON SCHEMA wa_agents TO maintenance_rls_test")
            self.db.execute(
                "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA wa_agents "
                "TO maintenance_rls_test"
            )
            self.db.execute(
                "ALTER TABLE wa_agents.api_flow_sessions ENABLE ROW LEVEL SECURITY"
            )
            restricted_url = make_conninfo(
                conninfo = DATABASE_URL,
                user     = "maintenance_rls_test",
                password = "test-password",
            )
            with self.assertRaises(DatabaseError) :
                initialize_key_check( restricted_url, "old-key")
            self.assertIsNone(check_key( DATABASE_URL, "old-key"))
        finally :
            self.db.execute(
                "ALTER TABLE wa_agents.api_flow_sessions DISABLE ROW LEVEL SECURITY"
            )
            self.db.execute("DROP OWNED BY maintenance_rls_test")
            self.db.execute("DROP ROLE maintenance_rls_test")

    def test_cli_check_exit_statuses_and_redacted_errors(self) -> None :
        
        for initialized, key, expected in [
            ( False, "old-key", 2 ),
            ( True, "wrong-key", 1 ),
            ( True, "old-key", 0 ),
        ] :
            if initialized :
                initialize_key_check( DATABASE_URL, "old-key")
            output = StringIO()
            with (
                patch( "sys.argv", [ "maintenance", "check-key" ]),
                patch(
                    "wa_agents.maintenance.get_database_url", return_value = DATABASE_URL,
                ),
                patch( "wa_agents.maintenance.getpass", return_value = key),
                redirect_stdout(output),
            ) :
                if expected :
                    with self.assertRaises(SystemExit) as error :
                        main()
                    self.assertEqual( error.exception.code, expected)
                else :
                    main()
            self.assertNotIn( key, output.getvalue())
        
        self.path.write_text("SELECT 'secret-value'::INTEGER;")
        output = StringIO()
        with (
            patch( "sys.argv", [ "maintenance", "migrate", str(self.path) ]),
            patch( "wa_agents.maintenance.get_database_url", return_value = DATABASE_URL),
            redirect_stderr(output),
        ) :
            with self.assertRaises(SystemExit) as error :
                main()
        self.assertEqual( error.exception.code, 1)
        self.assertIn( "SQLSTATE 22P02", output.getvalue())
        self.assertNotIn( "secret-value", output.getvalue())


if __name__ == "__main__" :
    parser = argparse.ArgumentParser()
    parser.add_argument("--database-url")
    options, remaining = parser.parse_known_args()
    DATABASE_URL = options.database_url
    unittest.main(argv = [ __file__, *(remaining) ])
