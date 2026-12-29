"""
Database maintenance CLI.
Run with a database owner or a role with full table access.
"""

import argparse
import warnings

from collections.abc import Iterator
from contextlib import contextmanager
from dotenv import (
    find_dotenv,
    load_dotenv,
)
from getpass import (
    GetPassWarning,
    getpass,
)
from pathlib import Path
from psycopg import (
    Connection,
    Error as DatabaseError,
    connect,
)
from psycopg.errors import ExternalRoutineInvocationException
from psycopg.pq import TransactionStatus

from sofia_utils.printing import get_qualname as here
from sofia_utils.psycopg import load_sql_script

from .supabase import get_database_url


SQL_CHECK_KEY = """
SELECT
  wa_agents.decrypt_text( marker_encrypted, @key) = @marker
FROM
  wa_agents.encryption_key_check
WHERE
  id = 1;
"""

SQL_SET_MAINTENANCE_OPTIONS = """
SELECT
  set_config( 'row_security', 'off', TRUE),
  set_config( 'lock_timeout', '10s', TRUE);
"""

SQL_GET_KEY_MARKER = """
SELECT
  wa_agents.decrypt_text( marker_encrypted, @key)
FROM
  wa_agents.encryption_key_check
WHERE
  id = 1;
"""

SQL_LOCK_MAINTENANCE = """
SELECT
  pg_advisory_xact_lock(@lock_id);
"""

SQL_LOCK_ENCRYPTED_TABLE = """
LOCK TABLE {table} IN SHARE ROW EXCLUSIVE MODE;
"""

SQL_VERIFY_ENCRYPTED_COLUMN = """
SELECT
  COUNT(wa_agents.decrypt_text( {column}, @key))
FROM
  {table};
"""

SQL_INSERT_KEY_MARKER = """
INSERT INTO wa_agents.encryption_key_check (
  id,
  marker_encrypted
)
VALUES (
  1,
  wa_agents.encrypt_text( @marker, @key)
);
"""

SQL_ROTATE_ENCRYPTED_COLUMN = """
UPDATE
  {table}
SET
  {column} = wa_agents.encrypt_text(
    wa_agents.decrypt_text( {column}, @old_key),
    @new_key
  )
WHERE
  {column} IS NOT NULL;
"""

SQL_MIGRATIONS_TABLE_EXISTS = """
SELECT
  to_regclass(quote_ident(@schema) || '.migrations') IS NOT NULL;
"""

SQL_GET_MIGRATION_SQL = """
SELECT
  sql
FROM
  {schema}.migrations
WHERE
  filename = @filename;
"""

SQL_SET_MIGRATION_SQL = """
SELECT
  set_config( 'wa_agents.migration_sql', @source, TRUE);
"""

SQL_EXECUTE_MIGRATION_SQL = """
DO $migration$
BEGIN
  EXECUTE current_setting('wa_agents.migration_sql');
END $migration$;
"""

SQL_UPDATE_MIGRATION_SQL = """
UPDATE
  {schema}.migrations
SET
  sql = @source
WHERE
  ( filename = @filename ) AND
  ( sql IS NULL );
"""


KEY_MARKER        = "key-check:if-you-can-read-this-then-your-key-is-correct"
ENCRYPTED_COLUMNS = (
    ( "api_embedded_signup_data", "business_token"        ),
    ( "api_flow_encryption_keys", "private_key_encrypted" ),
    ( "api_flow_sessions",        "flow_token_encrypted"  ),
)
KEY_CHECK_COLUMN  = ( "encryption_key_check", "marker_encrypted" )

# Shared by migrations, initialization, and rotation; released at transaction end.
MAINTENANCE_LOCK   = 874102639501
CONNECTION_OPTIONS = "-c row_security=off -c lock_timeout=10000"


@contextmanager
def _maintenance_connection(
    database_url : str | Connection,
) -> Iterator[Connection] :
    """
    Own a URL connection, or use a savepoint inside a caller-owned transaction.
    Never commit or close a supplied connection; it must already be in a transaction.
    """
    if isinstance( database_url, Connection) :
        if database_url.info.transaction_status != TransactionStatus.INTRANS :
            raise ValueError(
                f"In {here()}: The supplied connection needs an active transaction"
            )
        
        with database_url.transaction() :
            database_url.execute(
                load_sql_script( sql_text = SQL_SET_MAINTENANCE_OPTIONS),
            )
            yield database_url
    
    else :
        # Preserve connection options such as the role selected by the database URL.
        with connect( database_url, connect_timeout = 10) as conn :
            conn.execute(load_sql_script( sql_text = SQL_SET_MAINTENANCE_OPTIONS))
            yield conn


def check_key(
    database_url : str | Connection,
    key          : str,
) -> bool | None :
    """
    Compare the decrypted marker exactly; return None when no marker is initialized.
    Decryption failure or a different marker returns False; access errors propagate.
    A supplied connection must have an active caller-owned transaction.
    """
    try :
        with _maintenance_connection(database_url) as conn :
            row = conn.execute(
                load_sql_script(sql_text = SQL_CHECK_KEY),
                { "key" : key, "marker" : KEY_MARKER },
            ).fetchone()
    
    except ExternalRoutineInvocationException :
        return False
    
    return row[0] if row else None


def initialize_key_check(
    database_url : str | Connection,
    key          : str,
) -> bool :
    """
    Verify all existing ciphertext before establishing the marker, including on empty databases.
    Return False if the marker already exists and validates; never replace an existing marker.
    A supplied connection must have an active caller-owned transaction.
    """
    if not key :
        raise ValueError(f"In {here()}: The encryption key must not be empty")
    
    with _maintenance_connection(database_url) as conn :
        
        conn.execute(
            load_sql_script(sql_text = SQL_LOCK_MAINTENANCE),
            { "lock_id" : MAINTENANCE_LOCK },
        )
        _lock_encrypted_tables(conn)
        
        marker = conn.execute(
            load_sql_script(sql_text = SQL_GET_KEY_MARKER),
            { "key" : key },
        ).fetchone()
        
        if marker :
            if marker[0] != KEY_MARKER :
                raise ValueError(f"In {here()}: Key marker validation failed")
            return False
        
        for table, column in ENCRYPTED_COLUMNS :
            query = load_sql_script(
                sql_text = SQL_VERIFY_ENCRYPTED_COLUMN,
                column   = column,
                table    = ( "wa_agents", table ),
            )
            conn.execute( query, { "key" : key }).fetchone()
        
        conn.execute(
            load_sql_script( sql_text = SQL_INSERT_KEY_MARKER),
            { "marker" : KEY_MARKER, "key" : key },
        )
    
    return True


def _lock_encrypted_tables( conn : Connection) -> None :
    """
    Block writers while checking or replacing the database's encrypted values.
    """
    for table, _ in ( *(ENCRYPTED_COLUMNS), KEY_CHECK_COLUMN ) :
        conn.execute(
            load_sql_script(
                sql_text = SQL_LOCK_ENCRYPTED_TABLE,
                table    = ( "wa_agents", table ),
            )
        )


def rotate_key(
    database_url : str | Connection,
    old_key      : str,
    new_key      : str,
) -> dict[ str, int] :
    """
    Re-encrypt the marker and every protected column atomically; return affected row counts.
    Stop all key-using services before calling and update their secrets before restarting.
    A supplied connection must have an active transaction; the caller commits or rolls back.
    """
    if (
        ( not old_key        ) or
        ( not new_key        ) or
        ( old_key == new_key )
    ) :
        raise ValueError(
            f"In {here()}: Supply two different, nonempty encryption keys"
        )
    
    counts = {}
    with _maintenance_connection(database_url) as conn :
        
        conn.execute(
            load_sql_script( sql_text = SQL_LOCK_MAINTENANCE),
            { "lock_id" : MAINTENANCE_LOCK },
        )
        _lock_encrypted_tables(conn)
        
        marker = conn.execute(
            load_sql_script( sql_text = SQL_GET_KEY_MARKER),
            { "key" : old_key },
        ).fetchone()
        if not marker :
            raise ValueError(
                f"In {here()}: Initialize the key marker before rotation"
            )
        if marker[0] != KEY_MARKER :
            raise ValueError(
                f"In {here()}: Key marker validation failed"
            )
        
        for table, column in ( *(ENCRYPTED_COLUMNS), KEY_CHECK_COLUMN ) :
            query = load_sql_script(
                sql_text = SQL_ROTATE_ENCRYPTED_COLUMN,
                table    = ( "wa_agents", table ),
                column   = column,
            )
            counts[table] = conn.execute(
                query,
                { "old_key" : old_key, "new_key" : new_key },
            ).rowcount
    
    return counts


def migrate(
    database_url : str,
    path         : Path, *,
    schema       : str = "wa_agents",
) -> str :
    """
    Return whether the migration was applied, skipped or had its missing SQL attached.
    The file must register its own filename in the selected schema's migrations table.
    Reject any change to previously recorded UTF-8 text, including whitespace.
    """
    source = path.read_bytes().decode("utf-8")
    if not source.strip() :
        raise ValueError(f"In {here()}: The migration file is empty")
    
    with connect(
        conninfo        = database_url,
        connect_timeout = 10,
        options         = CONNECTION_OPTIONS,
    ) as conn :
        
        # Check history under the same lock as standalone SQL, including during bootstrap.
        conn.execute(
            load_sql_script( sql_text = SQL_LOCK_MAINTENANCE),
            { "lock_id" : MAINTENANCE_LOCK },
        )
        table_exists = conn.execute(
            load_sql_script( sql_text = SQL_MIGRATIONS_TABLE_EXISTS),
            { "schema" : schema },
        ).fetchone()[0]
        record = None
        if table_exists :
            record = conn.execute(
                load_sql_script( sql_text = SQL_GET_MIGRATION_SQL, schema = schema),
                { "filename" : path.name },
            ).fetchone()
        
        if record is None :
            # SPI execution inside DO rejects transaction control, including inside CALL.
            # Store the source transaction-locally so quotes and dollar tags need no rewriting.
            conn.execute(
                load_sql_script( sql_text = SQL_SET_MIGRATION_SQL),
                { "source" : source },
            )
            conn.execute(load_sql_script( sql_text = SQL_EXECUTE_MIGRATION_SQL))
        
        elif record[0] == source :
            return f"{path.name} already applied. SQL matches exactly. No changes made."
        
        elif record[0] is not None :
            raise ValueError(
                f"In {here()}: {path.name} already applied, but the file differs from "
                f"the SQL stored in {schema}.migrations. Whitespace counts. No changes made."
            )
        
        updated = conn.execute(
            load_sql_script(
                sql_text = SQL_UPDATE_MIGRATION_SQL,
                schema   = schema,
            ),
            { "source" : source, "filename" : path.name },
        )
        if updated.rowcount != 1 :
            raise ValueError(
                f"In {here()}: Migration did not register '{path.name}' with an empty "
                f"SQL field in {schema}.migrations. Transaction rolled back."
            )
    
    if record is not None :
        return f"{path.name} already applied. Attached missing SQL without reapplying."
    
    return f"{path.name} applied. SQL saved in {schema}.migrations."


def main() -> None :
    """
    Run one maintenance operation using the existing database environment configuration.
    """
    
    parser   = argparse.ArgumentParser(description = __doc__)
    commands = parser.add_subparsers( dest = "command", required = True)
    
    migration = commands.add_parser(
        "migrate",
        help = "Apply and record one SQL file",
    )
    migration.add_argument( "file", type = Path)
    commands.add_parser(
        "init-key-check",
        help = "Verify data and initialize the marker",
    )
    commands.add_parser(
        "check-key",
        help = "Validate a supplied key against the marker",
    )
    commands.add_parser(
        "rotate-key",
        help = "Rotate the database secret with key-using services stopped",
    )
    args = parser.parse_args()
    
    try :
        database_url = get_database_url()
        if args.command == "migrate" :
            print(migrate( database_url, args.file))
            return
        
        # Refuse getpass's echoed-input fallback, including redirected stdin.
        with warnings.catch_warnings() :
            warnings.simplefilter( "error", GetPassWarning)
            
            key = getpass("Current encryption key: ")
            if not key :
                raise ValueError(f"In {here()}: The encryption key must not be empty")
            
            if args.command == "rotate-key" :
                new_key = getpass("New encryption key (save it securely first): ")
                if new_key != getpass("Confirm new encryption key: ") :
                    raise ValueError(f"In {here()}: New keys do not match")
        
        if args.command == "check-key" :
            
            valid = check_key( database_url, key)
            if valid is None :
                print("Key marker not initialized.")
                raise SystemExit(2)
            if not valid :
                print("Key validation failed: wrong key or damaged marker.")
                raise SystemExit(1)
            
            print("Encryption key is valid.")
        
        elif args.command == "init-key-check" :
            created = initialize_key_check( database_url, key)
            print("Key marker initialized." if created else "Existing key marker is valid.")
        
        else :
            counts = rotate_key( database_url, key, new_key)
            print(f"Rotation committed: {counts}")
            print("Update ENCRYPTION_KEY in every key-using service before restarting it.")
    
    except DatabaseError as exc :
        # Database error details can contain migration SQL, credentials, or plaintext.
        parser.exit(
            status  = 1,
            message = (
                f"In {here()}: Database operation failed (SQLSTATE {exc.sqlstate}).\n"
            ),
        )
    except ( OSError, ValueError, RuntimeError, GetPassWarning, EOFError ) as exc :
        parser.exit(
            status  = 1,
            message = f"In {here()}: {exc}\n",
        )


if __name__ == "__main__" :
    load_dotenv( find_dotenv( usecwd = True) )
    main()
