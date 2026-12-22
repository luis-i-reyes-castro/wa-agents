-- MIGRATION EXECUTED SUCCESSFULLY: YES

-- Stop the listener and worker before running this script.
-- Deploy the package that writes JSONB only after it commits.
--
-- Paste this whole script into the Supabase SQL editor and run it once.
-- Put the server ENCRYPTION_KEY in the assignment below for that run.
-- The key is an application environment variable. It is not a database setting.
-- Do not save or commit the script after pasting the key.
--
-- Converts Flow interaction payloads from that key's ciphertext to JSONB:
--   wa_agents.api_flow_sessions.session_state
--   wa_agents.api_flow_sessions.completion_data
--   wa_agents.api_flow_data_exchanges.request_data
--   wa_agents.api_flow_data_exchanges.response_data
--
-- These columns stay BYTEA encrypted with the same key:
--   wa_agents.api_embedded_signup_data.business_token
--   wa_agents.api_flow_encryption_keys.private_key_encrypted
--   wa_agents.api_flow_sessions.flow_token_encrypted
--
-- Copies of flow_token inside the JSON payloads become readable with the rows.
-- Restrict database access; do not give analysts ENCRYPTION_KEY.
--
-- Leave the assignment empty only when every payload value is NULL or the
-- column is already JSONB. A wrong key aborts and leaves BYTEA in place.
-- After a failure, inspect column types before retrying. A column that is
-- already JSONB is left unchanged.

DO $migration$
DECLARE
  encryption_key TEXT := '<ENCRYPTION_KEY>';
  target         RECORD;
  column_type    TEXT;
  plain_column   TEXT;
  has_payload    BOOLEAN;
  keeps_not_null BOOLEAN;
BEGIN
  PERFORM set_config( 'lock_timeout', '5s', true);

  IF to_regclass('wa_agents.api_flow_sessions') IS NULL
    OR to_regclass('wa_agents.api_flow_data_exchanges') IS NULL THEN
    RAISE EXCEPTION
      'Flow tables are not installed in schema wa_agents';
  END IF;

  FOR target IN
    SELECT *
    FROM (
      VALUES
        ( 'api_flow_sessions',       'session_state'   ),
        ( 'api_flow_sessions',       'completion_data' ),
        ( 'api_flow_data_exchanges', 'request_data'    ),
        ( 'api_flow_data_exchanges', 'response_data'   )
    ) AS column_list( table_name, column_name)
  LOOP
    plain_column := target.column_name || '_plain';

    SELECT format_type( att.atttypid, att.atttypmod)
    INTO column_type
    FROM pg_attribute AS att
    WHERE
      ( att.attrelid = format(
          'wa_agents.%I',
          target.table_name
        )::regclass ) AND
      ( att.attname = target.column_name ) AND
      ( NOT att.attisdropped );

    IF column_type IS NULL THEN
      RAISE EXCEPTION
        'Missing column wa_agents.%.%',
        target.table_name,
        target.column_name;
    END IF;

    IF column_type = 'jsonb' THEN
      CONTINUE;
    END IF;

    IF column_type <> 'bytea' THEN
      RAISE EXCEPTION
        'Column wa_agents.%.% is %, expected bytea or jsonb',
        target.table_name,
        target.column_name,
        column_type;
    END IF;

    IF EXISTS (
      SELECT 1
      FROM pg_attribute AS att
      WHERE
        ( att.attrelid = format(
            'wa_agents.%I',
            target.table_name
          )::regclass ) AND
        ( att.attname = plain_column ) AND
        ( NOT att.attisdropped )
    ) THEN
      RAISE EXCEPTION
        'Leftover column wa_agents.%.% exists; inspect before retrying',
        target.table_name,
        plain_column;
    END IF;

    EXECUTE format(
      'SELECT EXISTS (SELECT 1 FROM wa_agents.%I WHERE %I IS NOT NULL)',
      target.table_name,
      target.column_name
    ) INTO has_payload;

    IF has_payload AND (
      ( encryption_key IS NULL ) OR ( encryption_key = '' )
    ) THEN
      RAISE EXCEPTION
        'Column wa_agents.%.% has ciphertext; paste ENCRYPTION_KEY',
        target.table_name,
        target.column_name;
    END IF;

    SELECT att.attnotnull
    INTO keeps_not_null
    FROM pg_attribute AS att
    WHERE
      ( att.attrelid = format(
          'wa_agents.%I',
          target.table_name
        )::regclass ) AND
      ( att.attname = target.column_name ) AND
      ( NOT att.attisdropped );

    EXECUTE format(
      'ALTER TABLE wa_agents.%I ADD COLUMN %I JSONB',
      target.table_name,
      plain_column
    );

    IF has_payload THEN
      EXECUTE format(
        $sql$
        UPDATE wa_agents.%I
        SET %I = wa_agents.decrypt_text( %I, $1)::JSONB
        WHERE %I IS NOT NULL
        $sql$,
        target.table_name,
        plain_column,
        target.column_name,
        target.column_name
      ) USING encryption_key;
    END IF;

    IF keeps_not_null THEN
      EXECUTE format(
        'ALTER TABLE wa_agents.%I ALTER COLUMN %I SET NOT NULL',
        target.table_name,
        plain_column
      );
    END IF;

    EXECUTE format(
      'ALTER TABLE wa_agents.%I DROP COLUMN %I',
      target.table_name,
      target.column_name
    );
    EXECUTE format(
      'ALTER TABLE wa_agents.%I RENAME COLUMN %I TO %I',
      target.table_name,
      plain_column,
      target.column_name
    );
  END LOOP;

  FOR target IN
    SELECT *
    FROM (
      VALUES
        ( 'api_flow_sessions',       'session_state'   ),
        ( 'api_flow_sessions',       'completion_data' ),
        ( 'api_flow_data_exchanges', 'request_data'    ),
        ( 'api_flow_data_exchanges', 'response_data'   )
    ) AS column_list( table_name, column_name)
  LOOP
    SELECT format_type( att.atttypid, att.atttypmod)
    INTO column_type
    FROM pg_attribute AS att
    WHERE
      ( att.attrelid = format(
          'wa_agents.%I',
          target.table_name
        )::regclass ) AND
      ( att.attname = target.column_name ) AND
      ( NOT att.attisdropped );

    IF column_type <> 'jsonb' THEN
      RAISE EXCEPTION
        'Column wa_agents.%.% is % after conversion',
        target.table_name,
        target.column_name,
        column_type;
    END IF;
  END LOOP;
END
$migration$;
