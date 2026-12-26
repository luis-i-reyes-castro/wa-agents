-- Execution history is recorded per database in wa_agents.migrations.
-- Run as pure SQL, or through python -m wa_agents.maintenance migrate <this file>.
-- Match enable_rls to the installation; no key or marker is embedded in this file.

DO $maintenance$

DECLARE
  v_filename CONSTANT TEXT := '2026-12-22_01_maintenance_tables.sql';
  enable_rls BOOLEAN       := FALSE;

BEGIN
  PERFORM set_config( 'lock_timeout', '10s', true);
  PERFORM set_config( 'row_security', 'off', true);
  PERFORM pg_advisory_xact_lock(874102639501);

  -- --------------------------------------------------------------------------------------
  -- BLOCK 0 (SPECIAL CASE): CREATE MIGRATIONS TABLE
  -- --------------------------------------------------------------------------------------
  CREATE TABLE IF NOT EXISTS wa_agents.migrations (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    filename    TEXT        NOT NULL,
    sql         TEXT        DEFAULT NULL,

    CONSTRAINT migrations_filename_unique
      UNIQUE (filename)
  );

  -- --------------------------------------------------------------------------------------
  -- BLOCK 1: DE-DUPLICATION
  -- --------------------------------------------------------------------------------------
  IF EXISTS (
    SELECT 1
    FROM wa_agents.migrations
    WHERE filename = v_filename
  ) THEN
    RAISE NOTICE 'Migration % already applied; skipping', v_filename;
    RETURN;
  END IF;

  -- --------------------------------------------------------------------------------------
  -- BLOCK 2: MIGRATION CONTENTS
  -- --------------------------------------------------------------------------------------
  CREATE TABLE IF NOT EXISTS wa_agents.encryption_key_check (
    id                SMALLINT PRIMARY KEY,
    marker_encrypted  BYTEA    NOT NULL,

    CONSTRAINT encryption_key_check_singleton
      CHECK ( id = 1 )
  );

  IF enable_rls THEN
    ALTER TABLE wa_agents.migrations ENABLE ROW LEVEL SECURITY;
    ALTER TABLE wa_agents.encryption_key_check ENABLE ROW LEVEL SECURITY;
  END IF;

  -- --------------------------------------------------------------------------------------
  -- BLOCK 3: MIGRATION REGISTRATION
  -- --------------------------------------------------------------------------------------
  INSERT INTO wa_agents.migrations
    (filename)
  VALUES
    (v_filename);

END $maintenance$;
