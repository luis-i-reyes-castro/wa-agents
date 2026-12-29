-- Apply the maintenance bootstrap first on existing installations.
-- Execution history is recorded per database in wa_agents.migrations.

DO $flow_expiration$

DECLARE
  v_filename CONSTANT TEXT := '2026-12-28_01_flow_expiration.sql';

BEGIN
  PERFORM set_config( 'lock_timeout', '10s', true);
  PERFORM set_config( 'row_security', 'off', true);
  PERFORM pg_advisory_xact_lock(874102639501);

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
  ALTER TABLE wa_agents.case_handler_configurations
    ADD COLUMN flow_expiration INTERVAL DEFAULT NULL,
    ADD CONSTRAINT case_handler_configurations_flow_expiration_positive
      CHECK (
        ( flow_expiration IS NULL                ) OR
        ( flow_expiration >  INTERVAL '0 seconds' )
      );

  -- --------------------------------------------------------------------------------------
  -- BLOCK 3: MIGRATION REGISTRATION
  -- --------------------------------------------------------------------------------------
  INSERT INTO wa_agents.migrations
    (filename)
  VALUES
    (v_filename);

END $flow_expiration$;
