-- Stop affected services before applying; deploy matching package and IECED code.
-- One-time migration from the schema preceding invocation support.
-- Execute this entire file as ONE batch on ONE connection, from BEGIN to COMMIT.
-- Do not run selected statements or split execution across transactions/sessions:
-- legacy_ieced_contacts is session-local and ON COMMIT DROP removes it at commit.
-- After any failure, inspect the schema and cleanup candidates before retrying.
-- This migration is not safely repeatable; a split run may have committed changes.
BEGIN;
SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_invocations (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  handler_key   wa_agents.T_NO_WS_STR NOT NULL

);

DO $rls$
BEGIN
  IF (
    SELECT relrowsecurity
    FROM pg_class
    WHERE oid = 'wa_agents.case_handler_case_manifests'::regclass
  ) THEN
    ALTER TABLE wa_agents.case_handler_invocations ENABLE ROW LEVEL SECURITY;
  END IF;
END;
$rls$;

ALTER TABLE wa_agents.case_handler_case_manifests
  ADD COLUMN invocation BIGINT DEFAULT NULL,
  DROP CONSTRAINT case_handler_case_manifests_contact_case_index_unique,
  ADD CONSTRAINT case_handler_case_manifests_invocation_fkey
    FOREIGN KEY (invocation)
    REFERENCES wa_agents.case_handler_invocations(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  ADD CONSTRAINT case_handler_case_manifests_invocation_unique
    UNIQUE (invocation),
  
  ADD CONSTRAINT case_handler_case_manifests_invocation_shape
    CHECK (
      ( invocation IS NULL ) OR (
        ( case_index = 1                 ) AND
        ( route_by_phone_number IS NULL ) AND
        ( route_by_contact IS NULL      ) AND
        ( silenced_until IS NULL        )
      )
    );

DROP INDEX wa_agents.case_handler_case_manifests_contact_open_idx;

CREATE UNIQUE INDEX case_handler_case_manifests_contact_case_index_unique
  ON wa_agents.case_handler_case_manifests ( contact, case_index)
  WHERE invocation IS NULL;

CREATE UNIQUE INDEX case_handler_case_manifests_contact_open_idx
  ON wa_agents.case_handler_case_manifests (contact)
  WHERE is_open AND invocation IS NULL;

-- Only the old experimental per-request identities are disposable.
CREATE TEMP TABLE legacy_ieced_contacts ON COMMIT DROP AS
SELECT
  id
FROM
  wa_agents.api_contacts
WHERE
  ( phone_number = 5 ) AND
  ( wa_id IS NULL ) AND
  ( starts_with( user_id::TEXT, 'IECED_Request_' ) );

DO $cleanup$
BEGIN
  IF EXISTS (
    SELECT 1 FROM wa_agents.api_inbound_messages AS msg
    JOIN legacy_ieced_contacts AS old ON old.id = msg.contact
  ) OR EXISTS (
    SELECT 1 FROM wa_agents.api_inbound_payloads AS payload
    JOIN legacy_ieced_contacts AS old ON old.id = payload.contact
  ) OR EXISTS (
    SELECT 1 FROM wa_agents.api_outbound_messages AS msg
    JOIN legacy_ieced_contacts AS old ON old.id = msg.contact
  ) OR EXISTS (
    SELECT 1 FROM wa_agents.case_handler_routes_by_contact AS route
    JOIN legacy_ieced_contacts AS old ON old.id = route.contact
  ) OR EXISTS (
    SELECT 1 FROM wa_agents.api_flow_sessions AS session
    JOIN legacy_ieced_contacts AS old ON old.id = session.contact
  ) OR EXISTS (
    SELECT 1
    FROM legacy_ieced_contacts AS old
    JOIN wa_agents.case_handler_case_manifests AS cas ON old.id = cas.contact
    JOIN wa_agents.case_handler_messages AS msg ON cas.id = msg.case_id
    JOIN wa_agents.case_handler_to_api_bridge AS bridge ON
      msg.id = bridge.case_handler_msg_id
  ) THEN
    RAISE EXCEPTION 'Legacy IECED contacts have WhatsApp associations; cleanup aborted';
  END IF;
END;
$cleanup$;

DELETE FROM wa_agents.api_contacts AS con
USING legacy_ieced_contacts AS old
WHERE con.id = old.id;

COMMIT;
