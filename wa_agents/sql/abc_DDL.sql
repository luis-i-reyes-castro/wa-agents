/*
Canonical schema for new databases; safe to reapply to the same schema version.
Set enable_rls to TRUE for Supabase initialization. FALSE leaves existing RLS unchanged.
Existing installations still need the corresponding incremental migrations.
*/
DO $ddl$
DECLARE
  enable_rls    BOOLEAN := FALSE;
  crypto_schema TEXT;
BEGIN


/*
SCHEMA
*/
CREATE SCHEMA IF NOT EXISTS wa_agents;

/*
DOMAIN for non-empty string containing no whitespace
*/
IF to_regtype('wa_agents.t_no_ws_str') IS NULL THEN
  CREATE DOMAIN wa_agents.T_NO_WS_STR AS VARCHAR CHECK (
  VALUE ~ '^\S+$'
);
END IF;

/*
ENUMERATED TYPES
*/
IF to_regtype('wa_agents.t_whatsapp_message') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_MESSAGE AS ENUM (
  'text',
  'interactive',
  'button',
  'template',
  'image',
  'video',
  'audio',
  'document',
  'sticker',
  'reaction',
  'contacts',
  'location',
  'media_placeholder',
  'revoke',
  'errors',
  'unsupported',
  'system'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_STATUS AS ENUM (
  'delivered',
  'failed',
  'played',
  'read',
  'sent'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_connection_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_CONNECTION_STATUS AS ENUM (
  'pending',
  'connected',
  'attention_needed',
  'disconnected'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_signup_session_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_SIGNUP_SESSION_STATUS AS ENUM (
  'pending',
  'completed',
  'failed',
  'cancelled',
  'expired'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_app_data_sync_type') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_APP_DATA_SYNC_TYPE AS ENUM (
  'smb_app_state_sync',
  'history'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_app_data_sync_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_APP_DATA_SYNC_STATUS AS ENUM (
  'eligible',
  'requesting',
  'accepted',
  'receiving',
  'completed',
  'declined',
  'failed'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_flow_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_FLOW_STATUS AS ENUM (
  'DRAFT',
  'PUBLISHED',
  'DEPRECATED',
  'BLOCKED',
  'THROTTLED'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_flow_session_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_FLOW_SESSION_STATUS AS ENUM (
  'created',
  'sent',
  'active',
  'completed',
  'failed',
  'expired',
  'superseded'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_flow_exchange_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_FLOW_EXCHANGE_STATUS AS ENUM (
  'processing',
  'succeeded',
  'failed'
);
END IF;
IF to_regtype('wa_agents.t_whatsapp_registration_status') IS NULL THEN
  CREATE TYPE wa_agents.T_WHATSAPP_REGISTRATION_STATUS AS ENUM (
  'pending',
  'active',
  'retired'
);
END IF;

/*
CRYTOGRAPHY

NOTE: `pgcrypto` may already live in public or extensions on an existing database.
*/
CREATE EXTENSION IF NOT EXISTS pgcrypto WITH SCHEMA wa_agents;

SELECT n.nspname INTO crypto_schema
FROM pg_extension AS e
JOIN pg_namespace AS n ON n.oid = e.extnamespace
WHERE e.extname = 'pgcrypto';

EXECUTE format( $function$
  CREATE OR REPLACE FUNCTION wa_agents.encrypt_text( data TEXT, key TEXT)
  RETURNS BYTEA
  LANGUAGE SQL
  SET search_path = pg_catalog
  AS 'SELECT %I.pgp_sym_encrypt( $1, $2, ''cipher-algo=aes256,compress-algo=0'');'
$function$, crypto_schema);

EXECUTE format( $function$
  CREATE OR REPLACE FUNCTION wa_agents.decrypt_text( data BYTEA, key TEXT)
  RETURNS TEXT
  LANGUAGE SQL
  SET search_path = pg_catalog
  AS 'SELECT %I.pgp_sym_decrypt( $1, $2);'
$function$, crypto_schema);


/*
MAINTENANCE
*/
CREATE TABLE IF NOT EXISTS wa_agents.migrations (
  id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
  filename    TEXT        NOT NULL,
  sql         TEXT        DEFAULT NULL,

  CONSTRAINT migrations_filename_unique
    UNIQUE (filename)
);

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


/*
  =========================================================================================
  WHATSAPP API
  
  NOTE: The regex next to each column indicates the usual/expected format
  =========================================================================================
*/

-- BUSINESSES

CREATE TABLE IF NOT EXISTS wa_agents.api_businesses (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  waba_id       wa_agents.T_NO_WS_STR NOT NULL, -- '^[0-9]+$'
  waba_name     TEXT                  DEFAULT NULL,
  
  CONSTRAINT api_businesses_waba_id_unique
    UNIQUE (waba_id)

);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_businesses
  ENABLE ROW LEVEL SECURITY;
END IF;

CREATE TABLE IF NOT EXISTS wa_agents.api_phone_numbers (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  business              BIGINT                NOT NULL,
  display_phone_number  wa_agents.T_NO_WS_STR NOT NULL, -- '^[0-9]+$'
  registration_status   wa_agents.T_WHATSAPP_REGISTRATION_STATUS
                                              NOT NULL DEFAULT 'pending',
  phone_number_id       wa_agents.T_NO_WS_STR NOT NULL, -- '^[0-9]+$'
  verified_name         TEXT                  DEFAULT NULL,
  platform_type         wa_agents.T_NO_WS_STR DEFAULT NULL,
  is_on_biz_app         BOOLEAN               DEFAULT NULL,
  metadata              JSONB                 DEFAULT NULL,
  
  CONSTRAINT api_phone_numbers_business_fkey
    FOREIGN KEY (business)
    REFERENCES wa_agents.api_businesses(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_phone_numbers_phone_number_id_unique
    UNIQUE (phone_number_id),
  
  CONSTRAINT api_phone_numbers_metadata_object_check
    CHECK (
      ( metadata IS NULL ) OR
      ( jsonb_typeof(metadata) = 'object' )
    )

);

CREATE UNIQUE INDEX IF NOT EXISTS api_phone_numbers_active_display_unique
  ON wa_agents.api_phone_numbers (display_phone_number)
  WHERE ( registration_status = 'active' );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_phone_numbers
  ENABLE ROW LEVEL SECURITY;
END IF;

-- CONTACTS

CREATE TABLE IF NOT EXISTS wa_agents.api_contacts (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_seen_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  phone_number  BIGINT                NOT NULL,
  wa_id         wa_agents.T_NO_WS_STR DEFAULT NULL, -- '^[0-9]+$'
  user_id       wa_agents.T_NO_WS_STR DEFAULT NULL, -- '^[A-Z]{2}\.[A-Za-z0-9]{1,128}$'
  
  CONSTRAINT api_contacts_phone_number_fkey
    FOREIGN KEY (phone_number)
    REFERENCES wa_agents.api_phone_numbers(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_contacts_phone_number_id_unique
    UNIQUE ( phone_number, id),
  
  CONSTRAINT api_contacts_phone_number_wa_id_unique
    UNIQUE ( phone_number, wa_id),
  
  CONSTRAINT api_contacts_phone_number_user_id_unique
    UNIQUE ( phone_number, user_id),
  
  CONSTRAINT api_contacts_wa_id_or_user_id
    CHECK(
      ( wa_id IS NOT NULL ) OR ( user_id IS NOT NULL )
    )

);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_contacts
  ENABLE ROW LEVEL SECURITY;
END IF;

-- CONTACT PROFILES

CREATE TABLE IF NOT EXISTS wa_agents.api_contact_profiles (
  
  id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  last_seen_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  contact           BIGINT                NOT NULL,
  profile_name      TEXT                  NOT NULL,
  profile_username  wa_agents.T_NO_WS_STR DEFAULT NULL, -- '^[A-Za-z0-9\.\_]{3,35}$'
  
  CONSTRAINT api_contact_profiles_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_contact_profile_unique
    UNIQUE NULLS NOT DISTINCT (
      contact,
      profile_name,
      profile_username
    )

);

CREATE INDEX IF NOT EXISTS api_contact_profiles_contact_time_idx
  ON wa_agents.api_contact_profiles (
    contact,
    last_seen_at,
    id
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_contact_profiles
  ENABLE ROW LEVEL SECURITY;
END IF;

-- ========================================================================================
-- EMBEDDED SIGNUP

CREATE TABLE IF NOT EXISTS wa_agents.api_embedded_signup_data (
  
  business      BIGINT      PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  business_token       BYTEA        NOT NULL,
  connection_status    wa_agents.T_WHATSAPP_CONNECTION_STATUS
                                    NOT NULL DEFAULT 'pending',
  token_last_refreshed TIMESTAMPTZ  NOT NULL DEFAULT now(),
  app_subscribed       BOOLEAN      NOT NULL DEFAULT FALSE,
  subscribed_at        TIMESTAMPTZ  DEFAULT NULL,
  disconnected_at      TIMESTAMPTZ  DEFAULT NULL,
  last_error           TEXT         DEFAULT NULL,
  
  CONSTRAINT api_embedded_signup_data_business_fkey
    FOREIGN KEY (business)
    REFERENCES wa_agents.api_businesses(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_embedded_signup_data_subscription_time_check
    CHECK ( ( NOT app_subscribed ) OR ( subscribed_at IS NOT NULL ) )

);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_embedded_signup_data
  ENABLE ROW LEVEL SECURITY;
END IF;

CREATE TABLE IF NOT EXISTS wa_agents.api_embedded_signup_sessions (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  business          BIGINT                DEFAULT NULL,
  session_state     wa_agents.T_NO_WS_STR NOT NULL,
  session_status    wa_agents.T_WHATSAPP_SIGNUP_SESSION_STATUS
                                          NOT NULL DEFAULT 'pending',
  expires_at        TIMESTAMPTZ           NOT NULL,
  finished_at       TIMESTAMPTZ           DEFAULT NULL,
  code_received_at  TIMESTAMPTZ           DEFAULT NULL,
  event_type        wa_agents.T_NO_WS_STR DEFAULT NULL,
  event_name        wa_agents.T_NO_WS_STR DEFAULT NULL,
  event_version     SMALLINT              DEFAULT NULL,
  event_data        JSONB                 DEFAULT NULL,
  application_data  JSONB                 NOT NULL DEFAULT '{}'::JSONB,
  last_error        TEXT                  DEFAULT NULL,
  
  CONSTRAINT api_embedded_signup_sessions_business_fkey
    FOREIGN KEY (business)
    REFERENCES wa_agents.api_businesses(id)
    ON UPDATE CASCADE
    ON DELETE SET NULL,
  
  CONSTRAINT api_embedded_signup_sessions_state_unique
    UNIQUE (session_state),
  
  CONSTRAINT api_embedded_signup_sessions_expiry_check
    CHECK ( expires_at > created_at ),
  
  CONSTRAINT api_embedded_signup_sessions_finished_check
    CHECK (
      ( session_status = 'pending' ) = ( finished_at IS NULL )
    ),
  
  CONSTRAINT api_embedded_signup_sessions_completed_business_check
    CHECK (
      ( session_status <> 'completed' ) OR
      ( business       IS NOT NULL    )
    ),
  
  CONSTRAINT api_embedded_signup_sessions_event_data_object_check
    CHECK (
      ( event_data               IS NULL    ) OR
      ( jsonb_typeof(event_data) = 'object' )
    ),
  
  CONSTRAINT api_embedded_signup_sessions_application_data_object_check
    CHECK (
      jsonb_typeof(application_data) = 'object'
    )

);

CREATE INDEX IF NOT EXISTS api_embedded_signup_sessions_status_expiry_idx
  ON wa_agents.api_embedded_signup_sessions (
    session_status,
    expires_at
  );

CREATE INDEX IF NOT EXISTS api_embedded_signup_sessions_business_time_idx
  ON wa_agents.api_embedded_signup_sessions (
    business,
    created_at DESC
  )
  WHERE ( business IS NOT NULL );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_embedded_signup_sessions
  ENABLE ROW LEVEL SECURITY;
END IF;

CREATE TABLE IF NOT EXISTS wa_agents.api_embedded_signup_syncs (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  phone_number  BIGINT                                    NOT NULL,
  sync_type     wa_agents.T_WHATSAPP_APP_DATA_SYNC_TYPE   NOT NULL,
  sync_status   wa_agents.T_WHATSAPP_APP_DATA_SYNC_STATUS NOT NULL DEFAULT 'eligible',
  request_id    wa_agents.T_NO_WS_STR                     DEFAULT NULL,
  requested_at  TIMESTAMPTZ                               DEFAULT NULL,
  started_at    TIMESTAMPTZ                               DEFAULT NULL,
  completed_at  TIMESTAMPTZ                               DEFAULT NULL,
  last_error    JSONB                                     DEFAULT NULL,
  
  CONSTRAINT api_embedded_signup_syncs_phone_number_fkey
    FOREIGN KEY (phone_number)
    REFERENCES wa_agents.api_phone_numbers(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_embedded_signup_syncs_phone_number_type_unique
    UNIQUE ( phone_number, sync_type),
  
  CONSTRAINT api_embedded_signup_syncs_request_id_unique
    UNIQUE (request_id),
  
  CONSTRAINT api_embedded_signup_syncs_error_object_check
    CHECK (
      ( last_error IS NULL ) OR
      ( jsonb_typeof(last_error) = 'object' )
    )

);

CREATE INDEX IF NOT EXISTS api_embedded_signup_syncs_status_time_idx
  ON wa_agents.api_embedded_signup_syncs (
    sync_status,
    updated_at
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_embedded_signup_syncs
  ENABLE ROW LEVEL SECURITY;
END IF;

-- WHATSAPP BUSINESS APP CONTACTS

CREATE TABLE IF NOT EXISTS wa_agents.api_smb_app_contacts (
  
  contact       BIGINT      PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  full_name     TEXT        DEFAULT NULL,
  first_name    TEXT        DEFAULT NULL,
  is_active     BOOLEAN     NOT NULL DEFAULT TRUE,
  changed_at    TIMESTAMPTZ NOT NULL,
  
  CONSTRAINT api_smb_app_contacts_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE

);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_smb_app_contacts
  ENABLE ROW LEVEL SECURITY;
END IF;

-- ========================================================================================
-- PAYLOADS

CREATE TABLE IF NOT EXISTS wa_agents.api_inbound_payloads (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  received_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  item_index    SMALLINT    NOT NULL DEFAULT 0,
  item_ts       TIMESTAMPTZ NOT NULL DEFAULT now(),
  change_index  SMALLINT    NOT NULL DEFAULT 0,
  contact       BIGINT      DEFAULT NULL,
  
  data_raw      JSONB                 NOT NULL,
  data_hash     wa_agents.T_NO_WS_STR NOT NULL, -- '^[A-Fa-f0-9]{64}$'
  validated     BOOLEAN               NOT NULL DEFAULT FALSE,
  errors        JSONB                 DEFAULT NULL,
  
  CONSTRAINT api_inbound_payloads_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_inbound_payloads_data_hash_unique
    UNIQUE (data_hash),
  
  CONSTRAINT api_inbound_payloads_valid_errors_check
    CHECK ( ( NOT validated ) OR ( errors IS NULL ) )

);

CREATE INDEX IF NOT EXISTS api_inbound_payloads_received_at_idx
  ON wa_agents.api_inbound_payloads (received_at);

CREATE INDEX IF NOT EXISTS api_inbound_payloads_contact_idx
  ON wa_agents.api_inbound_payloads (contact);

CREATE INDEX IF NOT EXISTS api_inbound_payloads_validation_errors_idx
  ON wa_agents.api_inbound_payloads (received_at)
  WHERE ( ( NOT validated ) AND ( errors IS NOT NULL ) );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_inbound_payloads
  ENABLE ROW LEVEL SECURITY;
END IF;

-- MESSAGE HISTORY CHUNKS

CREATE TABLE IF NOT EXISTS wa_agents.api_history_chunks (
  
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  
  sync            BIGINT      NOT NULL,
  payload         BIGINT      NOT NULL,
  history_index   SMALLINT    NOT NULL DEFAULT 0,
  phase           SMALLINT    DEFAULT NULL,
  chunk_order     INTEGER     DEFAULT NULL,
  progress        SMALLINT    DEFAULT NULL,
  errors          JSONB       DEFAULT NULL,
  
  CONSTRAINT api_history_chunks_sync_fkey
    FOREIGN KEY (sync)
    REFERENCES wa_agents.api_embedded_signup_syncs(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_history_chunks_payload_fkey
    FOREIGN KEY (payload)
    REFERENCES wa_agents.api_inbound_payloads(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_history_chunks_payload_index_unique
    UNIQUE ( payload, history_index),
  
  CONSTRAINT api_history_chunks_index_nonnegative
    CHECK ( history_index >= 0 ),
  
  CONSTRAINT api_history_chunks_phase_check
    CHECK ( ( phase IS NULL ) OR ( phase BETWEEN 0 AND 2 ) ),
  
  CONSTRAINT api_history_chunks_order_nonnegative
    CHECK ( ( chunk_order IS NULL ) OR ( chunk_order >= 0 ) ),
  
  CONSTRAINT api_history_chunks_progress_check
    CHECK ( ( progress IS NULL ) OR ( progress BETWEEN 0 AND 100 ) ),
  
  CONSTRAINT api_history_chunks_result_check
    CHECK (
      (
        ( phase       IS NOT NULL ) AND
        ( chunk_order IS NOT NULL ) AND
        ( progress    IS NOT NULL )
      ) OR
      ( errors IS NOT NULL )
    ),
  
  CONSTRAINT api_history_chunks_errors_array_check
    CHECK (
      ( errors IS NULL ) OR
      ( jsonb_typeof(errors) = 'array' )
    )

);

CREATE INDEX IF NOT EXISTS api_history_chunks_sync_progress_idx
  ON wa_agents.api_history_chunks (
    sync,
    progress,
    phase,
    chunk_order
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_history_chunks
  ENABLE ROW LEVEL SECURITY;
END IF;


-- ========================================================================================
-- MESSAGES: INBOUND

CREATE TABLE IF NOT EXISTS wa_agents.api_inbound_messages (
  
  id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  contact           BIGINT                        NOT NULL,
  payload           BIGINT                        NOT NULL,
  
  is_echo           BOOLEAN                       NOT NULL DEFAULT FALSE,
  msg_id            wa_agents.T_NO_WS_STR         NOT NULL, -- '^wamid\.[A-Za-z0-9+/=]+$'
  msg_ts            TIMESTAMPTZ                   NOT NULL,
  msg_type          wa_agents.T_WHATSAPP_MESSAGE  NOT NULL,
  msg_data          JSONB                         NOT NULL,
  
  history_chunk     BIGINT                        DEFAULT NULL,
  history_context   JSONB                         DEFAULT NULL,
  
  CONSTRAINT api_inbound_messages_payload_fkey
    FOREIGN KEY (payload)
    REFERENCES wa_agents.api_inbound_payloads(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_inbound_messages_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_inbound_messages_history_chunk_fkey
    FOREIGN KEY (history_chunk)
    REFERENCES wa_agents.api_history_chunks(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_inbound_messages_msg_id_unique
    UNIQUE (msg_id),
  
  CONSTRAINT api_inbound_messages_history_context_check
    CHECK (
      ( history_context IS NULL ) OR
      (
        ( history_chunk IS NOT NULL                ) AND
        ( jsonb_typeof(history_context) = 'object' )
      )
    )

);

CREATE INDEX IF NOT EXISTS api_inbound_messages_payload_idx
  ON wa_agents.api_inbound_messages (payload);

CREATE INDEX IF NOT EXISTS api_inbound_messages_contact_time_idx
  ON wa_agents.api_inbound_messages (
    contact,
    msg_ts,
    id
  );

CREATE INDEX IF NOT EXISTS api_inbound_messages_history_chunk_idx
  ON wa_agents.api_inbound_messages (history_chunk)
  WHERE ( history_chunk IS NOT NULL );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_inbound_messages
  ENABLE ROW LEVEL SECURITY;
END IF;

-- MESSAGES: OUTBOUND

CREATE TABLE IF NOT EXISTS wa_agents.api_outbound_messages (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  sent_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  contact       BIGINT                        NOT NULL,
  msg_id        wa_agents.T_NO_WS_STR         NOT NULL, -- '^wamid\.[A-Za-z0-9+/=]+$'
  msg_type      wa_agents.T_WHATSAPP_MESSAGE  NOT NULL,
  msg_data      JSONB                         NOT NULL,
  
  CONSTRAINT api_outbound_messages_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_outbound_messages_msg_id_unique
    UNIQUE (msg_id)

);

CREATE INDEX IF NOT EXISTS api_outbound_messages_contact_idx
  ON wa_agents.api_outbound_messages (contact);

CREATE INDEX IF NOT EXISTS api_outbound_messages_contact_sent_idx
  ON wa_agents.api_outbound_messages ( contact, sent_at);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_outbound_messages
  ENABLE ROW LEVEL SECURITY;
END IF;

-- MESSAGES: MEDIA

CREATE TABLE IF NOT EXISTS wa_agents.api_media (
  
  id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  inbound_msg_id    BIGINT                DEFAULT NULL,
  outbound_msg_id   BIGINT                DEFAULT NULL,
  
  mime_type         wa_agents.T_NO_WS_STR NOT NULL, -- MIME type without codec
  size              BIGINT                NOT NULL,
  
  object_key        wa_agents.T_NO_WS_STR NOT NULL,
  -- '^[A-Za-z0-9_.-]+(/[A-Za-z0-9_.-]+)+$'
  
  caption           TEXT                  DEFAULT NULL,
  filename          TEXT                  DEFAULT NULL,
  
  CONSTRAINT api_media_inbound_msg_id_fkey
    FOREIGN KEY (inbound_msg_id)
    REFERENCES wa_agents.api_inbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_media_outbound_msg_id_fkey
    FOREIGN KEY (outbound_msg_id)
    REFERENCES wa_agents.api_outbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_media_inbound_msg_id_unique
    UNIQUE (inbound_msg_id),
  
  CONSTRAINT api_media_outbound_msg_id_unique
    UNIQUE (outbound_msg_id),
  
  CONSTRAINT api_media_inbound_xor_outbound
    CHECK (
      ( inbound_msg_id IS NOT NULL ) <> ( outbound_msg_id IS NOT NULL )
    ),
  
  CONSTRAINT api_media_size_nonnegative
    CHECK ( size >= 0 )

);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_media
  ENABLE ROW LEVEL SECURITY;
END IF;


-- ========================================================================================
-- STATUSES OF SENT MESSAGES

CREATE TABLE IF NOT EXISTS wa_agents.api_statuses (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  payload       BIGINT NOT NULL,
  
  msg_id        wa_agents.T_NO_WS_STR       NOT NULL, -- '^wamid\.[A-Za-z0-9+/=]+$'
  msg_status    wa_agents.T_WHATSAPP_STATUS NOT NULL,
  status_ts     TIMESTAMPTZ                 NOT NULL,
  
  /*
  DESIGN NOTES:
  - Column `msg_id` is the WhatsApp API Message ID (wamid) of either:
    - An outbound message sent by the chatbot,
      with ID in `api_outbound_messages.msg_id`
    - An inbound message echo sent by the human server,
      with ID in `api_inbound_messages.msg_id`
  - A fully normalized foreign key schema would require two nullable references
    with an XOR constraint: one referencing inbound messages and one referencing
    outbound messages. However, this approach would introduce a missing reference
    problem when the message echo status reaches us before its corresponding payload.
  */
  
  conversation  JSONB DEFAULT NULL,
  pricing       JSONB DEFAULT NULL,
  errors        JSONB DEFAULT NULL,
  
  CONSTRAINT api_statuses_payload_fkey
    FOREIGN KEY (payload)
    REFERENCES wa_agents.api_inbound_payloads(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE

);

CREATE INDEX IF NOT EXISTS api_statuses_payload_idx
  ON wa_agents.api_statuses (payload);

CREATE INDEX IF NOT EXISTS api_statuses_msg_id_idx
  ON wa_agents.api_statuses (msg_id);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_statuses
  ENABLE ROW LEVEL SECURITY;
END IF;


/*
  =========================================================================================
  API WORKER CONFIGURATION
  =========================================================================================
*/

CREATE TABLE IF NOT EXISTS wa_agents.api_worker_configurations (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  server_name         wa_agents.T_NO_WS_STR NOT NULL,
  poll_interval_busy  DOUBLE PRECISION      NOT NULL, -- Seconds
  poll_interval_idle  DOUBLE PRECISION      NOT NULL, -- Seconds
  max_retries         INT                   NOT NULL DEFAULT 4, -- After initial attempt
  
  CONSTRAINT api_worker_configurations_server_name_unique
    UNIQUE ( server_name ),
  
  CONSTRAINT api_worker_configurations_poll_interval_busy_positive
    CHECK ( poll_interval_busy > 0 ),
  
  CONSTRAINT api_worker_configurations_poll_interval_idle_positive
    CHECK ( poll_interval_idle > 0 ),
  
  CONSTRAINT api_worker_configurations_max_retries_nonnegative
    CHECK ( max_retries >= 0 )

);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_worker_configurations
  ENABLE ROW LEVEL SECURITY;
END IF;


/*
  =========================================================================================
  CASE HANDLER CONFIGURATION & ROUTING
  =========================================================================================
*/

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_configurations (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  handler_key   wa_agents.T_NO_WS_STR NOT NULL,
  handler_url   wa_agents.T_NO_WS_STR DEFAULT NULL, -- For remote handler URL
  
  /*
  Case staleness limit in hours (formerly `time_limit_stale`)
  */
  case_stale_hours            SMALLINT  NOT NULL,
  
  /*
  Response delay parameters.
  `burst_decay_minutes` is the time that removes one burst-score point.
  */
  response_delay_seconds      INTEGER   NOT NULL,
  max_response_delay_seconds  INTEGER   NOT NULL,
  burst_decay_minutes         SMALLINT  NOT NULL,
  
  /*
  Silence timeout in minutes for Coexistence handlers, i.e., only for phone numbers onboarded through Embedded Signup.
  */
  silence_timeout_minutes     SMALLINT  DEFAULT NULL,
  
  /*
  Flow session duration; NULL uses the 24-hour default when a session is created.
  */
  flow_expiration             INTERVAL  DEFAULT NULL,
  
  CONSTRAINT case_handler_configurations_handler_key_unique
    UNIQUE ( handler_key ),
  
  CONSTRAINT case_handler_configurations_case_stale_positive
    CHECK ( case_stale_hours > 0 ),
  
  CONSTRAINT case_handler_configurations_response_delay_positive
    CHECK ( response_delay_seconds > 0 ),

  CONSTRAINT case_handler_configurations_max_delay_at_least_base
    CHECK ( max_response_delay_seconds >= response_delay_seconds ),

  CONSTRAINT case_handler_configurations_burst_decay_positive
    CHECK ( burst_decay_minutes > 0 ),
  
  CONSTRAINT case_handler_configurations_silence_timeout_positive
    CHECK (
      ( silence_timeout_minutes IS NULL ) OR
      ( silence_timeout_minutes > 0     )
    ),

  CONSTRAINT case_handler_configurations_flow_expiration_positive
    CHECK (
      ( flow_expiration IS NULL                 ) OR
      ( flow_expiration >  INTERVAL '0 seconds' )
    )

);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_configurations
  ENABLE ROW LEVEL SECURITY;
END IF;

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_routes_by_phone_number (
  
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  phone_number    BIGINT NOT NULL,
  handler_config  BIGINT NOT NULL,
  
  CONSTRAINT case_handler_routes_by_phone_number_phone_number_fkey
    FOREIGN KEY (phone_number)
    REFERENCES wa_agents.api_phone_numbers(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_routes_by_phone_number_phone_number_unique
    UNIQUE (phone_number),
  
  CONSTRAINT case_handler_routes_by_phone_number_handler_config_fkey
    FOREIGN KEY (handler_config)
    REFERENCES wa_agents.case_handler_configurations(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE

);

CREATE INDEX IF NOT EXISTS case_handler_routes_by_phone_number_config_idx
  ON wa_agents.case_handler_routes_by_phone_number (handler_config);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_routes_by_phone_number
  ENABLE ROW LEVEL SECURITY;
END IF;

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_routes_by_contact (
  
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  contact         BIGINT NOT NULL,
  handler_config  BIGINT NOT NULL,
  
  CONSTRAINT case_handler_routes_by_contact_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_routes_by_contact_contact_unique
    UNIQUE (contact),
  
  CONSTRAINT case_handler_routes_by_contact_handler_config_fkey
    FOREIGN KEY (handler_config)
    REFERENCES wa_agents.case_handler_configurations(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE

);

CREATE INDEX IF NOT EXISTS case_handler_routes_by_contact_config_idx
  ON wa_agents.case_handler_routes_by_contact (handler_config);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_routes_by_contact
  ENABLE ROW LEVEL SECURITY;
END IF;

/*
  =========================================================================================
  INBOUND MESSAGES QUEUE
  =========================================================================================
*/

IF to_regtype('wa_agents.t_enqueued_message_status') IS NULL THEN
  CREATE TYPE wa_agents.T_ENQUEUED_MESSAGE_STATUS AS ENUM (
  'done',
  'error',
  'ignored',
  'pending',
  'processing'
);
END IF;

CREATE TABLE IF NOT EXISTS wa_agents.api_to_case_handler_queue (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ               NOT NULL DEFAULT now(),
  updated_at    TIMESTAMPTZ               DEFAULT NULL,
  last_error_at TIMESTAMPTZ               DEFAULT NULL,
  
  /*
  DESIGN NOTES:
  - Both route columns are nullable.
    A contact route trumps the phone-number route only while its row exists.
    When neither route remains:
    - a configured fallback handler key claims the row;
    - otherwise it remains pending until routing is configured.
  - Both foreign keys use `ON DELETE SET NULL` so removing a route keeps the
    queued message.
  */
  
  route_by_phone_number  BIGINT       DEFAULT NULL,
  route_by_contact       BIGINT       DEFAULT NULL,
  msg_id                 wa_agents.T_NO_WS_STR
                                      NOT NULL, -- '^wamid\.[A-Za-z0-9+/=]+$'
  msg_status             wa_agents.T_ENQUEUED_MESSAGE_STATUS
                                      NOT NULL DEFAULT 'pending',
  ingested_at            TIMESTAMPTZ  DEFAULT NULL,
  response_due_at        TIMESTAMPTZ  DEFAULT NULL,
  attempts               INT          NOT NULL DEFAULT 0,
  available_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),
  
  CONSTRAINT api_to_case_handler_queue_route_by_phone_number_fkey
    FOREIGN KEY (route_by_phone_number)
    REFERENCES wa_agents.case_handler_routes_by_phone_number(id)
    ON UPDATE CASCADE
    ON DELETE SET NULL,
  
  CONSTRAINT api_to_case_handler_queue_route_by_contact_fkey
    FOREIGN KEY (route_by_contact)
    REFERENCES wa_agents.case_handler_routes_by_contact(id)
    ON UPDATE CASCADE
    ON DELETE SET NULL,
  
  CONSTRAINT api_to_case_handler_queue_msg_id_fkey
    FOREIGN KEY (msg_id)
    REFERENCES wa_agents.api_inbound_messages(msg_id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_to_case_handler_queue_msg_id_unique
    UNIQUE (msg_id),
  
  CONSTRAINT api_to_case_handler_queue_attempts_nonnegative
    CHECK ( attempts >= 0 )

);

CREATE INDEX IF NOT EXISTS api_to_case_handler_queue_status_idx
  ON wa_agents.api_to_case_handler_queue (
    msg_status,
    created_at,
    id
  );

CREATE INDEX IF NOT EXISTS api_to_case_handler_queue_response_idx
  ON wa_agents.api_to_case_handler_queue ( created_at, id)
  WHERE response_due_at IS NOT NULL;

IF enable_rls THEN
  ALTER TABLE wa_agents.api_to_case_handler_queue
  ENABLE ROW LEVEL SECURITY;
END IF;


/*
  =========================================================================================
  CASE HANDLER
  
  NOTE: The regex next to each column indicates the usual/expected format
  =========================================================================================
*/

-- CONTACT LEASES

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_contact_leases (
  
  contact       BIGINT      NOT NULL,
  owner_token   UUID        NOT NULL,
  acquired_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  heartbeat_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at    TIMESTAMPTZ NOT NULL DEFAULT now() + INTERVAL '90 seconds',
  
  CONSTRAINT case_handler_contact_leases_pkey
    PRIMARY KEY (contact),
  
  CONSTRAINT case_handler_contact_leases_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_contact_leases_expiry_check
    CHECK ( expires_at > heartbeat_at )

);

CREATE INDEX IF NOT EXISTS case_handler_contact_leases_expiry_idx
  ON wa_agents.case_handler_contact_leases (expires_at);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_contact_leases
  ENABLE ROW LEVEL SECURITY;
END IF;

-- BURST SCORES

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_contact_burst_scores (

  contact            BIGINT           PRIMARY KEY,
  score              DOUBLE PRECISION NOT NULL DEFAULT 0,
  last_queue_row     BIGINT           NOT NULL,
  last_received_at   TIMESTAMPTZ      NOT NULL,
  updated_at         TIMESTAMPTZ      NOT NULL DEFAULT now(),

  CONSTRAINT case_handler_contact_burst_scores_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_contact_burst_scores_queue_fkey
    FOREIGN KEY (last_queue_row)
    REFERENCES wa_agents.api_to_case_handler_queue(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_contact_burst_scores_range
    CHECK ( score BETWEEN 0 AND 10 )

);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_contact_burst_scores
  ENABLE ROW LEVEL SECURITY;
END IF;

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_contact_burst_score_histories (

  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  contact            BIGINT           NOT NULL,
  queue_row          BIGINT           NOT NULL UNIQUE,
  received_at        TIMESTAMPTZ      NOT NULL,
  score_before       DOUBLE PRECISION NOT NULL,
  decayed_points     DOUBLE PRECISION NOT NULL,
  increment          SMALLINT         NOT NULL,
  score              DOUBLE PRECISION NOT NULL,
  response_delay     DOUBLE PRECISION NOT NULL,
  created_at         TIMESTAMPTZ      NOT NULL DEFAULT now(),

  CONSTRAINT case_handler_contact_burst_score_histories_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_contact_burst_score_histories_queue_fkey
    FOREIGN KEY (queue_row)
    REFERENCES wa_agents.api_to_case_handler_queue(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_contact_burst_score_histories_values
    CHECK (
      ( score_before BETWEEN 0 AND 10                  ) AND
      ( decayed_points BETWEEN 0 AND score_before      ) AND
      ( increment IN ( 0, 1 )                          ) AND
      ( score BETWEEN 0 AND 10                         ) AND
      ( response_delay > 0                             ) AND
      ( response_delay < 'Infinity'::DOUBLE PRECISION  )
    )

);

CREATE INDEX IF NOT EXISTS case_handler_contact_burst_score_histories_time_idx
  ON wa_agents.case_handler_contact_burst_score_histories ( contact, received_at, id);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_contact_burst_score_histories
  ENABLE ROW LEVEL SECURITY;
END IF;

-- INVOCATIONS

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_invocations (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  handler_key   wa_agents.T_NO_WS_STR NOT NULL

);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_invocations
  ENABLE ROW LEVEL SECURITY;
END IF;

-- CASE MANIFESTS

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_case_manifests (
  
  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at      TIMESTAMPTZ DEFAULT NULL,
  
  /*
  DESIGN NOTES:
  - Route columns match `api_to_case_handler_queue`.
    A contact route trumps the phone-number route only while its row exists.
  */
  
  route_by_phone_number BIGINT                DEFAULT NULL,
  route_by_contact      BIGINT                DEFAULT NULL,
  contact               BIGINT                NOT NULL,
  invocation            BIGINT                DEFAULT NULL,
  case_index            INT                   NOT NULL,
  next_message_index    INT                   NOT NULL DEFAULT 1,
  is_open               BOOLEAN               NOT NULL DEFAULT TRUE,
  machine_state         wa_agents.T_NO_WS_STR DEFAULT NULL,
  silenced_until        TIMESTAMPTZ           DEFAULT NULL,
  
  CONSTRAINT case_handler_case_manifests_route_by_phone_number_fkey
    FOREIGN KEY (route_by_phone_number)
    REFERENCES wa_agents.case_handler_routes_by_phone_number(id)
    ON UPDATE CASCADE
    ON DELETE SET NULL,
  
  CONSTRAINT case_handler_case_manifests_route_by_contact_fkey
    FOREIGN KEY (route_by_contact)
    REFERENCES wa_agents.case_handler_routes_by_contact(id)
    ON UPDATE CASCADE
    ON DELETE SET NULL,
  
  CONSTRAINT case_handler_case_manifests_contact_fkey
    FOREIGN KEY (contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_case_manifests_invocation_fkey
    FOREIGN KEY (invocation)
    REFERENCES wa_agents.case_handler_invocations(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_case_manifests_invocation_unique
    UNIQUE (invocation),
  
  CONSTRAINT case_handler_case_manifests_invocation_shape
    CHECK (
      ( invocation IS NULL ) OR (
        ( case_index = 1                ) AND
        ( route_by_phone_number IS NULL ) AND
        ( route_by_contact IS NULL      ) AND
        ( silenced_until IS NULL        )
      )
    ),
  
  CONSTRAINT case_handler_case_manifests_case_index_positive
    CHECK ( case_index >= 1 ),
  
  CONSTRAINT case_handler_case_manifests_next_message_index_positive
    CHECK ( next_message_index >= 1 )

);

CREATE INDEX IF NOT EXISTS case_handler_case_manifests_contact_idx
  ON wa_agents.case_handler_case_manifests (contact);

CREATE UNIQUE INDEX IF NOT EXISTS case_handler_case_manifests_contact_case_index_unique
  ON wa_agents.case_handler_case_manifests ( contact, case_index)
  WHERE invocation IS NULL;

CREATE UNIQUE INDEX IF NOT EXISTS case_handler_case_manifests_contact_open_idx
  ON wa_agents.case_handler_case_manifests (contact)
  WHERE is_open AND invocation IS NULL;

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_case_manifests
  ENABLE ROW LEVEL SECURITY;
END IF;

-- MESSAGES

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_messages (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  ts            TIMESTAMPTZ           NOT NULL DEFAULT now(),
  case_id       BIGINT                NOT NULL,
  message_index INT                   NOT NULL,
  basemodel     wa_agents.T_NO_WS_STR NOT NULL,
  origin        wa_agents.T_NO_WS_STR DEFAULT NULL,
  data          JSONB                 NOT NULL,
  
  CONSTRAINT case_handler_messages_case_id_fkey
    FOREIGN KEY (case_id)
    REFERENCES wa_agents.case_handler_case_manifests(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_messages_case_message_index_unique
    UNIQUE ( case_id, message_index),
  
  CONSTRAINT case_handler_messages_message_index_positive
    CHECK ( message_index >= 1 ),
  
  CONSTRAINT case_handler_messages_data_object
    CHECK ( jsonb_typeof(data) = 'object' )

);

CREATE UNIQUE INDEX IF NOT EXISTS case_handler_messages_case_id_id_idx
  ON wa_agents.case_handler_messages (
    case_id,
    id
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_messages
  ENABLE ROW LEVEL SECURITY;
END IF;

-- OPENROUTER USAGE

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_openrouter_usage (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  case_message       BIGINT                 NOT NULL,
  model              wa_agents.T_NO_WS_STR  DEFAULT NULL,
  prompt_tokens      INTEGER                NOT NULL,
  completion_tokens  INTEGER                NOT NULL,
  total_tokens       INTEGER                NOT NULL,
  cost               NUMERIC                DEFAULT NULL,
  usage              JSONB                  NOT NULL,
  
  CONSTRAINT case_handler_openrouter_usage_case_message_fkey
    FOREIGN KEY (case_message)
    REFERENCES wa_agents.case_handler_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_openrouter_usage_case_message_unique
    UNIQUE (case_message),
  
  CONSTRAINT case_handler_openrouter_usage_prompt_tokens_nonnegative
    CHECK ( prompt_tokens >= 0 ),
  
  CONSTRAINT case_handler_openrouter_usage_completion_tokens_nonnegative
    CHECK ( completion_tokens >= 0 ),
  
  CONSTRAINT case_handler_openrouter_usage_total_tokens_nonnegative
    CHECK ( total_tokens >= 0 ),
  
  CONSTRAINT case_handler_openrouter_usage_cost_nonnegative
    CHECK (
      ( cost IS NULL ) OR
      ( cost >= 0    )
    ),
  
  CONSTRAINT case_handler_openrouter_usage_object
    CHECK ( jsonb_typeof(usage) = 'object' )

);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_openrouter_usage
  ENABLE ROW LEVEL SECURITY;
END IF;

-- STATE HISTORIES

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_state_histories (

  id              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

  case_manifest   BIGINT                NOT NULL,
  case_message    BIGINT                DEFAULT NULL,
  machine_state   wa_agents.T_NO_WS_STR DEFAULT NULL,

  CONSTRAINT case_handler_state_histories_case_manifest_fkey
    FOREIGN KEY (case_manifest)
    REFERENCES wa_agents.case_handler_case_manifests(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_state_histories_case_message_fkey
    FOREIGN KEY ( case_manifest, case_message)
    REFERENCES wa_agents.case_handler_messages( case_id, id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_state_histories_snapshot_unique
    UNIQUE NULLS NOT DISTINCT (
      case_manifest,
      case_message
    )

);

CREATE INDEX IF NOT EXISTS case_handler_state_histories_case_timeline_idx
  ON wa_agents.case_handler_state_histories (
    case_manifest,
    id
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_state_histories
  ENABLE ROW LEVEL SECURITY;
END IF;

-- WHATSAPP MESSAGE IDS

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_to_api_bridge (
  
  id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at  TIMESTAMPTZ NOT NULL   DEFAULT now(),
  
  case_handler_msg_id   BIGINT NOT NULL,
  api_inbound_msg_id    BIGINT DEFAULT NULL,
  api_outbound_msg_id   BIGINT DEFAULT NULL,
  
  CONSTRAINT case_handler_to_api_bridge_case_handler_msg_id_fkey
    FOREIGN KEY (case_handler_msg_id)
    REFERENCES wa_agents.case_handler_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_to_api_bridge_api_inbound_msg_id_fkey
    FOREIGN KEY (api_inbound_msg_id)
    REFERENCES wa_agents.api_inbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_to_api_bridge_api_outbound_msg_id_fkey
    FOREIGN KEY (api_outbound_msg_id)
    REFERENCES wa_agents.api_outbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  /*
  DESIGN NOTES:
  - Here we don't add a unique constraint for `case_handler_msg_id` intentionally.
    The reason is that LLM responses may exceed the Whatspp text message max length,
    resulting in message chunking, i.e., some single case handler messages
    may be sent using more than one outbound WhatsApp messages.
  - On the contrary, inbound API messages map to at most one case handler message,
    so we add a unique index on case handler messages of inbound API messages.
  */
  
  CONSTRAINT case_handler_to_api_bridge_api_inbound_msg_id_unique
    UNIQUE (api_inbound_msg_id),
  
  CONSTRAINT case_handler_to_api_bridge_api_outbound_msg_id_unique
    UNIQUE (api_outbound_msg_id),
  
  CONSTRAINT case_handler_to_api_bridge_inbound_xor_outbound
    CHECK (
      ( api_inbound_msg_id IS NOT NULL ) <> ( api_outbound_msg_id IS NOT NULL )
    )

);

CREATE UNIQUE INDEX IF NOT EXISTS case_handler_to_api_bridge_inbound_uniqueness_idx
  ON wa_agents.case_handler_to_api_bridge (case_handler_msg_id)
  WHERE ( api_inbound_msg_id IS NOT NULL );

CREATE INDEX IF NOT EXISTS case_handler_to_api_bridge_case_handler_msg_id_idx
  ON wa_agents.case_handler_to_api_bridge (case_handler_msg_id);

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_to_api_bridge
  ENABLE ROW LEVEL SECURITY;
END IF;

-- NOTIFICATIONS

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_notifications (

  id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at  TIMESTAMPTZ DEFAULT NULL,

  /*
  Handler-defined key, for example 'vipresa.quote_approval'.
  */
  notification_key  wa_agents.T_NO_WS_STR NOT NULL,

  case_manifest     BIGINT NOT NULL,
  case_message      BIGINT DEFAULT NULL,

  subject_contact   BIGINT NOT NULL,
  recipient_contact BIGINT NOT NULL,

  outbound_msg_id   BIGINT NOT NULL,
  inbound_msg_id    BIGINT DEFAULT NULL,

  CONSTRAINT case_handler_notifications_case_manifest_fkey
    FOREIGN KEY (case_manifest)
    REFERENCES wa_agents.case_handler_case_manifests(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_notifications_case_message_fkey
    FOREIGN KEY ( case_manifest, case_message)
    REFERENCES wa_agents.case_handler_messages( case_id, id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_notifications_subject_contact_fkey
    FOREIGN KEY (subject_contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_notifications_recipient_contact_fkey
    FOREIGN KEY (recipient_contact)
    REFERENCES wa_agents.api_contacts(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_notifications_outbound_msg_id_fkey
    FOREIGN KEY (outbound_msg_id)
    REFERENCES wa_agents.api_outbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_notifications_inbound_msg_id_fkey
    FOREIGN KEY (inbound_msg_id)
    REFERENCES wa_agents.api_inbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE SET NULL,

  CONSTRAINT case_handler_notifications_outbound_msg_id_unique
    UNIQUE (outbound_msg_id),

  CONSTRAINT case_handler_notifications_inbound_msg_id_unique
    UNIQUE (inbound_msg_id)

);

CREATE INDEX IF NOT EXISTS case_handler_notifications_open_recipient_idx
  ON wa_agents.case_handler_notifications (
    recipient_contact,
    notification_key
  )
  WHERE ( resolved_at IS NULL );

CREATE INDEX IF NOT EXISTS case_handler_notifications_case_timeline_idx
  ON wa_agents.case_handler_notifications (
    case_manifest,
    id
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_notifications
  ENABLE ROW LEVEL SECURITY;
END IF;

-- AGENT CONTEXTS

CREATE TABLE IF NOT EXISTS wa_agents.case_handler_agent_contexts (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at    TIMESTAMPTZ           NOT NULL DEFAULT now(),
  
  agent_name    wa_agents.T_NO_WS_STR NOT NULL,
  context_index INT                   NOT NULL,
  case_manifest BIGINT                NOT NULL,
  case_message  BIGINT                DEFAULT NULL,
  
  CONSTRAINT case_handler_agent_contexts_context_index_nonnegative
    CHECK ( context_index >= 0 ),

  CONSTRAINT case_handler_agent_contexts_case_manifest_fkey
    FOREIGN KEY (case_manifest)
    REFERENCES wa_agents.case_handler_case_manifests(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT case_handler_agent_contexts_case_message_fkey
    FOREIGN KEY ( case_manifest, case_message)
    REFERENCES wa_agents.case_handler_messages( case_id, id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,

  CONSTRAINT case_handler_agent_contexts_membership_unique
    UNIQUE NULLS NOT DISTINCT (
      agent_name,
      context_index,
      case_manifest,
      case_message
    )

);

CREATE INDEX IF NOT EXISTS case_handler_agent_contexts_current_idx
  ON wa_agents.case_handler_agent_contexts (
    case_manifest,
    agent_name,
    context_index DESC,
    id
  );

CREATE INDEX IF NOT EXISTS case_handler_agent_contexts_message_idx
  ON wa_agents.case_handler_agent_contexts (
    case_manifest,
    case_message
  )
  WHERE ( case_message IS NOT NULL );

IF enable_rls THEN
  ALTER TABLE wa_agents.case_handler_agent_contexts
  ENABLE ROW LEVEL SECURITY;
END IF;


/*
  =========================================================================================
  WHATSAPP FLOWS
  
  NOTE: The regex next to each column indicates the usual/expected format
  =========================================================================================
*/

-- WABA ENCRYPTION KEYS

CREATE TABLE IF NOT EXISTS wa_agents.api_flow_encryption_keys (
  
  id                      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
  
  business                BIGINT                NOT NULL,
  public_key              TEXT                  NOT NULL,
  public_key_fingerprint  wa_agents.T_NO_WS_STR NOT NULL, -- '^[A-Fa-f0-9]{64}$'
  private_key_encrypted   BYTEA                 NOT NULL,
  
  CONSTRAINT api_flow_encryption_keys_business_fkey
    FOREIGN KEY (business)
    REFERENCES wa_agents.api_businesses(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_encryption_keys_business_unique
    UNIQUE (business),
  
  CONSTRAINT api_flow_encryption_keys_public_key_fingerprint_unique
    UNIQUE (public_key_fingerprint)

);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_flow_encryption_keys
  ENABLE ROW LEVEL SECURITY;
END IF;

-- FLOW DEFINITIONS

CREATE TABLE IF NOT EXISTS wa_agents.api_flows (
  
  id                BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at        TIMESTAMPTZ            NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ            NOT NULL DEFAULT now(),
  
  flow_waba         BIGINT                            NOT NULL,
  flow_key          wa_agents.T_NO_WS_STR             NOT NULL,
  flow_id           wa_agents.T_NO_WS_STR             NOT NULL, -- '^[0-9]+$'
  flow_name         wa_agents.T_NO_WS_STR             NOT NULL,
  handler_key       wa_agents.T_NO_WS_STR             NOT NULL,
  flow_status       wa_agents.T_WHATSAPP_FLOW_STATUS  NOT NULL DEFAULT 'DRAFT',
  flow_json_version wa_agents.T_NO_WS_STR             NOT NULL DEFAULT '7.1',
  data_api_version  wa_agents.T_NO_WS_STR             NOT NULL DEFAULT '3.0',
  endpoint_uri      TEXT                              DEFAULT NULL,
  is_active         BOOLEAN                           NOT NULL DEFAULT TRUE,
  
  CONSTRAINT api_flows_flow_waba_fkey
    FOREIGN KEY (flow_waba)
    REFERENCES wa_agents.api_flow_encryption_keys(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flows_flow_id_unique
    UNIQUE (flow_id)

);

CREATE UNIQUE INDEX IF NOT EXISTS api_flows_waba_key_active_idx
  ON wa_agents.api_flows (
    flow_waba,
    flow_key
  )
  WHERE is_active;

CREATE INDEX IF NOT EXISTS api_flows_handler_key_idx
  ON wa_agents.api_flows (handler_key);

IF enable_rls THEN
  ALTER TABLE wa_agents.api_flows
  ENABLE ROW LEVEL SECURITY;
END IF;

-- FLOW SESSIONS

CREATE TABLE IF NOT EXISTS wa_agents.api_flow_sessions (
  
  id                    BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at            TIMESTAMPTZ NOT NULL,
  activated_at          TIMESTAMPTZ DEFAULT NULL,
  completed_at          TIMESTAMPTZ DEFAULT NULL,
  
  flow                  BIGINT      NOT NULL,
  phone_number          BIGINT      NOT NULL,
  contact               BIGINT      NOT NULL,
  case_handler_message  BIGINT      DEFAULT NULL,
  outbound_message      BIGINT      DEFAULT NULL,
  completion_message    BIGINT      DEFAULT NULL,
  flow_token_encrypted  BYTEA       NOT NULL,
  flow_token_hash       wa_agents.T_NO_WS_STR
                                    NOT NULL,
  session_state         JSONB       DEFAULT NULL,
  completion_data       JSONB       DEFAULT NULL,
  session_status        wa_agents.T_WHATSAPP_FLOW_SESSION_STATUS
                                    NOT NULL DEFAULT 'created',
  last_error            JSONB       DEFAULT NULL,
  
  CONSTRAINT api_flow_sessions_flow_fkey
    FOREIGN KEY (flow)
    REFERENCES wa_agents.api_flows(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_sessions_phone_number_fkey
    FOREIGN KEY (phone_number)
    REFERENCES wa_agents.api_phone_numbers(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_sessions_contact_fkey
    FOREIGN KEY ( phone_number, contact)
    REFERENCES wa_agents.api_contacts( phone_number, id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_sessions_case_handler_message_fkey
    FOREIGN KEY (case_handler_message)
    REFERENCES wa_agents.case_handler_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_sessions_outbound_message_fkey
    FOREIGN KEY (outbound_message)
    REFERENCES wa_agents.api_outbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_sessions_completion_message_fkey
    FOREIGN KEY (completion_message)
    REFERENCES wa_agents.api_inbound_messages(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_sessions_flow_token_hash_unique
    UNIQUE (flow_token_hash),
  
  CONSTRAINT api_flow_sessions_expiry_check
    CHECK ( expires_at > created_at )

);

CREATE INDEX IF NOT EXISTS api_flow_sessions_contact_status_idx
  ON wa_agents.api_flow_sessions (
    contact,
    session_status,
    created_at DESC,
    id
  );

CREATE INDEX IF NOT EXISTS api_flow_sessions_expiry_idx
  ON wa_agents.api_flow_sessions (expires_at)
  WHERE session_status IN ( 'created', 'sent', 'active');

IF enable_rls THEN
  ALTER TABLE wa_agents.api_flow_sessions
  ENABLE ROW LEVEL SECURITY;
END IF;

-- FLOW DATA EXCHANGES

CREATE TABLE IF NOT EXISTS wa_agents.api_flow_data_exchanges (
  
  id                  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  created_at          TIMESTAMPTZ           NOT NULL DEFAULT now(),
  completed_at        TIMESTAMPTZ           DEFAULT NULL,
  
  flow_waba           BIGINT                NOT NULL,
  session             BIGINT                DEFAULT NULL,
  request_hash        wa_agents.T_NO_WS_STR NOT NULL,
  request_action      wa_agents.T_NO_WS_STR NOT NULL,
  request_screen      wa_agents.T_NO_WS_STR DEFAULT NULL,
  request_data        JSONB                 NOT NULL,
  response_data       JSONB                 DEFAULT NULL,
  exchange_status     wa_agents.T_WHATSAPP_FLOW_EXCHANGE_STATUS
                                            NOT NULL DEFAULT 'processing',
  http_status         SMALLINT              DEFAULT NULL,
  latency_ms          INT                   DEFAULT NULL,
  error_code          wa_agents.T_NO_WS_STR DEFAULT NULL,
  error_message       TEXT                  DEFAULT NULL,
  
  CONSTRAINT api_flow_data_exchanges_flow_waba_fkey
    FOREIGN KEY (flow_waba)
    REFERENCES wa_agents.api_flow_encryption_keys(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_data_exchanges_session_fkey
    FOREIGN KEY (session)
    REFERENCES wa_agents.api_flow_sessions(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_data_exchanges_latency_nonnegative
    CHECK ( ( latency_ms IS NULL ) OR ( latency_ms >= 0 ) )

);

CREATE UNIQUE INDEX IF NOT EXISTS api_flow_data_exchanges_session_request_idx
  ON wa_agents.api_flow_data_exchanges (
    session,
    request_hash
  )
  WHERE ( session IS NOT NULL );

CREATE INDEX IF NOT EXISTS api_flow_data_exchanges_waba_time_idx
  ON wa_agents.api_flow_data_exchanges (
    flow_waba,
    created_at DESC,
    id
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_flow_data_exchanges
  ENABLE ROW LEVEL SECURITY;
END IF;

-- FLOW WEBHOOK EVENTS

CREATE TABLE IF NOT EXISTS wa_agents.api_flow_events (
  
  id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  received_at   TIMESTAMPTZ           NOT NULL DEFAULT now(),
  event_at      TIMESTAMPTZ           DEFAULT NULL,
  
  payload       BIGINT                NOT NULL,
  flow_waba     BIGINT                DEFAULT NULL,
  flow_id       wa_agents.T_NO_WS_STR DEFAULT NULL, -- '^[0-9]+$'
  event_type    wa_agents.T_NO_WS_STR NOT NULL,
  event_data    JSONB                 NOT NULL,
  
  CONSTRAINT api_flow_events_payload_fkey
    FOREIGN KEY (payload)
    REFERENCES wa_agents.api_inbound_payloads(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE,
  
  CONSTRAINT api_flow_events_flow_waba_fkey
    FOREIGN KEY (flow_waba)
    REFERENCES wa_agents.api_flow_encryption_keys(id)
    ON UPDATE CASCADE
    ON DELETE CASCADE

);

CREATE INDEX IF NOT EXISTS api_flow_events_flow_time_idx
  ON wa_agents.api_flow_events (
    flow_id,
    received_at DESC,
    id
  );

IF enable_rls THEN
  ALTER TABLE wa_agents.api_flow_events
  ENABLE ROW LEVEL SECURITY;
END IF;

END;
$ddl$;
