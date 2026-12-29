# Database Specs

|     |     |
| --- | --- |
| **Provider** | PostgreSQL 15+ (including Supabase) |
| **SQL Flavor** | PostgreSQL |
| **Application Schema** | `wa_agents` |
| **Canonical DDL** | [`abc_DDL.sql`](abc_DDL.sql) |

# Introduction

This document describes the database objects declared by `abc_DDL.sql`.
The schema stores WhatsApp Business identities, contacts, webhook data, messages, Embedded
Signup state, case-handler routing and persistence, and WhatsApp Flow state.

All package-owned tables live in the `wa_agents` schema.
The DDL enables row-level security only when its `enable_rls` boolean is true; it does not create RLS policies.
False preserves existing RLS settings.
The package accesses these tables through PostgreSQL rather than PostgREST; with RLS enabled, runtime access needs policies or appropriate bypass/ownership.

Custom domains, enums, and encryption helper functions are explicitly qualified under `wa_agents`.
The installed `pgcrypto` extension can remain in its existing schema.
An incremental migration preserves the shared public domain and public encryption functions for other schemas that use them.

# Schema Objects

## Extension and Functions

| OBJECT | PURPOSE |
| ------ | ------- |
| `pgcrypto` | Supplies the PGP symmetric-encryption primitives used by the helper functions. |
| `wa_agents.encrypt_text(data, key)` | Encrypts text with AES-256 and returns `BYTEA`. |
| `wa_agents.decrypt_text(data, key)` | Decrypts the corresponding `BYTEA` and returns text. |

## Encrypted Columns and `ENCRYPTION_KEY`

`ENCRYPTION_KEY` is the shared application secret for column encryption in this project's database.
The storage adapters in [`supabase.py`](../supabase.py) pass it as `secret_key` to SQL, which calls `wa_agents.encrypt_text()` or `wa_agents.decrypt_text()`.
These helpers use `pgcrypto` PGP symmetric encryption with AES-256; encryption happens in PostgreSQL.
The secret is shared across the project's WABAs, while each WABA has its own Flow RSA key pair.

All tables below belong to `wa_agents`, and all listed columns are `BYTEA` encrypted directly with this database secret.

| TABLE                      | COLUMN                  | PROTECTED VALUE / SCOPE | WRITE QUERIES |
| -------------------------- | ----------------------- | ----------------------- | ------------- |
| `api_embedded_signup_data` | `business_token`        | Embedded Signup access token for one WABA. | [`upsert_waba.sql`](upsert_waba.sql) |
| `api_flow_encryption_keys` | `private_key_encrypted` | RSA private key for one WABA; its public key and fingerprint remain unencrypted. | [`upsert_flow_waba.sql`](upsert_flow_waba.sql) |
| `api_flow_sessions`        | `flow_token_encrypted`  | Opaque launch token for one contact's Flow session. | [`create_flow_session.sql`](create_flow_session.sql) |
| `encryption_key_check`     | `marker_encrypted`     | Fixed verification marker for the database key. | [`maintenance.py`](../maintenance.py) |

Embedded Signup administration functions `async_upsert_waba()` and `async_get_waba_token()` accept an explicit `secret_key` rather than loading the environment variable themselves.
Their caller must supply the same secret that the messaging adapters load from `ENCRYPTION_KEY`.

The normal read queries decrypt the business token, WABA private key, and session launch token.
Flow application state, completion payloads, and endpoint request/response bodies are `JSONB`.
Database readers with ordinary table access can query that interaction data without `ENCRYPTION_KEY`.
Copies of `flow_token` inside those JSON documents are readable with the row; the dedicated `flow_token_encrypted` column stays ciphertext.
Hashes, routing fields, statuses, and other metadata remain separately queryable.

### Relationship to Flow Endpoint Encryption

The endpoint implementation in [`flows.py`](../flows.py) uses three distinct keys:

1. **Database secret (`ENCRYPTION_KEY`):** encrypts the columns listed above: Embedded Signup business tokens, WABA RSA private keys, and Flow launch tokens.
2. **WABA RSA key pair:** the public key protects the ephemeral AES key carried in `encrypted_aes_key`; the worker uses the corresponding private key to recover that AES key.
3. **Ephemeral AES key:** decrypts the endpoint's `encrypted_flow_data` using AES-GCM and encrypts the response for that exchange.

For an incoming exchange, the worker first loads the WABA private key using `ENCRYPTION_KEY`, then recovers the ephemeral AES key and decrypts the request.
It stores the resulting request JSON and the logical response as `JSONB`.
That stored JSON is independent of the WABA RSA pair and the ephemeral AES key.
Transport encryption of the endpoint is unchanged.

The worker and provisioning CLI need `ENCRYPTION_KEY` to read and write private keys and launch tokens.
Persisting a Flow completion does not.
Changing the environment variable alone does not re-encrypt existing ciphertext; rotating this secret requires re-encrypting the remaining encrypted columns and coordinating the processes that use them.
Replacing a WABA RSA key pair is a separate operation and does not rotate the database secret.

### Key Verification and Maintenance History

[`maintenance.py`](../maintenance.py) provides `init-key-check`, `check-key`, `rotate-key`, and `migrate` commands.
See the [maintenance instructions](../../README.md#database-maintenance) for setup, execution, exit statuses, and deployment coordination.

`wa_agents.encryption_key_check` has `id SMALLINT PRIMARY KEY CHECK (id = 1)` and `marker_encrypted BYTEA NOT NULL`.
The primary key and check constraint permit at most one row; an empty table means the marker is uninitialized.
Initialization first verifies every existing encrypted business token, WABA private key, and Flow launch token with the supplied key.
On a database without encrypted values, it establishes that key for subsequent checks.
The marker plaintext is exactly `key-check:if-you-can-read-this-then-your-key-is-correct`.
An existing marker is never replaced by initialization.
Rotation replaces its ciphertext atomically with the three application columns.
The table has no foreign keys and belongs to dependency level zero.

`wa_agents.migrations` has `id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY`, `created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()`, `filename TEXT NOT NULL UNIQUE`, and nullable `sql TEXT DEFAULT NULL`.
Each database maintains its own history, independently of the other installations.
Tracked migrations acquire the shared advisory lock, skip an already-recorded filename, and insert their filename after their body succeeds, all inside one `DO` block.
The bootstrap migration creates this table before checking its own filename.
The SQL file owns duplicate detection and success recording in both execution modes.
The timestamp records the history insertion, just before commit.
Pure SQL execution leaves `sql` null.
The optional Python runner fills that column with the exact UTF-8 file text, including comments and line endings, in the same transaction as executing the SQL file.
It rejects a missing filename record or conflicting non-null contents, rather than inserting a history row itself.
Running it after SQL-only execution attaches the supplied contents without reapplying the migration or changing its original timestamp.
Filename-only records do not verify historical file contents; applied files must remain unchanged.
Recording starts with `2026-12-22_01_maintenance_tables.sql`; earlier files remain unchanged and are not replayed or backfilled into the history table.
The table has no foreign keys and belongs to dependency level zero.
Both maintenance tables follow the DDL's `enable_rls` setting and have no runtime RLS policies.
Use a maintenance role with full row access and restrict direct writes to these tables to trusted administrators.

## Domain and Enum Types

| TYPE | ALLOWED VALUES OR RULE |
| ---- | ---------------------- |
| `T_NO_WS_STR` | Non-empty `VARCHAR` containing no whitespace (`^\S+$`). |
| `T_WHATSAPP_MESSAGE` | `text`, `interactive`, `button`, `template`, `image`, `video`, `audio`, `document`, `sticker`, `reaction`, `contacts`, `location`, `media_placeholder`, `revoke`, `errors`, `unsupported` |
| `T_WHATSAPP_STATUS` | `delivered`, `failed`, `played`, `read`, `sent` |
| `T_WHATSAPP_CONNECTION_STATUS` | `pending`, `connected`, `attention_needed`, `disconnected` |
| `T_WHATSAPP_SIGNUP_SESSION_STATUS` | `pending`, `completed`, `failed`, `cancelled`, `expired` |
| `T_WHATSAPP_APP_DATA_SYNC_TYPE` | `smb_app_state_sync`, `history` |
| `T_WHATSAPP_APP_DATA_SYNC_STATUS` | `eligible`, `requesting`, `accepted`, `receiving`, `completed`, `declined`, `failed` |
| `T_ENQUEUED_MESSAGE_STATUS` | `done`, `error`, `ignored`, `pending`, `processing` |
| `T_WHATSAPP_FLOW_STATUS` | `DRAFT`, `PUBLISHED`, `DEPRECATED`, `BLOCKED`, `THROTTLED` |
| `T_WHATSAPP_FLOW_SESSION_STATUS` | `created`, `sent`, `active`, `completed`, `failed`, `expired`, `superseded` |
| `T_WHATSAPP_FLOW_EXCHANGE_STATUS` | `processing`, `succeeded`, `failed` |
| `T_WHATSAPP_REGISTRATION_STATUS` | `pending`, `active`, `retired` |

# Table Aliases

Use the aliases below when a query needs to qualify columns. They are unique within
this schema and stay between two and four characters when practical.

| TABLE | ALIAS |
| ----- | ----- |
| `wa_agents.api_businesses` | `wab` |
| `wa_agents.api_phone_numbers` | `wapn` |
| `wa_agents.api_contacts` | `wac` |
| `wa_agents.api_contact_profiles` | `wacp` |
| `wa_agents.api_embedded_signup_data` | `waesd` |
| `wa_agents.api_embedded_signup_sessions` | `wess` |
| `wa_agents.api_embedded_signup_syncs` | `waessy` |
| `wa_agents.api_smb_app_contacts` | `wasac` |
| `wa_agents.api_inbound_payloads` | `waip` |
| `wa_agents.api_history_chunks` | `wahc` |
| `wa_agents.api_inbound_messages` | `waim` |
| `wa_agents.api_outbound_messages` | `waom` |
| `wa_agents.api_media` | `wam` |
| `wa_agents.api_statuses` | `was` |
| `wa_agents.api_worker_configurations` | `awc` |
| `wa_agents.case_handler_configurations` | `chc` |
| `wa_agents.case_handler_routes` | `chr` |
| `wa_agents.api_to_case_handler_queue` | `chq` |
| `wa_agents.case_handler_contact_leases` | `chl` |
| `wa_agents.case_handler_case_manifests` | `chm` |
| `wa_agents.case_handler_messages` | `cmsg` |
| `wa_agents.case_handler_openrouter_usage` | `chou` |
| `wa_agents.case_handler_state_histories` | `csh` |
| `wa_agents.case_handler_to_api_bridge` | `cab` |
| `wa_agents.case_handler_notifications` | `chn` |
| `wa_agents.case_handler_agent_contexts` | `cac` |
| `wa_agents.api_flow_encryption_keys` | `wafk` |
| `wa_agents.api_flows` | `waf` |
| `wa_agents.api_flow_sessions` | `wafs` |
| `wa_agents.api_flow_data_exchanges` | `wafe` |
| `wa_agents.api_flow_events` | `wafv` |

# Table Overview

| TABLE | PURPOSE |
| ----- | ------- |
| `api_businesses` | WhatsApp Business Accounts (WABAs). |
| `api_phone_numbers` | Business phone numbers and their WhatsApp metadata. |
| `api_contacts` | Contacts scoped to a business phone number, identified by a WhatsApp ID or Business App user ID. |
| `api_contact_profiles` | Time-varying names and usernames observed for contacts. |
| `api_embedded_signup_data` | Current encrypted business token and connection/subscription state for a WABA. |
| `api_embedded_signup_sessions` | Expiring Embedded Signup attempts and their returned event/application data. |
| `api_embedded_signup_syncs` | Per-phone-number SMB app-state and message-history synchronization state. |
| `api_smb_app_contacts` | Contact data synchronized from the WhatsApp Business App. |
| `api_inbound_payloads` | Deduplicated raw webhook change payloads and validation results. |
| `api_history_chunks` | Progress and errors for individual history payload chunks. |
| `api_inbound_messages` | Normalized inbound customer messages, message echoes, and history messages. |
| `api_outbound_messages` | Messages sent by the chatbot through the WhatsApp API. |
| `api_media` | Object-storage metadata for one inbound or outbound message. |
| `api_statuses` | Delivery/read/failure status events for WhatsApp message IDs. |
| `api_worker_configurations` | Poll intervals and retry budget for one API worker, keyed by server name. |
| `case_handler_configurations` | Handler profile: key, stale-case hours, burst timing, optional silence timeout, and Flow session duration. |
| `case_handler_routes` | Business-phone defaults and contact-specific routes to a handler configuration. |
| `api_to_case_handler_queue` | Durable queue of inbound messages awaiting case-handler processing. |
| `case_handler_contact_leases` | Expiring ownership leases that serialize work per contact. |
| `case_handler_case_manifests` | Numbered cases, open/closed state, current FSM state, and silence deadline. |
| `case_handler_messages` | Ordered, typed messages persisted within a case. |
| `case_handler_openrouter_usage` | Token counts and cost for one persisted OpenRouter assistant response. |
| `case_handler_state_histories` | Append-only FSM snapshots for case creation and persisted messages. |
| `case_handler_to_api_bridge` | Mapping between case-handler messages and inbound/outbound API messages. |
| `case_handler_notifications` | Outbound handoff from a case to another contact, and the reply that closes it. |
| `case_handler_agent_contexts` | Ordered membership of case messages in named agent contexts. |
| `api_flow_encryption_keys` | One public/encrypted-private RSA key pair per WABA. |
| `api_flows` | Registered WhatsApp Flow definitions and handler routing. |
| `api_flow_sessions` | Expiring single-contact Flow launch sessions, plaintext state, and completion JSON. |
| `api_flow_data_exchanges` | Plaintext endpoint request/response audits and idempotency records. |
| `api_flow_events` | Flow lifecycle, health, and error webhook events. |

# Table Dependency Levels

**Definition of Dependency Level**

> A level 0 table has no foreign-key dependencies. A table at level `k` has a longest foreign-key dependency path of `k` edges to a level 0 table.

Nullable foreign keys still contribute to dependency depth. The levels therefore
describe a valid dependency order, not which relationships must be populated for
every row.

| LEVEL | TABLES |
| ----- | ------ |
| **0** | `api_businesses` <br> `api_worker_configurations` <br> `case_handler_configurations` |
| **1** | `api_embedded_signup_data` <br> `api_embedded_signup_sessions` <br> `api_flow_encryption_keys` <br> `api_phone_numbers` |
| **2** | `api_contacts` <br> `api_embedded_signup_syncs` <br> `api_flows` |
| **3** | `api_contact_profiles` <br> `api_inbound_payloads` <br> `api_outbound_messages` <br> `api_smb_app_contacts` <br> `case_handler_contact_leases` <br> `case_handler_routes` |
| **4** | `api_flow_events` <br> `api_history_chunks` <br> `api_statuses` <br> `case_handler_case_manifests` |
| **5** | `api_inbound_messages` <br> `case_handler_messages` |
| **6** | `api_flow_sessions` <br> `api_media` <br> `api_to_case_handler_queue` <br> `case_handler_agent_contexts` <br> `case_handler_notifications` <br> `case_handler_openrouter_usage` <br> `case_handler_state_histories` <br> `case_handler_to_api_bridge` |
| **7** | `api_flow_data_exchanges` |

# References and Foreign Keys

All foreign keys use `ON UPDATE CASCADE`. Unless noted otherwise, deletion of the
parent cascades to the child. The two route references use `ON DELETE SET NULL` so
deleting a route does not discard queued work or existing case manifests. Embedded
Signup sessions also retain their audit record and set `business` to `NULL` when the
referenced business is deleted.

## Level 0

### Table `api_businesses`

**OUTGOING REFERENCES:** None.

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_businesses.id` | `api_phone_numbers.business` |
| `api_businesses.id` | `api_embedded_signup_data.business` |
| `api_businesses.id` | `api_embedded_signup_sessions.business` (`ON DELETE SET NULL`) |
| `api_businesses.id` | `api_flow_encryption_keys.business` |

### Table `api_worker_configurations`

**OUTGOING REFERENCES:** None.

**INCOMING REFERENCES:** None.

**NOTES:**
* Key `server_name` is unique.
* A worker looks up its poll intervals and `max_retries` by that name at startup.
* Value `max_retries` is a nonnegative integer counting retries after the initial attempt, separately for ingestion and response.
  * Its default is 4; 0 disables retries.
  * When the row is absent, the worker uses its default poll intervals and the queue defaults to 4 retries.

### Table `case_handler_configurations`

**OUTGOING REFERENCES:** None.

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_configurations.id` | `case_handler_routes.handler_config` |

`handler_key` is unique.
Flow definitions store their own application-level `handler_key` without a foreign key to this table.
Session creation uses that key to read the optional positive `flow_expiration` interval, falling back to 24 hours when the configuration row or duration is absent.
Configuration changes apply only to new sessions; existing `api_flow_sessions.expires_at` values are preserved.

## Level 1

### Table `api_embedded_signup_data`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_embedded_signup_data.business` | `api_businesses.id` |

**INCOMING REFERENCES:** None.

### Table `api_embedded_signup_sessions`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_embedded_signup_sessions.business` | `api_businesses.id` (`ON DELETE SET NULL`) |

**INCOMING REFERENCES:** None.

### Table `api_flow_encryption_keys`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flow_encryption_keys.business` | `api_businesses.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flow_encryption_keys.id` | `api_flows.flow_waba` |
| `api_flow_encryption_keys.id` | `api_flow_data_exchanges.flow_waba` |
| `api_flow_encryption_keys.id` | `api_flow_events.flow_waba` |

### Table `api_phone_numbers`

`phone_number_id` is unique and its WABA/display-number identity is immutable in
application upserts.
`registration_status` uses `T_WHATSAPP_REGISTRATION_STATUS`: `pending` (default), `active`, or `retired`.
A partial unique index permits at most one active registration per display number, while retaining previous registrations and their contact history.
Only trusted provisioning activates a registration; webhook ingestion never does.

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_phone_numbers.business` | `api_businesses.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_phone_numbers.id` | `api_contacts.phone_number` |
| `api_phone_numbers.id` | `api_embedded_signup_syncs.phone_number` |
| `api_phone_numbers.id` | `case_handler_routes.phone_number` |
| `api_phone_numbers.id` | `api_flow_sessions.phone_number` |

## Level 2

### Table `api_contacts`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_contacts.phone_number` | `api_phone_numbers.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_contacts.id` | `api_contact_profiles.contact` |
| `api_contacts.id` | `api_smb_app_contacts.contact` |
| `api_contacts.id` | `api_inbound_payloads.contact` |
| `api_contacts.id` | `api_inbound_messages.contact` |
| `api_contacts.id` | `api_outbound_messages.contact` |
| `api_contacts.(phone_number, id)` | `case_handler_routes.(phone_number, contact)` |
| `api_contacts.id` | `case_handler_contact_leases.contact` |
| `api_contacts.id` | `case_handler_case_manifests.contact` |
| `api_contacts.id` | `case_handler_notifications.subject_contact` |
| `api_contacts.id` | `case_handler_notifications.recipient_contact` |
| `api_contacts.(phone_number, id)` | `api_flow_sessions.(phone_number, contact)` |

### Table `api_embedded_signup_syncs`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_embedded_signup_syncs.phone_number` | `api_phone_numbers.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_embedded_signup_syncs.id` | `api_history_chunks.sync` |

### Table `api_flows`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flows.flow_waba` | `api_flow_encryption_keys.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flows.id` | `api_flow_sessions.flow` |

## Level 3

### Table `api_contact_profiles`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_contact_profiles.contact` | `api_contacts.id` |

**INCOMING REFERENCES:** None.

### Table `api_inbound_payloads`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_inbound_payloads.contact` | `api_contacts.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_inbound_payloads.id` | `api_history_chunks.payload` |
| `api_inbound_payloads.id` | `api_inbound_messages.payload` |
| `api_inbound_payloads.id` | `api_statuses.payload` |
| `api_inbound_payloads.id` | `api_flow_events.payload` |

### Table `api_outbound_messages`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_outbound_messages.contact` | `api_contacts.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_outbound_messages.id` | `api_media.outbound_msg_id` |
| `api_outbound_messages.id` | `case_handler_to_api_bridge.api_outbound_msg_id` |
| `api_outbound_messages.id` | `case_handler_notifications.outbound_msg_id` |
| `api_outbound_messages.id` | `api_flow_sessions.outbound_message` |

### Table `api_smb_app_contacts`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_smb_app_contacts.contact` | `api_contacts.id` |

**INCOMING REFERENCES:** None.

### Table `case_handler_contact_leases`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_contact_leases.contact` | `api_contacts.id` |

**INCOMING REFERENCES:** None.

### Table `case_handler_routes`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_routes.phone_number` | `api_phone_numbers.id` |
| `case_handler_routes.(phone_number, contact)` | `api_contacts.(phone_number, id)` |
| `case_handler_routes.handler_config` | `case_handler_configurations.id` |

The composite contact reference is nullable: `contact = NULL` denotes a phone-number
default route, while a non-null contact selects a contact-specific route.

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_routes.id` | `api_to_case_handler_queue.handler_id` (`ON DELETE SET NULL`) |
| `case_handler_routes.id` | `case_handler_case_manifests.handler_id` (`ON DELETE SET NULL`) |

## Level 4

### Table `api_flow_events`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flow_events.payload` | `api_inbound_payloads.id` |
| `api_flow_events.flow_waba` | `api_flow_encryption_keys.id` |

**INCOMING REFERENCES:** None.

### Table `api_history_chunks`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_history_chunks.sync` | `api_embedded_signup_syncs.id` |
| `api_history_chunks.payload` | `api_inbound_payloads.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_history_chunks.id` | `api_inbound_messages.history_chunk` |

### Table `api_statuses`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_statuses.payload` | `api_inbound_payloads.id` |

**INCOMING REFERENCES:** None.

`api_statuses.msg_id` intentionally has no foreign key. It may identify either an
outbound message or an inbound message echo, and a status can arrive before the echo
payload that would provide the matching inbound row.

### Table `case_handler_case_manifests`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_case_manifests.handler_id` | `case_handler_routes.id` (`ON DELETE SET NULL`) |
| `case_handler_case_manifests.contact` | `api_contacts.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_case_manifests.id` | `case_handler_messages.case_id` |
| `case_handler_case_manifests.id` | `case_handler_state_histories.case_manifest` |
| `case_handler_case_manifests.id` | `case_handler_agent_contexts.case_manifest` |
| `case_handler_case_manifests.id` | `case_handler_notifications.case_manifest` |

## Level 5

### Table `api_inbound_messages`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_inbound_messages.payload` | `api_inbound_payloads.id` |
| `api_inbound_messages.contact` | `api_contacts.id` |
| `api_inbound_messages.history_chunk` | `api_history_chunks.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_inbound_messages.id` | `api_media.inbound_msg_id` |
| `api_inbound_messages.msg_id` | `api_to_case_handler_queue.msg_id` |
| `api_inbound_messages.id` | `case_handler_to_api_bridge.api_inbound_msg_id` |
| `api_inbound_messages.id` | `case_handler_notifications.inbound_msg_id` (`ON DELETE SET NULL`) |
| `api_inbound_messages.id` | `api_flow_sessions.completion_message` |

### Table `case_handler_messages`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_messages.case_id` | `case_handler_case_manifests.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_messages.(case_id, id)` | `case_handler_state_histories.(case_manifest, case_message)` |
| `case_handler_messages.id` | `case_handler_to_api_bridge.case_handler_msg_id` |
| `case_handler_messages.id` | `case_handler_openrouter_usage.case_message` |
| `case_handler_messages.(case_id, id)` | `case_handler_agent_contexts.(case_manifest, case_message)` |
| `case_handler_messages.(case_id, id)` | `case_handler_notifications.(case_manifest, case_message)` |
| `case_handler_messages.id` | `api_flow_sessions.case_handler_message` |

## Level 6

### Table `case_handler_openrouter_usage`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_openrouter_usage.case_message` | `case_handler_messages.id` |

**INCOMING REFERENCES:** None.

One row per persisted assistant message that carried an OpenRouter `usage` object.
`cost` is US dollars, stored as `NUMERIC` so fractions of a penny stay exact.
`usage` keeps the full object, including details the scalar columns do not.

### Table `api_flow_sessions`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flow_sessions.flow` | `api_flows.id` |
| `api_flow_sessions.phone_number` | `api_phone_numbers.id` |
| `api_flow_sessions.(phone_number, contact)` | `api_contacts.(phone_number, id)` |
| `api_flow_sessions.case_handler_message` | `case_handler_messages.id` |
| `api_flow_sessions.outbound_message` | `api_outbound_messages.id` |
| `api_flow_sessions.completion_message` | `api_inbound_messages.id` |

**INCOMING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flow_sessions.id` | `api_flow_data_exchanges.session` |

### Table `api_media`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_media.inbound_msg_id` | `api_inbound_messages.id` |
| `api_media.outbound_msg_id` | `api_outbound_messages.id` |

Exactly one of the two message references must be non-null.

**INCOMING REFERENCES:** None.

### Table `api_to_case_handler_queue`

**NOTES:**
* Column `ingested_at` records successful handler ingestion; `response_due_at` retains an unsent delayed reply across worker replacement.
* Successful ingestion commits both together with case/context changes and supersedes the previous contact deadline.
* Column `attempts` counts claims/attempts, limited per phase to `api_worker_configurations.max_retries + 1` (five by default); `available_at` schedules retry eligibility.
* The existing `msg_status` values distinguish pending, processing, done ingestion, and errors; a done row with a non-null response deadline still has response work outstanding.
* Unrouted active-registration messages remain pending for worker-side routing.

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_to_case_handler_queue.route_by_phone_number` | `case_handler_routes_by_phone_number.id` (`ON DELETE SET NULL`) |
| `api_to_case_handler_queue.route_by_contact` | `case_handler_routes_by_contact.id` (`ON DELETE SET NULL`) |
| `api_to_case_handler_queue.msg_id` | `api_inbound_messages.msg_id` |

**INCOMING REFERENCES:** None.

### Table `case_handler_agent_contexts`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_agent_contexts.case_manifest` | `case_handler_case_manifests.id` |
| `case_handler_agent_contexts.(case_manifest, case_message)` | `case_handler_messages.(case_id, id)` |

**INCOMING REFERENCES:** None.

### Table `case_handler_state_histories`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_state_histories.case_manifest` | `case_handler_case_manifests.id` |
| `case_handler_state_histories.(case_manifest, case_message)` | `case_handler_messages.(case_id, id)` |

**INCOMING REFERENCES:** None.

### Table `case_handler_to_api_bridge`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_to_api_bridge.case_handler_msg_id` | `case_handler_messages.id` |
| `case_handler_to_api_bridge.api_inbound_msg_id` | `api_inbound_messages.id` |
| `case_handler_to_api_bridge.api_outbound_msg_id` | `api_outbound_messages.id` |

Exactly one API message reference must be non-null. An inbound API message maps to at
most one case-handler message. One case-handler message may map to multiple outbound
API messages when a long response is split into WhatsApp-sized chunks.

**INCOMING REFERENCES:** None.

### Table `case_handler_notifications`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `case_handler_notifications.case_manifest` | `case_handler_case_manifests.id` |
| `case_handler_notifications.(case_manifest, case_message)` | `case_handler_messages.(case_id, id)` |
| `case_handler_notifications.subject_contact` | `api_contacts.id` |
| `case_handler_notifications.recipient_contact` | `api_contacts.id` |
| `case_handler_notifications.outbound_msg_id` | `api_outbound_messages.id` |
| `case_handler_notifications.inbound_msg_id` | `api_inbound_messages.id` (`ON DELETE SET NULL`) |

`outbound_msg_id` is unique, so one sent WhatsApp message closes at most one
notification. `inbound_msg_id` is unique and stays null until a reply resolves the row.

**INCOMING REFERENCES:** None.

## Level 7

### Table `api_flow_data_exchanges`

**OUTGOING REFERENCES:**

| COLUMN | REFERENCE |
| ------ | --------- |
| `api_flow_data_exchanges.flow_waba` | `api_flow_encryption_keys.id` |
| `api_flow_data_exchanges.session` | `api_flow_sessions.id` |

**INCOMING REFERENCES:** None.

# Key Integrity Rules

## Identity and Uniqueness

- WABA IDs, display phone numbers, phone-number IDs, webhook payload hashes,
  WhatsApp message IDs, signup states, sync request IDs, Flow IDs, Flow-token hashes,
  and Flow public-key fingerprints are globally unique in their respective tables.
- A contact's `wa_id` and `user_id` are unique within a business phone number. At
  least one identifier must be present.
- Contact profiles use `UNIQUE NULLS NOT DISTINCT` across contact, name, and username,
  so repeated observations of the same nullable profile tuple are not duplicated.
- There is at most one signup sync of each type per phone number, one Embedded Signup
  data row per WABA, and one Flow encryption-key row per WABA.
- History chunks are unique by payload and zero-based history index.
- Each inbound or outbound API message has at most one media row, and each inbound
  message has at most one queue row.
- Handler routes use `UNIQUE NULLS NOT DISTINCT (phone_number, contact)`. This permits
  one default route and one route per contact for each phone number.
- Case indices and message indices are one-based and unique within their parent. A
  partial unique index permits only one open case per contact.
- State-history snapshots are unique by case and nullable case message. This allows
  one initial snapshot without a message and one snapshot per persisted message.
- Agent-context membership is unique by agent, context index, case, and nullable case
  message.
- An active Flow key is unique within a WABA. Inactive historical definitions may
  reuse the same key.
- Flow endpoint requests are unique by `(session, request_hash)` when a session is
  resolved, enabling retry replay without duplicating work.

## Validation Checks

- JSON metadata/application-data objects and agent/case message objects must have the
  expected JSON object shape; history-chunk errors must be a JSON array.
- A validated inbound payload cannot retain validation errors.
- Completed Embedded Signup sessions must reference a business, a session is pending
  if and only if `finished_at` is null, and all signup/Flow expirations must be after
  creation.
- An Embedded Signup subscription marked active must have `subscribed_at` populated.
- History chunk indices and orders are nonnegative, phases are `0..2`, progress is
  `0..100`, and a chunk records complete progress coordinates, errors, or both.
- A history context is allowed only when its inbound message belongs to a history
  chunk.
- Media size and Flow exchange latency cannot be negative.
- Case and message indices begin at 1; agent context indices begin at 0.
- Contact leases must expire after their latest heartbeat, and handler silence
  timeouts must be positive.

# Indexes and Access Paths

In addition to primary-key and unique-constraint indexes, the DDL provides explicit
indexes for these access patterns:

- contact profile timelines;
- pending/expired signup sessions and recent sessions per business;
- signup syncs by status and update time;
- inbound payload receipt time, contact, and invalid payloads with errors;
- history synchronization progress;
- inbound messages by payload, contact timeline, and history chunk;
- outbound messages by contact and status events by payload or WhatsApp message ID;
- routes by handler configuration and queued jobs by handler/status/creation order;
- expired contact leases and open/current cases by contact;
- case-message composite references and state-history timelines;
- inbound bridge uniqueness and all bridge rows for a case-handler message;
- current agent context and context membership by message;
- active Flow definitions by WABA/key and definitions by handler key;
- Flow sessions by contact/status and unexpired-work scans;
- Flow exchanges by WABA timeline; and
- Flow events by Flow ID timeline.

# Design and Normalization Notes

The schema is predominantly normalized: WABAs own phone numbers, phone numbers own
contacts, webhook payloads are separated from normalized messages/statuses, and case
messages are separated from their API transport mappings. The following deliberate
choices are important when querying or evolving the schema:

- `api_statuses.msg_id` is deliberately polymorphic and unreferenced because it may
  identify an outbound message or an inbound echo, including an echo not yet stored.
- `case_handler_configurations.handler_key` and `api_flows.handler_key` are
  application-level keys rather than database foreign keys. Routes reference a
  configuration row. Workers claim only handler keys in their local registry.
- Queue rows and case manifests retain work when a route is deleted by setting their
  nullable route ID to `NULL`; the application then uses its configured fallback.
- `case_handler_case_manifests.machine_state` caches the current FSM state, while
  `case_handler_state_histories` preserves the append-only snapshot timeline.
- `case_handler_case_manifests.next_message_index` is a counter used to allocate
  ordered case-message positions; it is intentionally stored rather than derived.
- `case_handler_to_api_bridge` supports one-to-many outbound chunking but restricts
  each inbound API message to a single case-handler message.
- Flow launch tokens and WABA private keys are `BYTEA` encrypted with `ENCRYPTION_KEY`.
  Session application state, completion payloads, and endpoint request/response bodies are `JSONB` so analysis can read them under ordinary database access control.
  Launch-token hashes and public metadata remain separately queryable.
