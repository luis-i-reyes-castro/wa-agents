# Cleanup and decommissioning

Manual database cleanup and decommissioning SQL, moved unchanged from `.scripts/danger_zone/`.
For routine contact cleanup that preserves configuration, use the [maintenance API](maintenance_admin.md), [contact reset](../wa_agents/sql/reset_contact.sql), or [phone-number reset](../wa_agents/sql/reset_phone_number.sql).

## Clean slate

Formerly `clean_slate.sql`.
This truncates the listed tables, restarts their identity sequences, and cascades to referencing tables while retaining table definitions.
It removes configuration as well as conversation data, including Flow keys and definitions; see [recovery after a full clean slate](flow_lessons_learned.md#recover-after-a-full-clean-slate).
SQL:
```sql
-- WARNING:
-- This truncates all wa-agents tables in the configured Supabase database.
-- Run manually only when you intentionally want to reset the database.

TRUNCATE TABLE
  wa_agents.api_flow_data_exchanges,
  wa_agents.api_flow_sessions,
  wa_agents.api_flow_events,
  wa_agents.api_media,
  wa_agents.case_handler_openrouter_usage,
  wa_agents.case_handler_agent_contexts,
  wa_agents.case_handler_state_histories,
  wa_agents.case_handler_to_api_bridge,
  wa_agents.case_handler_notifications,
  wa_agents.case_handler_contact_burst_score_histories,
  wa_agents.case_handler_contact_burst_scores,
  wa_agents.api_to_case_handler_queue,
  wa_agents.case_handler_messages,
  wa_agents.api_history_chunks,
  wa_agents.api_statuses,
  wa_agents.api_inbound_messages,
  wa_agents.api_outbound_messages,
  wa_agents.case_handler_case_manifests,
  wa_agents.case_handler_contact_leases,
  wa_agents.api_inbound_payloads,
  wa_agents.api_contact_profiles,
  wa_agents.api_smb_app_contacts,
  wa_agents.api_embedded_signup_syncs,
  wa_agents.api_contacts,
  wa_agents.api_flows,
  wa_agents.api_flow_encryption_keys,
  wa_agents.api_phone_numbers,
  wa_agents.case_handler_routes_by_contact,
  wa_agents.case_handler_routes_by_phone_number,
  wa_agents.case_handler_configurations,
  wa_agents.api_worker_configurations,
  wa_agents.api_embedded_signup_sessions,
  wa_agents.api_embedded_signup_data,
  wa_agents.api_businesses
RESTART IDENTITY
CASCADE;
```

## Decommissioning

Formerly `nuclear_option.sql`.
This drops the listed tables with cascading dependencies, then drops the listed domain and enum types.
The domain and type names are unqualified in the original SQL, so their target schema depends on the active `search_path`.
This block retains the original explicit object lists; it does not drop the entire `wa_agents` schema.
SQL:
```sql
-- WARNING:
-- This deletes all wa-agents tables from the configured Supabase database.
-- Run manually only when you intentionally want to drop all tables.

DROP TABLE IF EXISTS
  wa_agents.api_flow_data_exchanges,
  wa_agents.api_flow_sessions,
  wa_agents.api_flow_events,
  wa_agents.api_media,
  wa_agents.case_handler_openrouter_usage,
  wa_agents.case_handler_agent_contexts,
  wa_agents.case_handler_state_histories,
  wa_agents.case_handler_to_api_bridge,
  wa_agents.case_handler_notifications,
  wa_agents.case_handler_contact_burst_score_histories,
  wa_agents.case_handler_contact_burst_scores,
  wa_agents.api_to_case_handler_queue,
  wa_agents.case_handler_messages,
  wa_agents.api_history_chunks,
  wa_agents.api_statuses,
  wa_agents.api_inbound_messages,
  wa_agents.api_outbound_messages,
  wa_agents.case_handler_case_manifests,
  wa_agents.case_handler_contact_leases,
  wa_agents.api_inbound_payloads,
  wa_agents.api_contact_profiles,
  wa_agents.api_smb_app_contacts,
  wa_agents.api_embedded_signup_syncs,
  wa_agents.api_contacts,
  wa_agents.api_flows,
  wa_agents.api_flow_encryption_keys,
  wa_agents.api_phone_numbers,
  wa_agents.case_handler_routes_by_contact,
  wa_agents.case_handler_routes_by_phone_number,
  wa_agents.case_handler_configurations,
  wa_agents.api_worker_configurations,
  wa_agents.api_embedded_signup_sessions,
  wa_agents.api_embedded_signup_data,
  wa_agents.api_businesses
CASCADE;

-- Drop DOMAIN types
DROP DOMAIN IF EXISTS T_NO_WS_STR CASCADE;

-- Drop ENUM types
DROP TYPE IF EXISTS T_WHATSAPP_MESSAGE CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_STATUS CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_CONNECTION_STATUS CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_SIGNUP_SESSION_STATUS CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_APP_DATA_SYNC_TYPE CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_APP_DATA_SYNC_STATUS CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_FLOW_STATUS CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_FLOW_SESSION_STATUS CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_FLOW_EXCHANGE_STATUS CASCADE;
DROP TYPE IF EXISTS T_WHATSAPP_REGISTRATION_STATUS CASCADE;
DROP TYPE IF EXISTS T_ENQUEUED_MESSAGE_STATUS CASCADE;
```
