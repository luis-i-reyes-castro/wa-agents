import re

from pathlib import Path


SQL_DIR = Path(__file__).parents[1] / "wa_agents" / "sql"


def _query( filename : str) -> str :
    
    return " ".join(( SQL_DIR / filename ).read_text(encoding = "utf-8").split())


DDL = _query("abc_DDL.sql")

QUERY_FILES = tuple(
    path
    for path in SQL_DIR.glob("*.sql")
    if path.name not in { "DDL.sql", "abc_DDL.sql", "nuclear_option.sql" }
)


def test_query_parameter_blocks_match_placeholders() -> None :
    for path in QUERY_FILES :
        sql          = path.read_text(encoding = "utf-8")
        placeholders = set(re.findall( r"@([A-Za-z_]\w*)", sql))
        declared     = set(re.findall( r"^  -- ([A-Za-z_]\w*)\s+:", sql, re.M))
        
        assert placeholders == declared, path.name


def test_query_scripts_do_not_reference_legacy_tables() -> None :
    legacy_tables = {
        "wa_cases",
        "wa_incoming_queue",
        "wa_messages",
        "wa_operators",
        "wa_users",
        "wa_webhook_messages",
        "wa_webhook_payloads",
        "wa_webhook_statuses",
    }
    query_sql = "\n".join(
        _query(path.name)
        for path in QUERY_FILES
    )
    
    assert not ( legacy_tables & set(re.findall( r"\bwa_[a-z_]+\b", query_sql)) )


def test_flow_encryption_key_table_has_explicit_name() -> None :
    query_sql = "\n".join(
        _query(path.name)
        for path in QUERY_FILES
    )

    assert "wa_agents.api_flow_encryption_keys" in DDL
    assert "wa_api_flow_wabas" not in DDL + query_sql


def test_media_uses_object_key() -> None :
    insert_media = _query("insert_media.sql")
    
    assert "object_key" in DDL
    assert "object_key" in insert_media
    assert not re.search( r"\bprefix\b", DDL)


def test_raw_payload_audit_contract() -> None :
    insert_payload = _query("insert_inbound_payload.sql")
    
    assert "data_raw JSONB" in DDL
    assert "errors JSONB" in DDL
    assert "api_inbound_payloads_validation_errors_idx" in DDL
    assert "ALTER TABLE wa_agents.api_inbound_payloads" in DDL
    assert "data_raw" in insert_payload
    assert "data_hash" in insert_payload
    assert ( SQL_DIR / "get_inbound_payload_by_hash.sql").is_file()


def test_payload_validation_result_has_explicit_updates() -> None :
    valid   = _query("mark_inbound_payload_valid.sql")
    invalid = _query("mark_inbound_payload_invalid.sql")
    
    assert "validated = TRUE" in valid
    assert "errors = NULL" in valid
    assert "validated = FALSE" in invalid
    assert "errors = @errors" in invalid


def test_payload_metadata_updates_raw_payload() -> None :
    metadata = _query("update_inbound_payload_metadata.sql")

    assert "payload_id" in metadata
    assert "payload_hash" not in metadata
    assert "wa_agents.api_inbound_payloads" in metadata
    assert "item_index" in metadata
    assert "change_index" in metadata
    assert not re.search( r"\b(item_idx|change_idx)\b", DDL + metadata)


def test_blocking_flow_session_uses_message_receipt_interval() -> None :
    query = _query("get_blocking_flow_session.sql")

    assert "message.id = @inbound_message" in query
    assert "session.contact = @contact" in query
    assert "session.created_at <= payload.received_at" in query
    assert "payload.received_at < CASE" in query
    assert "session.session_status = 'completed'" in query
    assert "session.completed_at" in query
    assert "session.session_status IN ( 'failed', 'superseded')" in query
    assert "session.updated_at" in query
    assert "ELSE session.expires_at" in query


def test_business_identity_and_profile_refresh_are_idempotent() -> None :
    business = _query("upsert_business.sql")
    profile  = _query("upsert_contact_profile.sql")

    assert "INSERT INTO wa_agents.api_businesses AS bus" in business
    assert "ON CONFLICT (waba_id)" in business
    assert "ON CONFLICT (phone_number_id)" in business
    assert "num.business = EXCLUDED.business" in business
    assert "num.display_phone_number = EXCLUDED.display_phone_number" in business
    assert "last_seen_at = now()" in business

    assert profile.index("WITH CTE_updated AS ( UPDATE") < profile.index(
        "CTE_inserted AS ( INSERT"
    )
    assert "IS NOT DISTINCT FROM (@profile_username)" in profile
    assert "WHERE NOT EXISTS ( SELECT 1 FROM CTE_updated )" in profile
    assert "ON CONFLICT ON CONSTRAINT api_contact_profile_unique" in profile


def test_contact_lease_defaults_to_ninety_seconds() -> None :
    acquire = _query("acquire_contact_lease.sql")
    renew   = _query("renew_contact_lease.sql")
    
    assert "INTERVAL '90 seconds'" in DDL
    assert "INTERVAL '90 seconds'" in acquire
    assert "INTERVAL '90 seconds'" in renew
    assert "owner_token = @owner_token" in renew


def test_queue_claim_acquires_contact_lease_atomically() -> None :
    claim = _query("claim_next_case_handler_message.sql")

    assert "INSERT INTO wa_agents.case_handler_contact_leases" in claim
    assert "FOR UPDATE OF que, num SKIP LOCKED" in claim
    assert "@owner_token" in claim
    assert "COALESCE( cfg.handler_key, fbk.handler_key )" in claim
    assert "= ANY( @handler_keys )" in claim
    assert "msg_status = 'processing'" in claim


def test_contact_queue_claim_reuses_active_lease_and_preserves_fifo() -> None :
    claim = _query("claim_next_case_handler_message_for_contact.sql")

    assert "lea.contact = @contact" in claim
    assert "lea.owner_token = @owner_token" in claim
    assert "lea.expires_at > now()" in claim
    assert "que.id > @after_row_id" in claim
    assert "ORDER BY que.created_at ASC, que.id ASC LIMIT 1" in claim
    assert "FOR UPDATE OF que, num SKIP LOCKED" in claim
    assert claim.index("LIMIT 1") < claim.index(
        "can.handler_key = ANY( @handler_keys)"
    )
    assert claim.index(
        "COALESCE( cfg.handler_key, fbk.handler_key) IS NOT NULL"
    ) < claim.index("LIMIT 1")
    assert "heartbeat_at = now()" in claim
    assert "expires_at = now() + INTERVAL '90 seconds'" in claim
    assert "msg_status = 'processing'" in claim


def test_queue_claim_returns_handler_configuration() -> None :
    claim = _query("claim_next_case_handler_message.sql")

    assert "CREATE TABLE IF NOT EXISTS wa_agents.case_handler_configurations" in DDL
    assert "UNIQUE ( handler_key )" in DDL
    assert "case_stale_hours SMALLINT NOT NULL" in DDL
    assert "response_delay_seconds INTEGER NOT NULL" in DDL
    assert "max_response_delay_seconds INTEGER NOT NULL" in DDL
    assert "burst_decay_minutes SMALLINT NOT NULL" in DDL
    assert "silence_timeout_minutes SMALLINT DEFAULT NULL" in DDL
    assert "max_response_delay_seconds >= response_delay_seconds" in DDL
    assert "wa_agents.case_handler_configurations" in claim
    assert "cfg.silence_timeout_minutes" in claim
    assert "cfg.response_delay_seconds" in claim
    assert "cfg.max_response_delay_seconds" in claim
    assert "cfg.burst_decay_minutes" in claim
    assert "cfg.case_stale_hours" in claim


def test_pending_echo_query_is_contact_scoped_and_newer_than_job() -> None :
    sql = _query("has_pending_message_echo.sql")

    assert "msg.contact = @contact" in sql
    assert "msg.is_echo" in sql
    assert "que.id > @after_row_id" in sql
    assert "que.msg_status = 'pending'" in sql


def test_queue_route_is_resolved_and_persisted_at_enqueue() -> None :
    enqueue = _query("enqueue_case_handler_message.sql")

    assert "wa_agents.case_handler_routes_by_phone_number" in DDL
    assert "wa_agents.case_handler_routes_by_contact" in DDL
    assert "case_handler_routes_by_phone_number_phone_number_fkey" in DDL
    assert "case_handler_routes_by_contact_contact_fkey" in DDL
    assert "handler_url wa_agents.T_NO_WS_STR DEFAULT NULL" in DDL
    assert "ON DELETE SET NULL" in DDL
    assert (
        "INSERT INTO wa_agents.api_to_case_handler_queue "
        "( msg_id, route_by_phone_number, route_by_contact, msg_status )"
    ) in enqueue
    assert "LEFT JOIN wa_agents.case_handler_routes_by_contact AS ctc" in enqueue
    assert "LEFT JOIN wa_agents.case_handler_routes_by_phone_number AS phn" in enqueue
    assert "phn.id, ctc.id" in enqueue
    assert "num.registration_status = 'active'" in enqueue


def test_history_chunks_and_messages_preserve_import_context() -> None :
    chunk   = _query("insert_history_chunk.sql")
    message = _query("insert_inbound_message.sql")

    assert "wa_agents.api_embedded_signup_syncs" in chunk
    assert "ON CONFLICT ( phone_number, sync_type)" in chunk
    assert "ON CONFLICT ( payload, history_index)" in chunk
    assert "history_chunk BIGINT" in DDL
    assert "history_context JSONB" in DDL
    assert "history_chunk" in message
    assert "history_context" in message
    assert "msg.msg_type = 'media_placeholder'" in message
    assert "'errors'" in DDL.partition("CREATE TYPE wa_agents.T_WHATSAPP_STATUS")[0]


def test_smb_app_contacts_update_existing_contact_and_sync_rows() -> None :
    upsert   = _query("upsert_smb_app_contact.sql")
    complete = _query("complete_smb_app_contact_sync.sql")

    assert "wa_agents.api_smb_app_contacts" in DDL + upsert
    assert "ON CONFLICT (contact)" in upsert
    assert "smb.changed_at <= EXCLUDED.changed_at" in upsert
    assert "'smb_app_state_sync'" in upsert + complete
    assert ")::wa_agents.T_WHATSAPP_APP_DATA_SYNC_STATUS" in upsert
    assert "sync_status = 'completed'" in complete


def test_case_manifests_are_bound_to_route_ids() -> None :
    insert_manifest = _query("insert_case_manifest.sql")

    assert re.search( r"route_by_phone_number\s+BIGINT\s+DEFAULT NULL", DDL)
    assert re.search( r"route_by_contact\s+BIGINT\s+DEFAULT NULL", DDL)
    assert "@route_by_phone_number" in insert_manifest
    assert "@route_by_contact" in insert_manifest


def test_case_and_message_indices_are_one_based_and_scoped() -> None :
    insert_manifest = _query("insert_case_manifest.sql")
    insert_message  = _query("insert_case_handler_message.sql")
    get_messages    = _query("get_case_handler_messages.sql")

    assert "case_index INT NOT NULL" in DDL
    assert "next_message_index INT NOT NULL DEFAULT 1" in DDL
    assert "message_index INT NOT NULL" in DDL
    assert (
        "CREATE UNIQUE INDEX IF NOT EXISTS "
        "case_handler_case_manifests_contact_case_index_unique "
        "ON wa_agents.case_handler_case_manifests ( contact, case_index) "
        "WHERE invocation IS NULL"
    ) in DDL
    assert "UNIQUE ( case_id, message_index)" in DDL
    assert "CHECK ( case_index >= 1 )" in DDL
    assert "CHECK ( next_message_index >= 1 )" in DDL
    assert "CHECK ( message_index >= 1 )" in DDL
    assert "COALESCE( max(cas.case_index) + 1, 1 )" in insert_manifest
    assert "next_message_index = next_message_index + 1" in insert_message
    assert "next_message_index - 1 AS message_index" in insert_message
    assert "msg.message_index ASC" in get_messages


def test_case_handler_message_can_map_to_multiple_api_messages() -> None :
    assert "case_handler_to_api_bridge_case_handler_msg_id_unique" not in DDL
    assert "case_handler_to_api_bridge_case_handler_msg_id_idx" in DDL
    assert "case_handler_to_api_bridge_api_inbound_msg_id_unique" in DDL
    assert "case_handler_to_api_bridge_api_outbound_msg_id_unique" in DDL


def test_case_message_insert_persists_machine_state_atomically() -> None :
    sql = _query("insert_case_handler_message.sql")
    
    assert "INSERT INTO wa_agents.case_handler_messages" in sql
    assert "UPDATE wa_agents.case_handler_case_manifests" in sql
    assert "machine_state = @machine_state" in sql
    assert "silenced_until = @silenced_until" in sql


def test_case_manifest_round_trips_silence_deadline() -> None :
    manifest_queries = [
        _query(name)
        for name in (
            "get_case_manifest.sql",
            "get_open_case_manifest.sql",
            "insert_case_manifest.sql",
            "update_case_manifest.sql",
        )
    ]

    assert "silenced_until TIMESTAMPTZ DEFAULT NULL" in DDL
    assert all( "silenced_until" in sql for sql in manifest_queries)


def test_case_handler_state_history_schema_contract() -> None :
    assert "CREATE TABLE IF NOT EXISTS wa_agents.case_handler_state_histories" in DDL
    assert "case_manifest BIGINT NOT NULL" in DDL
    assert "case_message BIGINT DEFAULT NULL" in DDL
    assert "machine_state wa_agents.T_NO_WS_STR DEFAULT NULL" in DDL
    assert "case_handler_state_histories_case_manifest_fkey" in DDL
    assert "case_handler_state_histories_case_message_fkey" in DDL
    assert "case_handler_state_histories_snapshot_unique" in DDL
    assert "UNIQUE NULLS NOT DISTINCT" in DDL
    assert "case_handler_state_histories_case_timeline_idx" in DDL
    assert "ALTER TABLE wa_agents.case_handler_state_histories" in DDL


def test_case_creation_persists_initial_state_history() -> None :
    sql = _query("insert_case_manifest.sql")

    assert "INSERT INTO wa_agents.case_handler_state_histories" in sql
    assert "NULL::BIGINT" in sql
    assert "manifest.machine_state" in sql
    assert "CTE_initial_state AS" in sql


def test_case_message_insert_persists_state_history() -> None :
    sql = _query("insert_case_handler_message.sql")

    assert "INSERT INTO wa_agents.case_handler_state_histories" in sql
    assert "message.id" in sql
    assert "manifest.machine_state" in sql
    assert "CTE_state_history AS" in sql
    assert "msg.id = history.case_message" in sql


def test_agent_contexts_are_append_only_generations() -> None :
    get_contexts    = _query("get_agent_contexts.sql")
    insert_manifest = _query("insert_case_manifest.sql")
    insert_message  = _query("insert_case_handler_message.sql")

    assert "context_index INT" in DDL
    assert "case_message BIGINT DEFAULT NULL" in DDL
    assert "UNIQUE NULLS NOT DISTINCT" in DDL
    assert "max(ctx.context_index)" in get_contexts
    assert not re.search(
        r"\bagent_context\b",
        DDL + get_contexts + insert_manifest + insert_message,
    )
    assert "NULL::BIGINT" in insert_manifest
    assert "NULL::BIGINT" in insert_message
    assert "CTE_cleared_agent_contexts" in insert_message
    assert "CTE_extended_agent_contexts" in insert_message
    assert "DELETE FROM wa_agents.case_handler_agent_contexts" not in insert_message
