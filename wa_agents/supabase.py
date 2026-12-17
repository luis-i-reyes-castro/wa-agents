"""
Supabase PostgreSQL persistence.

All structured WhatsApp and case-handler data lives here. S3 is deliberately not
imported by this module; it stores media bytes only.
"""

from __future__ import annotations

import asyncio
import json
import os

from contextlib import (
    asynccontextmanager,
    contextmanager,
)
from contextvars import ContextVar
from datetime import (
    datetime,
    timedelta,
)
from hashlib import sha256
from pathlib import Path
from threading import get_ident
from typing import (
    Any,
    AsyncIterator,
    Iterator,
    Self,
)
from uuid import UUID

from psycopg import (
    AsyncConnection,
    Error as PsycopgError,
    connect,
)
from pydantic import (
    BaseModel,
    ConfigDict,
    PositiveInt,
    model_validator,
)
from sofia_utils.psycopg import (
    Async_DB_Connection,
    Jsonb,
    Sync_DB_Connection,
    async_pooled_connection as _async_pooled_connection,
    load_sql_script,
    sync_pooled_conection   as _sync_pooled_conection,
    wrap_params,
)
from sofia_utils.printing import get_qualname as here
from sofia_utils.pydantic import (
    NE_str,
    NO_WS_str,
)

from .case_handler_models import (
    CaseManifest,
    Message,
    ServerFlowMsg,
)
from .io_models import (
    WhatsApp_IB_Contact,
    WhatsApp_IB_MetaData,
    WhatsApp_IB_Profile,
)


# Nested storage calls participate in the caller's transaction. Task/thread identity
# prevents inherited contexts (heartbeat tasks and to_thread) sharing a connection.
_sync_connection  = ContextVar( "wa_agents_sync_connection",  default = None)
_async_connection = ContextVar( "wa_agents_async_connection", default = None)


@contextmanager
def sync_pooled_conection(
    database_url : str,
    **kwargs : Any,
) -> Iterator[Sync_DB_Connection] :
    """
    Reuse the current thread's storage transaction for this database.
    """
    current = _sync_connection.get()
    owner   = get_ident()
    if current and ( current[:2] == ( owner, database_url) ) :
        yield current[2]
        return
    
    with _sync_pooled_conection( database_url, **kwargs) as conn :
        token = _sync_connection.set(( owner, database_url, conn ))
        try :
            yield conn
        finally :
            _sync_connection.reset(token)


@asynccontextmanager
async def async_pooled_connection(
    database_url : str,
    **kwargs : Any,
) -> AsyncIterator[Async_DB_Connection] :
    """
    Reuse the current task's storage transaction for this database.
    """
    current = _async_connection.get()
    owner   = asyncio.current_task()
    if current and ( current[:2] == ( owner, database_url) ) :
        yield current[2]
        return
    
    async with _async_pooled_connection( database_url, **kwargs) as conn :
        token = _async_connection.set(( owner, database_url, conn ))
        try :
            yield conn
        finally :
            _async_connection.reset(token)


# =========================================================================================
# DATABASE RECORD MODELS

class WhatsAppDatabaseRecord (BaseModel) :
    """
    Normalized WhatsApp business or contact record:
        `row_id`: column `id` in the corresponding table
        `api_id`: the business/contact API ID for sending messages
    """
    model_config = ConfigDict( frozen = False)
    
    row_id : PositiveInt
    api_id : NE_str = "<PHONE_NUMBER_ID|WA_ID|USER_ID>"


class WhatsAppDatabaseRecord_Business ( WhatsAppDatabaseRecord, WhatsApp_IB_MetaData) :
    """
    Normalized WhatsApp Business Record:
        `row_id` : `api_phone_numbers.id`
        `api_id` : `api_phone_numbers.phone_number_id`
    """
    model_config = ConfigDict( frozen = False)
    
    waba_id : NO_WS_str
    
    @model_validator( mode = "after")
    def validate(self) -> Self :
        self.api_id = self.phone_number_id
        return self


class WhatsAppDatabaseRecord_Contact ( WhatsAppDatabaseRecord, WhatsApp_IB_Contact) :
    """
    Normalized WhatsApp Contact record:
        `row_id` : `api_contacts.id`
        `api_id` : `api_contacts.wa_id` | `api_contacts.user_id`
    """
    model_config = ConfigDict( frozen = False)
    
    @model_validator( mode = "after")
    def validate(self) -> Self :
        if not ( self.wa_id or self.user_id ) :
            raise ValueError(
                f"{self.__class__.__name__} is missing both fields "
                f"'wa_id' and 'user_id'"
            )
        self.api_id = self.wa_id or self.user_id
        return self


# =========================================================================================
# CONFIGURATION

DB_POOL_MIN_SIZE = 1
"""Database pool minimum size."""
DB_POOL_MAX_SIZE = 5
"""Database pool maximum size."""
DB_POOL_TIMEOUT  = 30
"""Database pool timeout in seconds."""


def get_database_url() -> str :
    """
    Return the configured Supabase PostgreSQL connection URL.
    """
    ipv4 = "SUPABASE_DB_CONNECTION_URL_IPv4"
    if ( db_url := os.getenv(ipv4) ) :
        return db_url
    
    ipv6 = ipv4.replace( "4", "6")
    if ( db_url := os.getenv(ipv6) ) :
        return db_url
    
    raise RuntimeError(
        f"In {here()}: Both env vars '{ipv4}' and '{ipv6}' are unset"
    )


# =========================================================================================
# SQL

SQL_DIR = Path(__file__).parent / "sql"


def _load_sql( filename : str) -> str :
    return load_sql_script( SQL_DIR / filename)


SQL_ACCEPT_APP_DATA_SYNC           = _load_sql("accept_app_data_sync.sql")
SQL_ASSIGN_CASE_HANDLER_CONFIG     = _load_sql("assign_case_handler_config.sql")
SQL_CREATE_SIGNUP_SESSION          = _load_sql("create_signup_session.sql")
SQL_FAIL_APP_DATA_SYNC             = _load_sql("fail_app_data_sync.sql")
SQL_GET_SIGNUP_SESSION             = _load_sql("get_signup_session.sql")
SQL_GET_WA_OPERATOR                = _load_sql("get_wa_operator.sql")
SQL_GET_WA_OPERATOR_BY_DISPLAY     = _load_sql("get_wa_operator_by_display.sql")
SQL_GET_WABA_TOKEN                 = _load_sql("get_waba_token.sql")
SQL_LIST_WA_OPERATORS              = _load_sql("list_wa_operators.sql")
SQL_LIST_WABAS                     = _load_sql("list_wabas.sql")
SQL_RESERVE_APP_DATA_SYNC          = _load_sql("reserve_app_data_sync.sql")
SQL_UPDATE_SIGNUP_SESSION_FAILURE  = _load_sql("update_signup_session_failure.sql")
SQL_UPDATE_SIGNUP_SESSION_SUCCESS  = _load_sql("update_signup_session_success.sql")
SQL_UPSERT_PHONE_NUMBER            = _load_sql("upsert_phone_number.sql")
SQL_UPSERT_WABA                    = _load_sql("upsert_waba.sql")
SQL_ACTIVATE_PHONE_NUMBER           = _load_sql("activate_phone_number.sql")
SQL_LOCK_PHONE_REGISTRATIONS        = _load_sql("lock_phone_registrations.sql")
SQL_LOCK_BURST_SCORE_CONTACT        = _load_sql("lock_burst_score_contact.sql")
SQL_ACQUIRE_CONTACT_LEASE           = _load_sql("acquire_contact_lease.sql")
SQL_CASE_HANDLER_MESSAGE_EXISTS     = _load_sql("case_handler_message_exists.sql")
SQL_GET_AGENT_CONTEXTS              = _load_sql("get_agent_contexts.sql")
SQL_GET_API_WORKER_CONFIGURATION    = _load_sql(
    "get_api_worker_configuration.sql"
)
SQL_GET_BUSINESS                    = _load_sql("get_business.sql")
SQL_GET_BUSINESS_TOKEN              = _load_sql("get_business_token.sql")
SQL_GET_CASE_HANDLER_MEDIA          = _load_sql("get_case_handler_media.sql")
SQL_GET_CASE_HANDLER_MESSAGE        = _load_sql("get_case_handler_message.sql")
SQL_GET_CASE_HANDLER_MESSAGES       = _load_sql("get_case_handler_messages.sql")
SQL_GET_CASE_MANIFEST               = _load_sql("get_case_manifest.sql")
SQL_GET_CASE_MESSAGE_IDS            = _load_sql("get_case_message_ids.sql")
SQL_GET_CONTACT                     = _load_sql("get_contact.sql")
SQL_GET_ACTIVE_FLOW                 = _load_sql("get_active_flow.sql")
SQL_GET_ACTIVE_FLOWS_BY_NAME        = _load_sql("get_active_flows_by_name.sql")
SQL_GET_BLOCKING_FLOW_SESSION       = _load_sql("get_blocking_flow_session.sql")
SQL_GET_FLOW_EXCHANGE               = _load_sql("get_flow_exchange.sql")
SQL_GET_LATEST_FLOW_ENDPOINT_AVAILABILITY = _load_sql(
    "get_latest_flow_endpoint_availability.sql"
)
SQL_GET_FLOW_SESSION                = _load_sql("get_flow_session.sql")
SQL_GET_FLOW_WABA                   = _load_sql("get_flow_waba.sql")
SQL_GET_INBOUND_MESSAGE             = _load_sql("get_inbound_message.sql")
SQL_GET_INBOUND_PAYLOAD             = _load_sql("get_inbound_payload.sql")
SQL_GET_INBOUND_PAYLOAD_BY_HASH     = _load_sql(
    "get_inbound_payload_by_hash.sql"
)
SQL_GET_OPEN_CASE_HANDLER_NOTIFICATION = _load_sql(
    "get_open_case_handler_notification.sql"
)
SQL_GET_OPEN_CASE_MANIFEST          = _load_sql("get_open_case_manifest.sql")
SQL_INSERT_CASE_HANDLER_MESSAGE     = _load_sql("insert_case_handler_message.sql")
SQL_INSERT_CASE_MANIFEST            = _load_sql("insert_case_manifest.sql")
SQL_INSERT_INBOUND_MESSAGE          = _load_sql("insert_inbound_message.sql")
SQL_INSERT_INBOUND_PAYLOAD          = _load_sql("insert_inbound_payload.sql")
SQL_INSERT_FLOW_EVENT               = _load_sql("insert_flow_event.sql")
SQL_INSERT_FLOW_EXCHANGE            = _load_sql("insert_flow_exchange.sql")
SQL_INSERT_HISTORY_CHUNK            = _load_sql("insert_history_chunk.sql")
SQL_INSERT_MEDIA                    = _load_sql("insert_media.sql")
SQL_INSERT_OUTBOUND_MESSAGE         = _load_sql("insert_outbound_message.sql")
SQL_INSERT_STATUS                   = _load_sql("insert_status.sql")
SQL_COMPLETE_FLOW_SESSION           = _load_sql("complete_flow_session.sql")
SQL_COMPLETE_SMB_APP_CONTACT_SYNC   = _load_sql(
    "complete_smb_app_contact_sync.sql"
)
SQL_CREATE_FLOW_SESSION             = _load_sql("create_flow_session.sql")
SQL_FINISH_FLOW_EXCHANGE            = _load_sql("finish_flow_exchange.sql")
SQL_LINK_CASE_HANDLER_TO_API        = _load_sql("link_case_handler_to_api.sql")
SQL_LINK_FLOW_SESSION_OUTBOUND      = _load_sql("link_flow_session_outbound.sql")
SQL_MARK_INBOUND_PAYLOAD_INVALID    = _load_sql("mark_inbound_payload_invalid.sql")
SQL_MARK_INBOUND_PAYLOAD_VALID      = _load_sql("mark_inbound_payload_valid.sql")
SQL_RELEASE_CONTACT_LEASE           = _load_sql("release_contact_lease.sql")
SQL_RENEW_CONTACT_LEASE             = _load_sql("renew_contact_lease.sql")
SQL_RESOLVE_CASE_HANDLER_NOTIFICATION = _load_sql(
    "resolve_case_handler_notification.sql"
)
SQL_UPDATE_CASE_MANIFEST            = _load_sql("update_case_manifest.sql")
SQL_UPDATE_CONTACT_BURST_SCORE      = _load_sql("update_contact_burst_score.sql")
SQL_UPDATE_FLOW_SESSION             = _load_sql("update_flow_session.sql")
SQL_UPDATE_INBOUND_PAYLOAD_METADATA = _load_sql(
    "update_inbound_payload_metadata.sql"
)
SQL_UPSERT_BUSINESS                 = _load_sql("upsert_business.sql")
SQL_UPSERT_CASE_HANDLER_NOTIFICATION = _load_sql(
    "upsert_case_handler_notification.sql"
)
SQL_UPSERT_CONTACT                  = _load_sql("upsert_contact.sql")
SQL_UPSERT_CONTACT_PROFILE          = _load_sql("upsert_contact_profile.sql")
SQL_UPSERT_SMB_APP_CONTACT          = _load_sql("upsert_smb_app_contact.sql")
SQL_UPSERT_FLOW                     = _load_sql("upsert_flow.sql")
SQL_UPSERT_FLOW_WABA                = _load_sql("upsert_flow_waba.sql")


# =========================================================================================
# HELPERS

def _json_param( value : Any) -> Jsonb | None :
    
    return None if value is None else Jsonb(value)


def get_encryption_key() -> str :
    """
    Return the application-level key used by PostgreSQL encrypted columns.
    """
    key = os.getenv("ENCRYPTION_KEY")
    if not key :
        raise RuntimeError("Environment variable 'ENCRYPTION_KEY' was not found")
    
    return key


def _canonical_json( value : Any) -> str :
    
    return json.dumps(
        value,
        ensure_ascii = False,
        separators   = ( ",", ":"),
        sort_keys    = True,
    )


def _json_compatible( value : dict[ str, Any] | BaseModel) -> dict[ str, Any] :
    
    if isinstance( value, BaseModel) :
        return value.model_dump( mode = "json", by_alias = True)
    
    return value


def _payload_hash( payload : dict[str, Any] | BaseModel) -> str :
    """
    Hash a canonical JSON representation of a raw webhook payload.
    """
    data      = _json_compatible(payload)
    canonical = json.dumps(
        data,
        ensure_ascii = False,
        separators   = ( ",", ":"),
        sort_keys    = True,
    )
    
    return sha256(canonical.encode("utf-8")).hexdigest()


def _message_data( message : Message) -> Jsonb :
    
    data = message.model_dump(
        mode    = "json",
        exclude = { "id", "message_index", "ts", "basemodel", "origin" },
    )
    
    if isinstance( message, ServerFlowMsg) :
        data["flow_token"] = "[REDACTED]"
    
    return Jsonb(data)


def _message_from_row( row : dict[str, Any] | None) -> Message | None :
    
    if not row :
        return None
    
    from . import case_handler_models
    
    basemodel = row.get("basemodel")
    if not isinstance( basemodel, str) :
        raise ValueError(
            f"In {here()}: Invalid case-handler message model '{basemodel}'"
        )
    
    MsgBM     = getattr( case_handler_models, basemodel, None)
    if not isinstance( MsgBM, type) or not issubclass( MsgBM, Message) :
        raise ValueError(
            f"In {here()}: Unknown case-handler message model '{basemodel}'"
        )
    
    payload = dict(row.get("data") or {})
    payload.update(
        {
            "id"            : row["id"],
            "message_index" : row.get("message_index"),
            "ts"            : row["ts"],
            "basemodel"     : basemodel,
            "origin"        : row.get("origin"),
        }
    )
    
    return MsgBM.model_validate(payload)


def _manifest_from_row(
    row         : dict[str, Any] | None,
    message_ids : list[int] | None = None,
) -> CaseManifest | None :
    
    if not row :
        return None
    
    return CaseManifest(
        id                    = row["id"],
        route_by_phone_number = row.get("route_by_phone_number"),
        route_by_contact      = row.get("route_by_contact"),
        contact               = row["contact"],
        invocation            = row.get("invocation"),
        case_index            = row.get( "case_index", 1),
        created_at            = row["created_at"],
        updated_at            = row.get("updated_at"),
        is_open               = row["is_open"],
        machine_state         = row.get("machine_state"),
        silenced_until        = row.get("silenced_until"),
        message_ids           = message_ids or [],
    )


# =========================================================================================
# EMBEDDED SIGNUP
# Sessions, WABA credentials, phone metadata, and app-data sync requests.
# The application supplies the connection and commits or rolls back the transaction.
# id_biz/id_user are application identifiers stored in signup application_data.

async def async_create_signup_session(
    conn          : Async_DB_Connection,
    id_biz        : int,
    id_user       : str,
    session_state : str,
    expires_at    : datetime,
) -> dict[ str, Any] :
    
    sql    = SQL_CREATE_SIGNUP_SESSION
    params = {
        "id_biz"        : id_biz,
        "id_user"       : id_user,
        "session_state" : session_state,
        "expires_at"    : expires_at,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))
        return await cur.fetchone()


async def async_get_signup_session(
    conn          : Async_DB_Connection,
    id_biz        : int,
    session_state : str,
) -> dict[ str, Any] | None :
    
    sql    = SQL_GET_SIGNUP_SESSION
    params = {
        "id_biz"        : id_biz,
        "session_state" : session_state,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))
        return await cur.fetchone()


async def async_update_signup_session_success(
    conn            : Async_DB_Connection,
    session_id      : int,
    waba_id         : str,
    phone_number_id : str | None,
    payload         : Jsonb,
    event           : dict[ str, Any] | None = None,
) -> None :
    
    sql    = SQL_UPDATE_SIGNUP_SESSION_SUCCESS
    params = {
        "id"              : session_id,
        "event_type"      : event.get("type") if event else None,
        "event_name"      : event.get("event") if event else None,
        "event_version"   : event.get("version") if event else None,
        "event_data"      : Jsonb(event) if event else None,
        "waba_id"         : waba_id,
        "phone_number_id" : phone_number_id,
        "setup_payload"   : payload,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))


async def async_update_signup_session_failure(
    conn          : Async_DB_Connection,
    session_id    : int,
    payload       : Jsonb,
    error_message : str,
    waba_id       : str | None = None,
    event         : dict[ str, Any] | None = None,
) -> None :
    
    sql    = SQL_UPDATE_SIGNUP_SESSION_FAILURE
    params = {
        "id"            : session_id,
        "event_type"    : event.get("type") if event else None,
        "event_name"    : event.get("event") if event else None,
        "event_version" : event.get("version") if event else None,
        "event_data"    : Jsonb(event) if event else None,
        "waba_id"       : waba_id,
        "setup_payload" : payload,
        "error_message" : error_message,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))


async def async_upsert_waba(
    conn               : Async_DB_Connection,
    waba_id            : str,
    status_            : str,
    webhook_subscribed : bool,
    business_token     : str,
    last_error         : str | None,
    *,
    secret_key         : str,
) -> dict[ str, Any] :
    
    sql    = SQL_UPSERT_WABA
    params = {
        "waba_id"            : waba_id,
        "status"             : status_,
        "webhook_subscribed" : webhook_subscribed,
        "business_token"     : business_token,
        "secret_key"         : secret_key,
        "last_error"         : last_error,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))
        return await cur.fetchone()


async def async_list_wabas(
    conn   : Async_DB_Connection,
    id_biz : int,
) -> list[dict[ str, Any]] :
    
    sql    = SQL_LIST_WABAS
    params = { "id_biz" : id_biz }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))
        return await cur.fetchall()


async def async_get_waba_token(
    conn       : Async_DB_Connection,
    id_biz     : int,
    waba_id    : str,
    *,
    secret_key : str,
) -> dict[ str, Any] | None :
    
    sql    = SQL_GET_WABA_TOKEN
    params = {
        "id_biz"     : id_biz,
        "waba_id"    : waba_id,
        "secret_key" : secret_key,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))
        return await cur.fetchone()


async def async_upsert_phone_number(
    conn                     : Async_DB_Connection,
    id_waba                  : int,
    phone_number_id          : str,
    display_phone_number     : str | None,
    verified_name            : str | None,
    platform_type            : str | None,
    metadata                 : Jsonb | None,
) -> dict[ str, Any] | None :
    
    """
    Return None when an existing registration belongs to another WABA or number.
    """
    sql    = SQL_UPSERT_PHONE_NUMBER
    params = {
        "id_waba"                  : id_waba,
        "phone_number_id"          : phone_number_id,
        "display_phone_number"     : display_phone_number,
        "verified_name"            : verified_name,
        "platform_type"            : platform_type,
        "metadata"                 : metadata,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))
        return await cur.fetchone()


async def async_reserve_app_data_sync(
    conn         : Async_DB_Connection,
    phone_number : int,
    sync_type    : str,
) -> dict[ str, Any] | None :
    
    sql    = SQL_RESERVE_APP_DATA_SYNC
    params = {
        "phone_number" : phone_number,
        "sync_type"    : sync_type,
    }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))
        return await cur.fetchone()


async def async_accept_app_data_sync(
    conn       : Async_DB_Connection,
    sync_id    : int,
    request_id : str,
) -> None :
    
    sql    = SQL_ACCEPT_APP_DATA_SYNC
    params = { "id" : sync_id, "request_id" : request_id }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))


async def async_fail_app_data_sync(
    conn       : Async_DB_Connection,
    sync_id    : int,
    last_error : Jsonb,
) -> None :
    
    sql    = SQL_FAIL_APP_DATA_SYNC
    params = { "id" : sync_id, "last_error" : last_error }
    
    async with conn.cursor() as cur :
        await cur.execute( sql, wrap_params(params))


# =========================================================================================
# PHONE ROUTING AND OPERATOR LOOKUP
# The application supplies the connection and commits or rolls back the transaction.

async def async_assign_case_handler_config(
    conn                : Async_DB_Connection,
    phone_number_id     : str,
    case_handler_config : str,
) -> dict[ str, Any] | None :
    
    params = {
        "phone_number_id"     : phone_number_id,
        "case_handler_config" : case_handler_config,
    }
    async with conn.cursor() as cur :
        await cur.execute( SQL_ASSIGN_CASE_HANDLER_CONFIG, wrap_params(params))
        return await cur.fetchone()


async def async_get_wa_operator(
    conn        : Async_DB_Connection,
    operator_id : str,
) -> dict[ str, Any] | None :
    
    async with conn.cursor() as cur :
        await cur.execute(
            SQL_GET_WA_OPERATOR,
            wrap_params({ "operator_id" : operator_id }),
        )
        return await cur.fetchone()


async def async_list_wa_operators(
    conn : Async_DB_Connection,
) -> list[dict[ str, Any]] :
    
    async with conn.cursor() as cur :
        await cur.execute(SQL_LIST_WA_OPERATORS)
        return await cur.fetchall()


# =========================================================================================
# SEQUENTIAL ADAPTER

class SyncSupabaseStorage :
    """
    Sequential gateway for the normalized persistence SQL.
    """
    
    def __init__(
        self,
        database_url : str | None = None,
    ) -> None :
        
        self.database_url = database_url or get_database_url()
        return
    
    def _fetch_one(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        with sync_pooled_conection(
            database_url = self.database_url,
            min_size     = DB_POOL_MIN_SIZE,
            max_size     = DB_POOL_MAX_SIZE,
            timeout      = DB_POOL_TIMEOUT,
        ) as conn :
            row = conn.execute( sql, params).fetchone()
        
        return dict(row) if row else None
    
    def _fetch_all(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> list[dict[str, Any]] :
        
        with sync_pooled_conection(
            database_url = self.database_url,
            min_size     = DB_POOL_MIN_SIZE,
            max_size     = DB_POOL_MAX_SIZE,
            timeout      = DB_POOL_TIMEOUT,
        ) as conn :
            rows = conn.execute( sql, params).fetchall()
        
        return [ dict(row) for row in rows ]
    
    # -------------------------------------------------------------------------------------
    # WHATSAPP API DATA
    
    def upsert_business(
        self,
        waba_id              : str,
        phone_number_id      : str,
        display_phone_number : str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPSERT_BUSINESS,
            {
                "waba_id"              : waba_id,
                "phone_number_id"      : phone_number_id,
                "display_phone_number" : display_phone_number,
            },
        )
    
    def activate_phone_number( self, phone_number_id : str) -> dict[str, Any] | None :
        """
        Activate a verified registration and retire its predecessor atomically.
        Returns None for an unknown/retired registration or an in-flight contact lease.
        Call only after verifying ownership; webhooks must not activate registrations.
        """
        params = { "phone_number_id" : phone_number_id }
        
        with sync_pooled_conection(self.database_url) as conn :
            conn.execute(
                SQL_LOCK_PHONE_REGISTRATIONS,
                params,
            ).fetchall()
            row = conn.execute(
                SQL_ACTIVATE_PHONE_NUMBER,
                params,
            ).fetchone()
        
        return dict(row) if row else None
    
    def upsert_contact(
        self,
        business : int,
        wa_id    : str | None,
        user_id  : str | None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPSERT_CONTACT,
            { "business" : business, "wa_id" : wa_id, "user_id" : user_id },
        )
    
    def get_business( self, business : int) -> dict[ str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_BUSINESS,
            { "business" : business },
        )
    
    def get_wa_operator_by_display(
        self,
        display_phone_number : str,
    ) -> dict[ str, Any] | None :
        """
        Return the active operator, or None when the display number has no active registration.
        """
        return self._fetch_one(
            SQL_GET_WA_OPERATOR_BY_DISPLAY,
            { "display_phone_number" : display_phone_number },
        )
    
    def get_business_token( self, phone_number_id : str) -> str | None :
        """
        Resolve the sending number's ES token, or None for a non-ES number.
        Unknown numbers and unusable ES credentials raise instead of falling back.
        """
        secret_key = os.getenv("ENCRYPTION_KEY")
        try :
            row = self._fetch_one(
                SQL_GET_BUSINESS_TOKEN,
                {
                    "phone_number_id" : phone_number_id,
                    "secret_key"      : secret_key,
                },
            )
        except PsycopgError :
            raise RuntimeError(
                f"In {here()}: Unable to read/decrypt WhatsApp credentials; "
                "check database access and ENCRYPTION_KEY"
            ) from None
        
        if not row :
            raise ValueError(
                f"In {here()}: Sending phone number is not registered"
            )
        
        if row["registration_status"] != "active" :
            raise RuntimeError(
                f"In {here()}: Sending phone registration is "
                f"'{row['registration_status']}'; activate it before messaging"
            )
        
        if row["es_business"] is None :
            return None
        
        if row["connection_status"] != "connected" :
            raise RuntimeError(
                f"In {here()}: Embedded Signup connection is "
                f"'{row['connection_status']}'; reconnect before messaging"
            )
        
        if not secret_key :
            raise RuntimeError(
                f"In {here()}: ENCRYPTION_KEY is required for ES messaging"
            )
        
        token = row["business_token"]
        if not ( token and token.strip() ):
            raise RuntimeError(
                f"In {here()}: Embedded Signup business token is missing"
            )
        
        return token
    
    def get_api_worker_configuration(
        self,
        server_name : str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_API_WORKER_CONFIGURATION,
            { "server_name" : server_name },
        )
    
    def get_contact( self, contact : int) -> dict[ str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_CONTACT,
            { "contact" : contact },
        )
    
    def resolve_business_and_contact(
        self,
        business : int | WhatsAppDatabaseRecord_Business,
        contact  : int | WhatsAppDatabaseRecord_Contact,
    ) -> tuple[ WhatsAppDatabaseRecord_Business, WhatsAppDatabaseRecord_Contact ] :
        """
        Resolve business/contact row IDs into their database-record models.
        """
        if isinstance( business, WhatsAppDatabaseRecord_Business) :
            business_record = business
        
        elif isinstance( business, int) and not isinstance( business, bool) :
            
            row = self.get_business(business)
            if not row :
                raise ValueError(f"In {here()}: Unknown business row '{business}'")
            
            business_record = WhatsAppDatabaseRecord_Business(
                row_id               = row["id"],
                waba_id              = row["waba_id"],
                display_phone_number = row["display_phone_number"],
                phone_number_id      = row["phone_number_id"],
            )
        
        else :
            raise ValueError(f"In {here()}: Invalid business record '{business}'")
        
        contact_business = None
        
        if isinstance( contact, WhatsAppDatabaseRecord_Contact) :
            contact_record = contact
        
        elif isinstance( contact, int) and not isinstance( contact, bool) :
            
            row = self.get_contact(contact)
            if not row :
                raise ValueError(f"In {here()}: Unknown contact row '{contact}'")
            
            contact_business = row["business"]
            profile = (
                WhatsApp_IB_Profile(
                    name     = row["profile_name"],
                    username = row.get("profile_username"),
                )
                if row.get("profile_name") else None
            )
            contact_record = WhatsAppDatabaseRecord_Contact(
                row_id  = row["id"],
                profile = profile,
                wa_id   = row.get("wa_id"),
                user_id = row.get("user_id"),
            )
        
        else :
            raise ValueError(f"In {here()}: Invalid contact record '{contact}'")
        
        if (
            ( contact_business is not None               ) and
            ( contact_business != business_record.row_id )
        ) :
            raise ValueError(
                f"In {here()}: Contact row '{contact_record.row_id}' does not "
                f"belong to business row '{business_record.row_id}'"
            )
        
        return business_record, contact_record
    
    def upsert_contact_profile(
        self,
        contact          : int,
        profile_name     : str,
        profile_username : str | None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPSERT_CONTACT_PROFILE,
            {
                "contact"          : contact,
                "profile_name"     : profile_name,
                "profile_username" : profile_username,
            },
        )
    
    def upsert_smb_app_contact(
        self,
        phone_number : int,
        contact      : int,
        full_name    : str | None,
        first_name   : str | None,
        is_active    : bool,
        changed_at   : datetime,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPSERT_SMB_APP_CONTACT,
            {
                "phone_number" : phone_number,
                "contact"      : contact,
                "full_name"    : full_name,
                "first_name"   : first_name,
                "is_active"    : is_active,
                "changed_at"   : changed_at,
            },
        )
    
    def complete_smb_app_contact_sync(
        self,
        phone_number : int,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_COMPLETE_SMB_APP_CONTACT_SYNC,
            { "phone_number" : phone_number },
        )
    
    def insert_inbound_payload(
        self,
        data_raw  : dict[str, Any] | BaseModel,
        data_hash : str | None = None,
    ) -> dict[str, Any] | None :
        
        raw          = _json_compatible(data_raw)
        payload_hash = data_hash or _payload_hash(raw)
        params       = {
            "data_raw"  : Jsonb(raw),
            "data_hash" : payload_hash,
        }
        row = self._fetch_one(
            SQL_INSERT_INBOUND_PAYLOAD,
            params,
        )
        if row :
            return row
        
        # A concurrent ON CONFLICT can observe the competing insert while the
        # statement snapshot cannot yet select it. A new statement sees the
        # now-committed duplicate.
        return self._fetch_one(
            SQL_GET_INBOUND_PAYLOAD_BY_HASH,
            { "data_hash" : payload_hash },
        )
    
    def get_inbound_payload(
        self,
        payload_id : int,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_INBOUND_PAYLOAD,
            { "payload_id" : payload_id },
        )
    
    def mark_inbound_payload_valid(
        self,
        payload_id : int,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_MARK_INBOUND_PAYLOAD_VALID,
            { "payload_id" : payload_id },
        )
    
    def mark_inbound_payload_invalid(
        self,
        payload_id : int,
        errors     : list[dict[str, Any]] | dict[str, Any],
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_MARK_INBOUND_PAYLOAD_INVALID,
            { "payload_id" : payload_id, "errors" : Jsonb(errors) },
        )
    
    def update_inbound_payload_metadata(
        self,
        payload_id   : int,
        contact      : int,
        item_index   : int | None      = None,
        item_ts      : datetime | None = None,
        change_index : int | None      = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPDATE_INBOUND_PAYLOAD_METADATA,
            {
                "item_index"   : item_index,
                "item_ts"      : item_ts,
                "change_index" : change_index,
                "payload_id"   : payload_id,
                "contact"      : contact,
            },
        )
    
    def insert_inbound_message(
        self,
        contact         : int,
        payload         : int,
        msg_id          : str,
        msg_ts          : datetime,
        msg_type        : str,
        msg_data        : dict[str, Any],
        is_echo         : bool | None = None,
        history_chunk   : int | None  = None,
        history_context : dict[str, Any] | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_INSERT_INBOUND_MESSAGE,
            {
                "contact"         : contact,
                "payload"         : payload,
                "msg_id"          : msg_id,
                "msg_ts"          : msg_ts,
                "msg_type"        : msg_type,
                "msg_data"        : Jsonb(msg_data),
                "is_echo"         : is_echo,
                "history_chunk"   : history_chunk,
                "history_context" : _json_param(history_context),
            },
        )

    def insert_history_chunk(
        self,
        phone_number  : int,
        payload       : int,
        history_index : int,
        phase         : int | None,
        chunk_order   : int | None,
        progress      : int | None,
        errors        : list[dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_INSERT_HISTORY_CHUNK,
            {
                "phone_number"  : phone_number,
                "payload"       : payload,
                "history_index" : history_index,
                "phase"         : phase,
                "chunk_order"   : chunk_order,
                "progress"      : progress,
                "errors"        : _json_param(errors),
            },
        )
    
    def get_inbound_message(
        self,
        msg_id : str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_INBOUND_MESSAGE,
            { "msg_id" : msg_id },
        )
    
    def insert_outbound_message(
        self,
        contact  : int,
        msg_id   : str,
        msg_type : str,
        msg_data : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_INSERT_OUTBOUND_MESSAGE,
            {
                "contact"  : contact,
                "msg_id"   : msg_id,
                "msg_type" : msg_type,
                "msg_data" : Jsonb(msg_data),
            },
        )
    
    def upsert_case_handler_notification(
        self,
        notification_key : str,
        case_manifest    : int,
        subject_contact  : int,
        msg_id           : str,
        case_message     : int | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPSERT_CASE_HANDLER_NOTIFICATION,
            {
                "notification_key" : notification_key,
                "case_manifest"    : case_manifest,
                "case_message"     : case_message,
                "subject_contact"  : subject_contact,
                "msg_id"           : msg_id,
            },
        )
    
    def get_open_case_handler_notification(
        self,
        msg_id            : str,
        recipient_contact : int,
        notification_key  : str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_OPEN_CASE_HANDLER_NOTIFICATION,
            {
                "msg_id"            : msg_id,
                "recipient_contact" : recipient_contact,
                "notification_key"  : notification_key,
            },
        )
    
    def resolve_case_handler_notification(
        self,
        notification_id : int,
        inbound_msg_id  : int,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_RESOLVE_CASE_HANDLER_NOTIFICATION,
            {
                "id"             : notification_id,
                "inbound_msg_id" : inbound_msg_id,
            },
        )
    
    def insert_status(
        self,
        payload      : int,
        msg_id       : str,
        msg_status   : str,
        status_ts    : datetime,
        conversation : dict[str, Any] | None       = None,
        pricing      : dict[str, Any] | None       = None,
        errors       : list[dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_INSERT_STATUS,
            {
                "payload"      : payload,
                "msg_id"       : msg_id,
                "msg_status"   : msg_status,
                "status_ts"    : status_ts,
                "conversation" : _json_param(conversation),
                "pricing"      : _json_param(pricing),
                "errors"       : _json_param(errors),
            },
        )
    
    def insert_media(
        self,
        mime_type       : str,
        size            : int,
        object_key      : str,
        inbound_msg_id  : int | None = None,
        outbound_msg_id : int | None = None,
        caption         : str | None = None,
        filename        : str | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_INSERT_MEDIA,
            {
                "mime_type"       : mime_type,
                "size"            : size,
                "object_key"      : object_key,
                "inbound_msg_id"  : inbound_msg_id,
                "outbound_msg_id" : outbound_msg_id,
                "caption"         : caption,
                "filename"        : filename,
            },
        )
    
    # -------------------------------------------------------------------------------------
    # WHATSAPP FLOWS
    
    def check_flow_waba_provisioning(
        self,
        waba_id : str,
    ) -> None :
        """
        Check key-upsert permissions and encryption configuration without writing a key.
        """
        params = {
            "waba_id"                : waba_id,
            "public_key"             : "preflight",
            "public_key_fingerprint" : "0" * 64,
            "private_key"            : "preflight",
            "secret_key"             : get_encryption_key(),
        }
        with connect(
            conninfo        = self.database_url,
            connect_timeout = 10,
            options         = "-c statement_timeout=10000",
        ) as connection :
            connection.execute( "EXPLAIN " + SQL_UPSERT_FLOW_WABA, params)
        
        return
    
    def upsert_flow_waba(
        self,
        waba_id                : str,
        public_key             : str,
        public_key_fingerprint : str,
        private_key            : str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPSERT_FLOW_WABA,
            {
                "waba_id"                : waba_id,
                "public_key"             : public_key,
                "public_key_fingerprint" : public_key_fingerprint,
                "private_key"            : private_key,
                "secret_key"             : get_encryption_key(),
            },
        )
    
    def get_flow_waba(
        self,
        waba_id : str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_FLOW_WABA,
            { "waba_id" : waba_id, "secret_key" : get_encryption_key() },
        )
    
    def check_flow_registration(
        self,
        waba_id : str,
        flow    : dict[ str, Any],
    ) -> None :
        """
        Check Flow-upsert permissions using a saved registration without writing data.
        """
        with connect(
            conninfo        = self.database_url,
            connect_timeout = 10,
            options         = "-c statement_timeout=10000",
        ) as connection :
            connection.execute(
                "EXPLAIN " + SQL_UPSERT_FLOW,
                { **flow, "waba_id" : waba_id },
            )
        
        return
    
    def upsert_flow(
        self,
        waba_id           : str,
        flow_key          : str,
        flow_id           : str,
        flow_name         : str,
        handler_key       : str,
        *,
        flow_status       : str = "DRAFT",
        flow_json_version : str = "7.1",
        data_api_version  : str = "3.0",
        endpoint_uri      : str | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPSERT_FLOW,
            {
                "waba_id"           : waba_id,
                "flow_key"          : flow_key,
                "flow_id"           : flow_id,
                "flow_name"         : flow_name,
                "handler_key"       : handler_key,
                "flow_status"       : flow_status,
                "flow_json_version" : flow_json_version,
                "data_api_version"  : data_api_version,
                "endpoint_uri"      : endpoint_uri,
            },
        )
    
    def get_active_flow(
        self,
        waba_id  : str,
        flow_key : str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_GET_ACTIVE_FLOW,
            { "waba_id" : waba_id, "flow_key" : flow_key },
        )
    
    def get_active_flows_by_name(
        self,
        waba_id   : str,
        flow_name : str,
    ) -> list[dict[ str, Any]] :
        """
        Return active matches within a WABA; names may be ambiguous.
        """
        return self._fetch_all(
            SQL_GET_ACTIVE_FLOWS_BY_NAME,
            { "waba_id" : waba_id, "flow_name" : flow_name },
        )
    
    def get_blocking_flow_session(
        self,
        contact         : int,
        inbound_message : int,
    ) -> dict[str, Any] | None :
        """
        Return the Flow session blocking an inbound message, if any.
        """
        return self._fetch_one(
            SQL_GET_BLOCKING_FLOW_SESSION,
            {
                "contact"         : contact,
                "inbound_message" : inbound_message,
            },
        )
    
    def create_flow_session(
        self,
        *,
        flow                 : int,
        business             : int,
        contact              : int,
        flow_token           : str,
        flow_token_hash      : str,
        case_handler_message : int | None = None,
        session_state        : dict[str, Any] | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_CREATE_FLOW_SESSION,
            {
                "flow"                 : flow,
                "business"             : business,
                "contact"              : contact,
                "case_handler_message" : case_handler_message,
                "flow_token"           : flow_token,
                "flow_token_hash"      : flow_token_hash,
                "session_state"        : (
                    _canonical_json(session_state)
                    if ( session_state is not None ) else None
                ),
                "secret_key"            : get_encryption_key(),
            },
        )
    
    def get_flow_session(
        self,
        flow_token_hash : str,
    ) -> dict[str, Any] | None :
        
        row = self._fetch_one(
            SQL_GET_FLOW_SESSION,
            {
                "flow_token_hash" : flow_token_hash,
                "secret_key"      : get_encryption_key(),
            },
        )
        if row and row.get("session_state_data") :
            row["session_state_data"] = json.loads(row["session_state_data"])
        
        return row
    
    def update_flow_session(
        self,
        session_id     : int,
        session_status : str,
        *,
        session_state   : dict[str, Any] | None = None,
        completion_data : dict[str, Any] | None = None,
        last_error      : dict[str, Any] | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_UPDATE_FLOW_SESSION,
            {
                "session_id"      : session_id,
                "session_status"  : session_status,
                "session_state"   : (
                    _canonical_json(session_state)
                    if ( session_state is not None ) else None
                ),
                "completion_data" : (
                    _canonical_json(completion_data)
                    if ( completion_data is not None ) else None
                ),
                "last_error"      : _json_param(last_error),
                "secret_key"      : get_encryption_key(),
            },
        )
    
    def link_flow_session_outbound(
        self,
        session_id       : int,
        outbound_message : int,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_LINK_FLOW_SESSION_OUTBOUND,
            {
                "session_id"       : session_id,
                "outbound_message" : outbound_message,
            },
        )
    
    def get_flow_exchange(
        self,
        session_id  : int,
        request_hash: str,
    ) -> dict[str, Any] | None :
        
        row = self._fetch_one(
            SQL_GET_FLOW_EXCHANGE,
            {
                "session_id"   : session_id,
                "request_hash" : request_hash,
                "secret_key"   : get_encryption_key(),
            },
        )
        if row and row.get("response_data_decrypted") :
            row["response_data_decrypted"] = json.loads(
                row["response_data_decrypted"]
            )
        
        return row
    
    def insert_flow_exchange(
        self,
        *,
        flow_waba     : int,
        request_hash  : str,
        request_action: str,
        request_data  : dict[str, Any],
        session_id    : int | None = None,
        request_screen: str | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_INSERT_FLOW_EXCHANGE,
            {
                "flow_waba"      : flow_waba,
                "session_id"     : session_id,
                "request_hash"   : request_hash,
                "request_action" : request_action,
                "request_screen" : request_screen,
                "request_data"   : _canonical_json(request_data),
                "secret_key"     : get_encryption_key(),
            },
        )
    
    def finish_flow_exchange(
        self,
        exchange_id     : int,
        *,
        response_data   : dict[str, Any] | None,
        exchange_status : str,
        http_status     : int,
        latency_ms      : int,
        error_code      : str | None = None,
        error_message   : str | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_FINISH_FLOW_EXCHANGE,
            {
                "exchange_id"     : exchange_id,
                "response_data"   : (
                    _canonical_json(response_data)
                    if ( response_data is not None ) else None
                ),
                "exchange_status" : exchange_status,
                "http_status"     : http_status,
                "latency_ms"      : latency_ms,
                "error_code"      : error_code,
                "error_message"   : error_message,
                "secret_key"      : get_encryption_key(),
            },
        )
    
    def complete_flow_session(
        self,
        flow_token_hash   : str,
        completion_message: int,
        completion_data   : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_COMPLETE_FLOW_SESSION,
            {
                "flow_token_hash"   : flow_token_hash,
                "completion_message" : completion_message,
                "completion_data"   : _canonical_json(completion_data),
                "secret_key"        : get_encryption_key(),
            },
        )
    
    def get_latest_flow_endpoint_availability(
        self,
        waba_id : str,
        flow_id : str,
    ) -> dict[str, Any] | None :
        """
        Return the last matching availability notification from the webhook audit.
        Returns None when no matching payload has been received.
        """
        return self._fetch_one(
            SQL_GET_LATEST_FLOW_ENDPOINT_AVAILABILITY,
            { "waba_id" : waba_id, "flow_id" : flow_id },
        )
    
    def insert_flow_event(
        self,
        *,
        payload    : int,
        event_type : str,
        event_data : dict[str, Any],
        waba_id    : str | None = None,
        flow_id    : str | None = None,
        event_at   : datetime | None = None,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_INSERT_FLOW_EVENT,
            {
                "payload"    : payload,
                "waba_id"    : waba_id,
                "flow_id"    : flow_id,
                "event_type" : event_type,
                "event_data" : Jsonb(event_data),
                "event_at"   : event_at,
            },
        )
    
    # -------------------------------------------------------------------------------------
    # CONTACT LEASES
    
    def update_contact_burst_score(
        self,
        *,
        queue_row_id       : int,
        owner_token        : UUID | str,
        response_delay     : float,
        max_response_delay : float,
        burst_decay_period : timedelta,
    ) -> dict[str, Any] | None :
        """
        Record one arrival's burst score, or return its existing history on retry. \\
        Returns None for echoes, history, or messages suppressed by echo silence.
        Requires an active contact lease; locks it until score and history commit.
        """
        params = {
            "queue_row_id"       : queue_row_id,
            "response_delay"     : response_delay,
            "max_response_delay" : max_response_delay,
            "decay_seconds"      : burst_decay_period.total_seconds(),
        }
        with sync_pooled_conection(self.database_url) as conn :
            lease = conn.execute(
                SQL_LOCK_BURST_SCORE_CONTACT,
                {
                    "queue_row_id" : queue_row_id,
                    "owner_token"  : owner_token,
                },
            ).fetchone()
            if not lease :
                raise RuntimeError(
                    f"In {here()}: Contact lease expired before scoring"
                )
            row = conn.execute(
                SQL_UPDATE_CONTACT_BURST_SCORE,
                params,
            ).fetchone()
        
        return dict(row) if row else None

    def acquire_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_ACQUIRE_CONTACT_LEASE,
            { "contact" : contact, "owner_token" : owner_token },
        )
    
    def renew_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> dict[str, Any] | None :
        
        return self._fetch_one(
            SQL_RENEW_CONTACT_LEASE,
            { "contact" : contact, "owner_token" : owner_token },
        )
    
    def release_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> bool :
        
        row = self._fetch_one(
            SQL_RELEASE_CONTACT_LEASE,
            { "contact" : contact, "owner_token" : owner_token },
        )
        return bool(row)
    
    # -------------------------------------------------------------------------------------
    # CASE HANDLER DATA
    
    def get_agent_contexts(
        self,
        case_manifest : int,
    ) -> dict[str, list[int]] :
        """
        Return each current agent context as ordered case-message IDs.
        """
        rows = self._fetch_all(
            SQL_GET_AGENT_CONTEXTS,
            { "case_manifest" : case_manifest },
        )
        
        contexts : dict[str, list[int]] = {}
        for row in rows :
            contexts.setdefault( row["agent_name"], []).append(row["case_message"])
        
        return contexts
    
    def _message_ids( self, case_id : int) -> list[int] :
        
        rows = self._fetch_all(
            SQL_GET_CASE_MESSAGE_IDS,
            { "case_id" : case_id },
        )
        return [ row["id"] for row in rows ]
    
    def insert_case_manifest(
        self,
        contact       : int,
        machine_state : str | None,
        agent_names   : list[str] | None = None,
        *,
        route_by_phone_number  : int | None = None,
        route_by_contact       : int | None = None,
        invocation_handler_key : str | None = None,
    ) -> CaseManifest | None :
        
        row = self._fetch_one(
            SQL_INSERT_CASE_MANIFEST,
            {
                "route_by_phone_number"  : route_by_phone_number,
                "route_by_contact"       : route_by_contact,
                "contact"                : contact,
                "invocation_handler_key" : invocation_handler_key,
                "machine_state"          : machine_state,
                "agent_names"            : agent_names or [],
            },
        )
        return _manifest_from_row(row)
    
    def get_case_manifest(
        self,
        case_id    : int,
        contact    : int,
        *,
        invocation : int | None = None,
    ) -> CaseManifest | None :
        
        row = self._fetch_one(
            SQL_GET_CASE_MANIFEST,
            {
                "case_id"    : case_id,
                "contact"    : contact,
                "invocation" : invocation,
            },
        )
        ids = self._message_ids(case_id) if row else []
        
        return _manifest_from_row( row, ids)
    
    def get_open_case_manifest(
        self,
        contact : int,
    ) -> CaseManifest | None :
        
        row = self._fetch_one(
            SQL_GET_OPEN_CASE_MANIFEST,
            { "contact" : contact },
        )
        ids = self._message_ids(row["id"]) if row else []
        
        return _manifest_from_row( row, ids)
    
    def update_case_manifest(
        self,
        manifest : CaseManifest,
    ) -> CaseManifest | None :
        
        row = self._fetch_one(
            SQL_UPDATE_CASE_MANIFEST,
            {
                "case_id"        : manifest.id,
                "contact"        : manifest.contact,
                "invocation"     : manifest.invocation,
                "is_open"        : manifest.is_open,
                "machine_state"  : manifest.machine_state,
                "silenced_until" : manifest.silenced_until,
            },
        )
        return _manifest_from_row( row, manifest.message_ids)
    
    def case_handler_message_exists(
        self,
        api_inbound_msg_id : int,
    ) -> bool :
        
        row = self._fetch_one(
            SQL_CASE_HANDLER_MESSAGE_EXISTS,
            { "api_inbound_msg_id" : api_inbound_msg_id },
        )
        return bool(row)
    
    def insert_case_handler_message(
        self,
        case_id       : int,
        message       : Message,
        machine_state : str | None,
        agent_contexts_to_clear  : list[str] | None = None,
        agent_contexts_to_append : list[str] | None = None,
        silenced_until           : datetime  | None = None,
    ) -> Message | None :
        
        row = self._fetch_one(
            SQL_INSERT_CASE_HANDLER_MESSAGE,
            {
                "case_id"        : case_id,
                "ts"             : message.ts,
                "basemodel"      : message.basemodel,
                "origin"         : message.origin,
                "data"           : _message_data(message),
                "machine_state"  : machine_state,
                "silenced_until" : silenced_until,
                "agent_contexts_to_clear"  : agent_contexts_to_clear or [],
                "agent_contexts_to_append" : agent_contexts_to_append or [],
            },
        )
        return _message_from_row(row)
    
    def get_case_handler_message(
        self,
        case_id    : int,
        message_id : int,
    ) -> Message | None :
        
        row = self._fetch_one(
            SQL_GET_CASE_HANDLER_MESSAGE,
            { "case_id" : case_id, "message_id" : message_id },
        )
        return _message_from_row(row)
    
    def get_case_handler_messages(
        self,
        case_id : int,
    ) -> list[Message] :
        
        rows = self._fetch_all(
            SQL_GET_CASE_HANDLER_MESSAGES,
            { "case_id" : case_id },
        )
        return [
            message for row in rows if ( message := _message_from_row(row) )
        ]
    
    def link_case_handler_to_api(
        self,
        case_handler_msg_id : int,
        api_inbound_msg_id  : int | None = None,
        api_outbound_msg_id : int | None = None,
    ) -> dict[str, Any] | None :
        """
        Link one side of the API boundary.
        
        None can mean an idempotent duplicate or a rejected conflicting mapping;
        callers that need to distinguish those cases must inspect existing links.
        """
        return self._fetch_one(
            SQL_LINK_CASE_HANDLER_TO_API,
            {
                "case_handler_msg_id" : case_handler_msg_id,
                "api_inbound_msg_id"  : api_inbound_msg_id,
                "api_outbound_msg_id" : api_outbound_msg_id,
            },
        )
    
    def get_case_handler_media(
        self,
        case_handler_msg_id : int,
    ) -> list[dict[str, Any]] :
        
        return self._fetch_all(
            SQL_GET_CASE_HANDLER_MEDIA,
            { "case_handler_msg_id" : case_handler_msg_id },
        )


# =========================================================================================
# ASYNCHRONOUS ADAPTER

class AsyncSupabaseStorage :
    """
    Asynchronous gateway for the normalized persistence SQL.
    """

    def __init__(
        self,
        database_url : str | None = None,
    ) -> None :
        
        self.database_url = database_url or get_database_url()
        return
    
    async def _fetch_one(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        async with async_pooled_connection(
            database_url = self.database_url,
            min_size     = DB_POOL_MIN_SIZE,
            max_size     = DB_POOL_MAX_SIZE,
            timeout      = DB_POOL_TIMEOUT,
        ) as conn :
            cursor = await conn.execute( sql, params)
            row    = await cursor.fetchone()
        
        return dict(row) if row else None
    
    async def _fetch_all(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> list[dict[str, Any]] :
        
        async with async_pooled_connection(
            database_url = self.database_url,
            min_size     = DB_POOL_MIN_SIZE,
            max_size     = DB_POOL_MAX_SIZE,
            timeout      = DB_POOL_TIMEOUT,
        ) as conn :
            cursor = await conn.execute( sql, params)
            rows   = await cursor.fetchall()
        
        return [ dict(row) for row in rows ]
    
    # -------------------------------------------------------------------------------------
    # WHATSAPP API DATA
    
    async def upsert_business(
        self,
        waba_id              : str,
        phone_number_id      : str,
        display_phone_number : str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPSERT_BUSINESS,
            {
                "waba_id"              : waba_id,
                "phone_number_id"      : phone_number_id,
                "display_phone_number" : display_phone_number,
            },
        )
    
    async def activate_phone_number( self, phone_number_id : str) -> dict[str, Any] | None :
        """
        Activate a verified registration and retire its predecessor atomically.
        Returns None for an unknown/retired registration or an in-flight contact lease.
        Call only after verifying ownership; webhooks must not activate registrations.
        """
        params = { "phone_number_id" : phone_number_id }
        
        async with async_pooled_connection(self.database_url) as conn :
            await conn.execute(
                SQL_LOCK_PHONE_REGISTRATIONS,
                params,
            )
            cursor = await conn.execute(
                SQL_ACTIVATE_PHONE_NUMBER,
                params,
            )
            row = await cursor.fetchone()
        
        return dict(row) if row else None
    
    async def upsert_contact(
        self,
        business : int,
        wa_id    : str | None,
        user_id  : str | None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPSERT_CONTACT,
            { "business" : business, "wa_id" : wa_id, "user_id" : user_id },
        )
    
    async def get_business(
        self,
        business : int,
    ) -> dict[ str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_BUSINESS,
            { "business" : business },
        )
    
    async def get_wa_operator_by_display(
        self,
        display_phone_number : str,
    ) -> dict[ str, Any] | None :
        """
        Return the active operator, or None when the display number has no active registration.
        """
        return await self._fetch_one(
            SQL_GET_WA_OPERATOR_BY_DISPLAY,
            { "display_phone_number" : display_phone_number },
        )
    
    async def get_business_token( self, phone_number_id : str) -> str | None :
        """
        Resolve the sending number's ES token, or None for a non-ES number.
        Unknown numbers and unusable ES credentials raise instead of falling back.
        """
        secret_key = os.getenv("ENCRYPTION_KEY")
        try :
            row = await self._fetch_one(
                SQL_GET_BUSINESS_TOKEN,
                {
                    "phone_number_id" : phone_number_id,
                    "secret_key"      : secret_key,
                },
            )
        except PsycopgError :
            raise RuntimeError(
                f"In {here()}: Unable to read/decrypt WhatsApp credentials; "
                "check database access and ENCRYPTION_KEY"
            ) from None
        
        if not row :
            raise ValueError(
                f"In {here()}: Sending phone number is not registered"
            )
        
        if row["registration_status"] != "active" :
            raise RuntimeError(
                f"In {here()}: Sending phone registration is "
                f"'{row['registration_status']}'; activate it before messaging"
            )
        
        if row["es_business"] is None :
            return None
        
        if row["connection_status"] != "connected" :
            raise RuntimeError(
                f"In {here()}: Embedded Signup connection is "
                f"'{row['connection_status']}'; reconnect before messaging"
            )
        
        if not secret_key :
            raise RuntimeError(
                f"In {here()}: ENCRYPTION_KEY is required for ES messaging"
            )
        
        token = row["business_token"]
        if not token or not token.strip() :
            raise RuntimeError(
                f"In {here()}: Embedded Signup business token is missing"
            )
        
        return token
    
    async def get_api_worker_configuration(
        self,
        server_name : str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_API_WORKER_CONFIGURATION,
            { "server_name" : server_name },
        )
    
    async def get_contact(
        self,
        contact : int,
    ) -> dict[ str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_CONTACT,
            { "contact" : contact },
        )
    
    async def resolve_business_and_contact(
        self,
        business : int | WhatsAppDatabaseRecord_Business,
        contact  : int | WhatsAppDatabaseRecord_Contact,
    ) -> tuple[ WhatsAppDatabaseRecord_Business, WhatsAppDatabaseRecord_Contact ] :
        """
        Resolve business/contact row IDs into their database-record models.
        """
        if isinstance( business, WhatsAppDatabaseRecord_Business) :
            business_record = business
        
        elif isinstance( business, int) and not isinstance( business, bool) :
            
            row = await self.get_business(business)
            if not row :
                raise ValueError(f"In {here()}: Unknown business row '{business}'")
            
            business_record = WhatsAppDatabaseRecord_Business(
                row_id               = row["id"],
                waba_id              = row["waba_id"],
                display_phone_number = row["display_phone_number"],
                phone_number_id      = row["phone_number_id"],
            )
        
        else :
            raise ValueError(f"In {here()}: Invalid business record '{business}'")
        
        contact_business = None
        
        if isinstance( contact, WhatsAppDatabaseRecord_Contact) :
            contact_record = contact
        
        elif isinstance( contact, int) and not isinstance( contact, bool) :
            
            row = await self.get_contact(contact)
            if not row :
                raise ValueError(f"In {here()}: Unknown contact row '{contact}'")
            
            contact_business = row["business"]
            profile = (
                WhatsApp_IB_Profile(
                    name     = row["profile_name"],
                    username = row.get("profile_username"),
                )
                if row.get("profile_name") else None
            )
            contact_record = WhatsAppDatabaseRecord_Contact(
                row_id  = row["id"],
                profile = profile,
                wa_id   = row.get("wa_id"),
                user_id = row.get("user_id"),
            )
        
        else :
            raise ValueError(f"In {here()}: Invalid contact record '{contact}'")
        
        if (
            ( contact_business is not None               ) and
            ( contact_business != business_record.row_id )
        ) :
            raise ValueError(
                f"In {here()}: Contact row '{contact_record.row_id}' does not "
                f"belong to business row '{business_record.row_id}'"
            )
        
        return business_record, contact_record
    
    async def upsert_contact_profile(
        self,
        contact          : int,
        profile_name     : str,
        profile_username : str | None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPSERT_CONTACT_PROFILE,
            {
                "contact"          : contact,
                "profile_name"     : profile_name,
                "profile_username" : profile_username,
            },
        )
    
    async def upsert_smb_app_contact(
        self,
        phone_number : int,
        contact      : int,
        full_name    : str | None,
        first_name   : str | None,
        is_active    : bool,
        changed_at   : datetime,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPSERT_SMB_APP_CONTACT,
            {
                "phone_number" : phone_number,
                "contact"      : contact,
                "full_name"    : full_name,
                "first_name"   : first_name,
                "is_active"    : is_active,
                "changed_at"   : changed_at,
            },
        )
    
    async def complete_smb_app_contact_sync(
        self,
        phone_number : int,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_COMPLETE_SMB_APP_CONTACT_SYNC,
            { "phone_number" : phone_number },
        )
    
    async def insert_inbound_payload(
        self,
        data_raw  : dict[str, Any] | BaseModel,
        data_hash : str | None = None,
    ) -> dict[str, Any] | None :
        
        raw          = _json_compatible(data_raw)
        payload_hash = data_hash or _payload_hash(raw)
        params       = {
            "data_raw"  : Jsonb(raw),
            "data_hash" : payload_hash,
        }
        row = await self._fetch_one(
            SQL_INSERT_INBOUND_PAYLOAD,
            params,
        )
        if row :
            return row
        
        # A concurrent ON CONFLICT can observe the competing insert while the
        # statement snapshot cannot yet select it. A new statement sees the
        # now-committed duplicate.
        return await self._fetch_one(
            SQL_GET_INBOUND_PAYLOAD_BY_HASH,
            { "data_hash" : payload_hash },
        )
    
    async def get_inbound_payload(
        self,
        payload_id : int,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_INBOUND_PAYLOAD,
            { "payload_id" : payload_id },
        )
    
    async def mark_inbound_payload_valid(
        self,
        payload_id : int,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_MARK_INBOUND_PAYLOAD_VALID,
            { "payload_id" : payload_id },
        )
    
    async def mark_inbound_payload_invalid(
        self,
        payload_id : int,
        errors     : list[dict[str, Any]] | dict[str, Any],
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_MARK_INBOUND_PAYLOAD_INVALID,
            { "payload_id" : payload_id, "errors" : Jsonb(errors) },
        )
    
    async def update_inbound_payload_metadata(
        self,
        payload_id   : int,
        contact      : int,
        item_index   : int | None      = None,
        item_ts      : datetime | None = None,
        change_index : int | None      = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPDATE_INBOUND_PAYLOAD_METADATA,
            {
                "item_index"   : item_index,
                "item_ts"      : item_ts,
                "change_index" : change_index,
                "payload_id"   : payload_id,
                "contact"      : contact,
            },
        )
    
    async def insert_inbound_message(
        self,
        contact         : int,
        payload         : int,
        msg_id          : str,
        msg_ts          : datetime,
        msg_type        : str,
        msg_data        : dict[str, Any],
        is_echo         : bool | None = None,
        history_chunk   : int | None  = None,
        history_context : dict[str, Any] | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_INSERT_INBOUND_MESSAGE,
            {
                "contact"         : contact,
                "payload"         : payload,
                "msg_id"          : msg_id,
                "msg_ts"          : msg_ts,
                "msg_type"        : msg_type,
                "msg_data"        : Jsonb(msg_data),
                "is_echo"         : is_echo,
                "history_chunk"   : history_chunk,
                "history_context" : _json_param(history_context),
            },
        )

    async def insert_history_chunk(
        self,
        phone_number  : int,
        payload       : int,
        history_index : int,
        phase         : int | None,
        chunk_order   : int | None,
        progress      : int | None,
        errors        : list[dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_INSERT_HISTORY_CHUNK,
            {
                "phone_number"  : phone_number,
                "payload"       : payload,
                "history_index" : history_index,
                "phase"         : phase,
                "chunk_order"   : chunk_order,
                "progress"      : progress,
                "errors"        : _json_param(errors),
            },
        )
    
    async def get_inbound_message(
        self,
        msg_id : str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_INBOUND_MESSAGE,
            { "msg_id" : msg_id },
        )
    
    async def insert_outbound_message(
        self,
        contact  : int,
        msg_id   : str,
        msg_type : str,
        msg_data : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_INSERT_OUTBOUND_MESSAGE,
            {
                "contact"  : contact,
                "msg_id"   : msg_id,
                "msg_type" : msg_type,
                "msg_data" : Jsonb(msg_data),
            },
        )
    
    async def upsert_case_handler_notification(
        self,
        notification_key : str,
        case_manifest    : int,
        subject_contact  : int,
        msg_id           : str,
        case_message     : int | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPSERT_CASE_HANDLER_NOTIFICATION,
            {
                "notification_key" : notification_key,
                "case_manifest"    : case_manifest,
                "case_message"     : case_message,
                "subject_contact"  : subject_contact,
                "msg_id"           : msg_id,
            },
        )
    
    async def get_open_case_handler_notification(
        self,
        msg_id            : str,
        recipient_contact : int,
        notification_key  : str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_OPEN_CASE_HANDLER_NOTIFICATION,
            {
                "msg_id"            : msg_id,
                "recipient_contact" : recipient_contact,
                "notification_key"  : notification_key,
            },
        )
    
    async def resolve_case_handler_notification(
        self,
        notification_id : int,
        inbound_msg_id  : int,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_RESOLVE_CASE_HANDLER_NOTIFICATION,
            {
                "id"             : notification_id,
                "inbound_msg_id" : inbound_msg_id,
            },
        )
    
    async def insert_status(
        self,
        payload      : int,
        msg_id       : str,
        msg_status   : str,
        status_ts    : datetime,
        conversation : dict[str, Any] | None       = None,
        pricing      : dict[str, Any] | None       = None,
        errors       : list[dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_INSERT_STATUS,
            {
                "payload"      : payload,
                "msg_id"       : msg_id,
                "msg_status"   : msg_status,
                "status_ts"    : status_ts,
                "conversation" : _json_param(conversation),
                "pricing"      : _json_param(pricing),
                "errors"       : _json_param(errors),
            },
        )
    
    async def insert_media(
        self,
        mime_type       : str,
        size            : int,
        object_key      : str,
        inbound_msg_id  : int | None = None,
        outbound_msg_id : int | None = None,
        caption         : str | None = None,
        filename        : str | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_INSERT_MEDIA,
            {
                "mime_type"       : mime_type,
                "size"            : size,
                "object_key"      : object_key,
                "inbound_msg_id"  : inbound_msg_id,
                "outbound_msg_id" : outbound_msg_id,
                "caption"         : caption,
                "filename"        : filename,
            },
        )
    
    # -------------------------------------------------------------------------------------
    # WHATSAPP FLOWS
    
    async def check_flow_waba_provisioning(
        self,
        waba_id : str,
    ) -> None :
        """
        Check key-upsert permissions and encryption configuration without writing a key.
        """
        params = {
            "waba_id"                : waba_id,
            "public_key"             : "preflight",
            "public_key_fingerprint" : "0" * 64,
            "private_key"            : "preflight",
            "secret_key"             : get_encryption_key(),
        }
        async with await AsyncConnection.connect(
            conninfo        = self.database_url,
            connect_timeout = 10,
            options         = "-c statement_timeout=10000",
        ) as connection :
            await connection.execute( "EXPLAIN " + SQL_UPSERT_FLOW_WABA, params)
        
        return
    
    async def upsert_flow_waba(
        self,
        waba_id                : str,
        public_key             : str,
        public_key_fingerprint : str,
        private_key            : str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPSERT_FLOW_WABA,
            {
                "waba_id"                : waba_id,
                "public_key"             : public_key,
                "public_key_fingerprint" : public_key_fingerprint,
                "private_key"            : private_key,
                "secret_key"             : get_encryption_key(),
            },
        )
    
    async def get_flow_waba(
        self,
        waba_id : str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_FLOW_WABA,
            { "waba_id" : waba_id, "secret_key" : get_encryption_key() },
        )
    
    async def check_flow_registration(
        self,
        waba_id : str,
        flow    : dict[ str, Any],
    ) -> None :
        """
        Check Flow-upsert permissions using a saved registration without writing data.
        """
        async with await AsyncConnection.connect(
            conninfo        = self.database_url,
            connect_timeout = 10,
            options         = "-c statement_timeout=10000",
        ) as connection :
            await connection.execute(
                "EXPLAIN " + SQL_UPSERT_FLOW,
                { **flow, "waba_id" : waba_id },
            )
        
        return
    
    async def upsert_flow(
        self,
        waba_id           : str,
        flow_key          : str,
        flow_id           : str,
        flow_name         : str,
        handler_key       : str,
        *,
        flow_status       : str = "DRAFT",
        flow_json_version : str = "7.1",
        data_api_version  : str = "3.0",
        endpoint_uri      : str | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPSERT_FLOW,
            {
                "waba_id"           : waba_id,
                "flow_key"          : flow_key,
                "flow_id"           : flow_id,
                "flow_name"         : flow_name,
                "handler_key"       : handler_key,
                "flow_status"       : flow_status,
                "flow_json_version" : flow_json_version,
                "data_api_version"  : data_api_version,
                "endpoint_uri"      : endpoint_uri,
            },
        )
    
    async def get_active_flow(
        self,
        waba_id  : str,
        flow_key : str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_GET_ACTIVE_FLOW,
            { "waba_id" : waba_id, "flow_key" : flow_key },
        )
    
    async def get_active_flows_by_name(
        self,
        waba_id   : str,
        flow_name : str,
    ) -> list[dict[ str, Any]] :
        """
        Return active matches within a WABA; names may be ambiguous.
        """
        return await self._fetch_all(
            SQL_GET_ACTIVE_FLOWS_BY_NAME,
            { "waba_id" : waba_id, "flow_name" : flow_name },
        )
    
    async def get_blocking_flow_session(
        self,
        contact         : int,
        inbound_message : int,
    ) -> dict[str, Any] | None :
        """
        Return the Flow session blocking an inbound message, if any.
        """
        return await self._fetch_one(
            SQL_GET_BLOCKING_FLOW_SESSION,
            {
                "contact"         : contact,
                "inbound_message" : inbound_message,
            },
        )
    
    async def create_flow_session(
        self,
        *,
        flow                 : int,
        business             : int,
        contact              : int,
        flow_token           : str,
        flow_token_hash      : str,
        case_handler_message : int | None = None,
        session_state        : dict[str, Any] | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_CREATE_FLOW_SESSION,
            {
                "flow"                 : flow,
                "business"             : business,
                "contact"              : contact,
                "case_handler_message" : case_handler_message,
                "flow_token"           : flow_token,
                "flow_token_hash"      : flow_token_hash,
                "session_state"        : (
                    _canonical_json(session_state)
                    if ( session_state is not None ) else None
                ),
                "secret_key"            : get_encryption_key(),
            },
        )
    
    async def get_flow_session(
        self,
        flow_token_hash : str,
    ) -> dict[str, Any] | None :
        
        row = await self._fetch_one(
            SQL_GET_FLOW_SESSION,
            {
                "flow_token_hash" : flow_token_hash,
                "secret_key"      : get_encryption_key(),
            },
        )
        if row and row.get("session_state_data") :
            row["session_state_data"] = json.loads(row["session_state_data"])
        
        return row
    
    async def update_flow_session(
        self,
        session_id     : int,
        session_status : str,
        *,
        session_state   : dict[str, Any] | None = None,
        completion_data : dict[str, Any] | None = None,
        last_error      : dict[str, Any] | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_UPDATE_FLOW_SESSION,
            {
                "session_id"      : session_id,
                "session_status"  : session_status,
                "session_state"   : (
                    _canonical_json(session_state)
                    if ( session_state is not None ) else None
                ),
                "completion_data" : (
                    _canonical_json(completion_data)
                    if ( completion_data is not None ) else None
                ),
                "last_error"      : _json_param(last_error),
                "secret_key"      : get_encryption_key(),
            },
        )
    
    async def link_flow_session_outbound(
        self,
        session_id       : int,
        outbound_message : int,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_LINK_FLOW_SESSION_OUTBOUND,
            {
                "session_id"       : session_id,
                "outbound_message" : outbound_message,
            },
        )
    
    async def get_flow_exchange(
        self,
        session_id  : int,
        request_hash: str,
    ) -> dict[str, Any] | None :
        
        row = await self._fetch_one(
            SQL_GET_FLOW_EXCHANGE,
            {
                "session_id"   : session_id,
                "request_hash" : request_hash,
                "secret_key"   : get_encryption_key(),
            },
        )
        if row and row.get("response_data_decrypted") :
            row["response_data_decrypted"] = json.loads(
                row["response_data_decrypted"]
            )
        
        return row
    
    async def insert_flow_exchange(
        self,
        *,
        flow_waba     : int,
        request_hash  : str,
        request_action: str,
        request_data  : dict[str, Any],
        session_id    : int | None = None,
        request_screen: str | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_INSERT_FLOW_EXCHANGE,
            {
                "flow_waba"      : flow_waba,
                "session_id"     : session_id,
                "request_hash"   : request_hash,
                "request_action" : request_action,
                "request_screen" : request_screen,
                "request_data"   : _canonical_json(request_data),
                "secret_key"     : get_encryption_key(),
            },
        )
    
    async def finish_flow_exchange(
        self,
        exchange_id     : int,
        *,
        response_data   : dict[str, Any] | None,
        exchange_status : str,
        http_status     : int,
        latency_ms      : int,
        error_code      : str | None = None,
        error_message   : str | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_FINISH_FLOW_EXCHANGE,
            {
                "exchange_id"     : exchange_id,
                "response_data"   : (
                    _canonical_json(response_data)
                    if ( response_data is not None ) else None
                ),
                "exchange_status" : exchange_status,
                "http_status"     : http_status,
                "latency_ms"      : latency_ms,
                "error_code"      : error_code,
                "error_message"   : error_message,
                "secret_key"      : get_encryption_key(),
            },
        )
    
    async def complete_flow_session(
        self,
        flow_token_hash   : str,
        completion_message: int,
        completion_data   : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_COMPLETE_FLOW_SESSION,
            {
                "flow_token_hash"    : flow_token_hash,
                "completion_message" : completion_message,
                "completion_data"    : _canonical_json(completion_data),
                "secret_key"         : get_encryption_key(),
            },
        )
    
    async def get_latest_flow_endpoint_availability(
        self,
        waba_id : str,
        flow_id : str,
    ) -> dict[str, Any] | None :
        """
        Return the last matching availability notification from the webhook audit.
        Returns None when no matching payload has been received.
        """
        return await self._fetch_one(
            SQL_GET_LATEST_FLOW_ENDPOINT_AVAILABILITY,
            { "waba_id" : waba_id, "flow_id" : flow_id },
        )
    
    async def insert_flow_event(
        self,
        *,
        payload    : int,
        event_type : str,
        event_data : dict[str, Any],
        waba_id    : str | None = None,
        flow_id    : str | None = None,
        event_at   : datetime | None = None,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_INSERT_FLOW_EVENT,
            {
                "payload"    : payload,
                "waba_id"    : waba_id,
                "flow_id"    : flow_id,
                "event_type" : event_type,
                "event_data" : Jsonb(event_data),
                "event_at"   : event_at,
            },
        )
    
    # -------------------------------------------------------------------------------------
    # CONTACT LEASES
    
    async def update_contact_burst_score(
        self,
        *,
        queue_row_id       : int,
        owner_token        : UUID | str,
        response_delay     : float,
        max_response_delay : float,
        burst_decay_period : timedelta,
    ) -> dict[str, Any] | None :
        """
        Record one arrival's burst score, or return its existing history on retry. \\
        Returns None for echoes, history, or messages suppressed by echo silence.
        Requires an active contact lease; locks it until score and history commit.
        """
        params = {
            "queue_row_id"       : queue_row_id,
            "response_delay"     : response_delay,
            "max_response_delay" : max_response_delay,
            "decay_seconds"      : burst_decay_period.total_seconds(),
        }
        async with async_pooled_connection(self.database_url) as conn :
            cursor = await conn.execute(
                SQL_LOCK_BURST_SCORE_CONTACT,
                {
                    "queue_row_id" : queue_row_id,
                    "owner_token"  : owner_token,
                },
            )
            lease = await cursor.fetchone()
            if not lease :
                raise RuntimeError(
                    f"In {here()}: Contact lease expired before scoring"
                )
            cursor = await conn.execute( SQL_UPDATE_CONTACT_BURST_SCORE, params)
            row    = await cursor.fetchone()
        
        return dict(row) if row else None

    async def acquire_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_ACQUIRE_CONTACT_LEASE,
            { "contact" : contact, "owner_token" : owner_token },
        )
    
    async def renew_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> dict[str, Any] | None :
        
        return await self._fetch_one(
            SQL_RENEW_CONTACT_LEASE,
            { "contact" : contact, "owner_token" : owner_token },
        )
    
    async def release_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> bool :
        
        row = await self._fetch_one(
            SQL_RELEASE_CONTACT_LEASE,
            { "contact" : contact, "owner_token" : owner_token },
        )
        return bool(row)
    
    # -------------------------------------------------------------------------------------
    # CASE HANDLER DATA
    
    async def get_agent_contexts(
        self,
        case_manifest : int,
    ) -> dict[str, list[int]] :
        """
        Return each current agent context as ordered case-message IDs.
        """
        rows = await self._fetch_all(
            SQL_GET_AGENT_CONTEXTS,
            { "case_manifest" : case_manifest },
        )
        
        contexts : dict[str, list[int]] = {}
        for row in rows :
            contexts.setdefault( row["agent_name"], []).append(row["case_message"])
        
        return contexts
    
    async def _message_ids(
        self,
        case_id : int,
    ) -> list[int] :
        
        rows = await self._fetch_all(
            SQL_GET_CASE_MESSAGE_IDS,
            { "case_id" : case_id },
        )
        return [ row["id"] for row in rows ]
    
    async def insert_case_manifest(
        self,
        contact       : int,
        machine_state : str | None,
        agent_names   : list[str] | None = None,
        *,
        route_by_phone_number  : int | None = None,
        route_by_contact       : int | None = None,
        invocation_handler_key : str | None = None,
    ) -> CaseManifest | None :
        
        row = await self._fetch_one(
            SQL_INSERT_CASE_MANIFEST,
            {
                "route_by_phone_number"  : route_by_phone_number,
                "route_by_contact"       : route_by_contact,
                "contact"                : contact,
                "invocation_handler_key" : invocation_handler_key,
                "machine_state"          : machine_state,
                "agent_names"            : agent_names or [],
            },
        )
        return _manifest_from_row(row)
    
    async def get_case_manifest(
        self,
        case_id    : int,
        contact    : int,
        *,
        invocation : int | None = None,
    ) -> CaseManifest | None :
        
        row = await self._fetch_one(
            SQL_GET_CASE_MANIFEST,
            {
                "case_id"    : case_id,
                "contact"    : contact,
                "invocation" : invocation,
            },
        )
        ids = await self._message_ids(case_id) if row else []
        
        return _manifest_from_row( row, ids)
    
    async def get_open_case_manifest(
        self,
        contact : int,
    ) -> CaseManifest | None :
        
        row = await self._fetch_one(
            SQL_GET_OPEN_CASE_MANIFEST,
            { "contact" : contact },
        )
        ids = await self._message_ids(row["id"]) if row else []
        
        return _manifest_from_row( row, ids)
    
    async def update_case_manifest(
        self,
        manifest : CaseManifest,
    ) -> CaseManifest | None :
        
        row = await self._fetch_one(
            SQL_UPDATE_CASE_MANIFEST,
            {
                "case_id"        : manifest.id,
                "contact"        : manifest.contact,
                "invocation"     : manifest.invocation,
                "is_open"        : manifest.is_open,
                "machine_state"  : manifest.machine_state,
                "silenced_until" : manifest.silenced_until,
            },
        )
        return _manifest_from_row( row, manifest.message_ids)
    
    async def case_handler_message_exists(
        self,
        api_inbound_msg_id : int,
    ) -> bool :
        
        row = await self._fetch_one(
            SQL_CASE_HANDLER_MESSAGE_EXISTS,
            { "api_inbound_msg_id" : api_inbound_msg_id },
        )
        return bool(row)
    
    async def insert_case_handler_message(
        self,
        case_id       : int,
        message       : Message,
        machine_state : str | None,
        agent_contexts_to_clear  : list[str] | None = None,
        agent_contexts_to_append : list[str] | None = None,
        silenced_until           : datetime  | None = None,
    ) -> Message | None :
        
        row = await self._fetch_one(
            SQL_INSERT_CASE_HANDLER_MESSAGE,
            {
                "case_id"        : case_id,
                "ts"             : message.ts,
                "basemodel"      : message.basemodel,
                "origin"         : message.origin,
                "data"           : _message_data(message),
                "machine_state"  : machine_state,
                "silenced_until" : silenced_until,
                "agent_contexts_to_clear"  : agent_contexts_to_clear or [],
                "agent_contexts_to_append" : agent_contexts_to_append or [],
            },
        )
        return _message_from_row(row)
    
    async def get_case_handler_message(
        self,
        case_id    : int,
        message_id : int,
    ) -> Message | None :
        
        row = await self._fetch_one(
            SQL_GET_CASE_HANDLER_MESSAGE,
            { "case_id" : case_id, "message_id" : message_id },
        )
        return _message_from_row(row)
    
    async def get_case_handler_messages(
        self,
        case_id : int,
    ) -> list[Message] :
        
        rows = await self._fetch_all(
            SQL_GET_CASE_HANDLER_MESSAGES,
            { "case_id" : case_id },
        )
        return [
            message for row in rows if ( message := _message_from_row(row) )
        ]
    
    async def link_case_handler_to_api(
        self,
        case_handler_msg_id : int,
        api_inbound_msg_id  : int | None = None,
        api_outbound_msg_id : int | None = None,
    ) -> dict[str, Any] | None :
        """
        Link one side of the API boundary.
        
        None can mean an idempotent duplicate or a rejected conflicting mapping;
        callers that need to distinguish those cases must inspect existing links.
        """
        return await self._fetch_one(
            SQL_LINK_CASE_HANDLER_TO_API,
            {
                "case_handler_msg_id" : case_handler_msg_id,
                "api_inbound_msg_id"  : api_inbound_msg_id,
                "api_outbound_msg_id" : api_outbound_msg_id,
            },
        )
    
    async def get_case_handler_media(
        self,
        case_handler_msg_id : int,
    ) -> list[dict[str, Any]] :
        
        return await self._fetch_all(
            SQL_GET_CASE_HANDLER_MEDIA,
            { "case_handler_msg_id" : case_handler_msg_id },
        )
