"""
Supabase-backed queue for normalized inbound WhatsApp messages.
"""

import json

from collections.abc import Collection
from contextlib import asynccontextmanager
from datetime import (
    UTC,
    datetime,
)
from pathlib import Path
from pydantic import (
    TypeAdapter,
    ValidationError,
)
from typing import (
    Any,
    AsyncIterator,
    TypedDict,
)
from uuid import (
    UUID,
    uuid4,
)

from sofia_utils.printing import get_qualname as here
from sofia_utils.psycopg import (
    close_async_database_connection_pool,
    load_sql_script,
    open_async_database_connection_pool,
)
from sofia_utils.pydantic import NO_WS_str

from .io_models import (
    WhatsApp_IB_Contact,
    WhatsApp_IB_FlowEvent,
    WhatsApp_IB_Message,
    WhatsApp_IB_MessageEcho,
    WhatsApp_IB_Payload,
    WhatsApp_IB_Value,
)
from .flows import flow_token_hash
from .supabase import (
    AsyncSupabaseStorage,
    SyncSupabaseStorage,
    async_pooled_connection,
    get_database_url,
    sync_pooled_conection,
)


DEFAULT_MAX_RETRIES = 4

SQL_DIR = Path(__file__).parent / "sql"

SQL_CLAIM_NEXT             = load_sql_script(
    SQL_DIR / "claim_next_case_handler_message.sql"
)
SQL_CLAIM_NEXT_FOR_CONTACT = load_sql_script(
    SQL_DIR / "claim_next_case_handler_message_for_contact.sql"
)
SQL_LOCK_PAYLOAD     = load_sql_script( SQL_DIR / "lock_inbound_payload.sql")
SQL_ENQUEUE          = load_sql_script( SQL_DIR / "enqueue_case_handler_message.sql")
SQL_HAS_PENDING_ECHO = load_sql_script( SQL_DIR / "has_pending_message_echo.sql")
SQL_MARK_DONE        = load_sql_script( SQL_DIR / "mark_case_handler_message_done.sql")
SQL_MARK_ERROR       = load_sql_script( SQL_DIR / "mark_case_handler_message_error.sql")


def _validate_fallback_handler_key(
    fallback_handler_key : str | None,
) -> str | None :
    """
    Accept a fallback route key, or None to claim only explicitly routed messages.
    """
    if fallback_handler_key is None :
        return None
    
    try :
        return TypeAdapter(NO_WS_str).validate_python(fallback_handler_key)
    except ValidationError :
        raise ValueError(
            f"In {here()}: Invalid argument 'fallback_handler_key'"
        )


def _claimed_handler_keys(
    fallback_handler_key : str | None,
    handler_keys         : Collection[str] | None,
) -> list[str] :
    """
    Resolve the keys a claim may take. \\
    Returns:
        The supplied keys, or the fallback key when no list is supplied.
        An empty list when the fallback is null and no keys were supplied.
    """
    if handler_keys is None :
        if fallback_handler_key is None :
            return []
        return [ fallback_handler_key ]
    
    return sorted(set(handler_keys))


class PayloadEnqueueResult (TypedDict) :
    """
    Outcome of auditing and enqueueing one webhook payload.
    """
    stored   : bool
    enqueued : bool


def _message_data(
    message : WhatsApp_IB_Message | WhatsApp_IB_MessageEcho,
) -> dict[ str, Any] :
    """
    Return message-specific data stored outside normalized columns.
    """
    return message.model_dump(
        mode         = "json",
        by_alias     = True,
        exclude_none = True,
        exclude      = {
            "user",
            "user_id",
            "id",
            "timestamp",
            "type",
            "history_context",
        },
    )


def _value_contact( value : WhatsApp_IB_Value) -> WhatsApp_IB_Contact :
    """
    Return the contact represented by one WhatsApp change value.
    """
    if value.contacts :
        return value.contacts[0]
    if value.messages :
        message = value.messages[0]
        return WhatsApp_IB_Contact(
            wa_id   = message.user,
            user_id = message.user_id,
        )
    if value.message_echoes :
        message = value.message_echoes[0]
        return WhatsApp_IB_Contact(
            wa_id   = message.to,
            user_id = message.to_user_id,
        )
    if value.statuses :
        message_status = value.statuses[0]
        return WhatsApp_IB_Contact(
            wa_id   = message_status.recipient_id,
            user_id = message_status.recipient_user_id,
        )
    
    raise RuntimeError(f"In {here()}: WhatsApp value has no contact identity")


def _timestamp(
    value        : int | str,
    milliseconds : bool = False,
) -> datetime :
    
    timestamp = int(value)
    if milliseconds :
        timestamp /= 1000
    
    return datetime.fromtimestamp( timestamp, UTC)


def _validation_errors( ex : ValidationError) -> list[dict[str, Any]] :
    
    return json.loads(ex.json(include_url = False))


def _requires_normalization(
    payload    : WhatsApp_IB_Payload,
    incomplete : bool,
) -> bool :
    """
    Resume incomplete normalization and replay idempotent Embedded Signup data syncs.
    """
    return incomplete or any(
        change.field in { "history", "smb_app_state_sync" }
        for item in payload.entry
        for change in item.changes
    )


class WhatsAppDatabaseQueue :
    """
    Sequential inbound-message queue.
    """
    
    def __init__(
        self,
        database_url         : str | None = None,
        fallback_handler_key : str | None = "default",
    ) -> None :
        
        self.max_retries  = DEFAULT_MAX_RETRIES
        self.database_url = database_url or get_database_url()
        self.storage      = SyncSupabaseStorage(self.database_url)
        self.fallback_handler_key = _validate_fallback_handler_key(
            fallback_handler_key,
        )
        
        return
    
    def _fetch_one(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        with sync_pooled_conection(self.database_url) as conn :
            row = conn.execute( sql, params).fetchone()
        
        return dict(row) if row else None
    
    def _execute(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> None :
        
        with sync_pooled_conection(self.database_url) as conn :
            conn.execute( sql, params)
        
        return
    
    def _enqueue_message( self, msg_id : str) -> bool :
        
        return bool(
            self._fetch_one(
                SQL_ENQUEUE,
                { "msg_id" : msg_id },
            )
        )

    def _persist_history(
        self,
        payload_id : int,
        waba_id    : str,
        value      : WhatsApp_IB_Value,
    ) -> None :
        """
        Persist history chunks without adding their messages to the live queue.
        NOTE:
        Media with no stored placeholder is still history and stays off the live queue.
        Its chunk is anchored at zero progress, which does not complete the sync, and its lookaside URL is expired.
        """
        business = self.storage.upsert_business(
            waba_id              = waba_id,
            phone_number_id      = value.metadata.phone_number_id,
            display_phone_number = value.metadata.display_phone_number,
        )
        if not business :
            raise RuntimeError(f"In {here()}: Unable to persist business")

        for history_index, history in enumerate(value.history) :
            metadata = history.metadata
            errors   = [
                error.model_dump( mode = "json")
                for error in history.errors
            ] or None
            chunk = self.storage.insert_history_chunk(
                phone_number = business["id"],
                payload      = payload_id,
                history_index = history_index,
                phase         = metadata.phase if metadata else None,
                chunk_order   = metadata.chunk_order if metadata else None,
                progress      = metadata.progress if metadata else None,
                errors        = errors,
            )
            if not chunk :
                raise RuntimeError(
                    f"In {here()}: Unable to persist history chunk"
                )

            for thread in history.threads :
                contact = self.storage.upsert_contact(
                    business = business["id"],
                    wa_id    = thread.id,
                    user_id  = None,
                )
                if not contact :
                    raise RuntimeError(
                        f"In {here()}: Unable to persist contact"
                    )

                for message in thread.messages :
                    self.storage.insert_inbound_message(
                        contact         = contact["id"],
                        payload         = payload_id,
                        is_echo         = (
                            message.user == value.metadata.display_phone_number
                        ),
                        msg_id          = message.id,
                        msg_ts          = _timestamp(message.timestamp),
                        msg_type        = message.type,
                        msg_data        = _message_data(message),
                        history_chunk   = chunk["id"],
                        history_context = message.history_context.model_dump(
                            mode = "json"
                        ),
                    )

        media_chunk = None
        for message in value.messages :
            existing = self.storage.get_inbound_message(message.id)
            if existing and ( existing.get("history_chunk") is not None ) :
                contact_id      = existing["contact"]
                message_payload = existing["payload"]
                is_echo         = existing["is_echo"]
                history_chunk   = existing["history_chunk"]
                history_context = existing["history_context"]
            elif existing :
                raise RuntimeError(
                    f"In {here()}: History media '{message.id}' "
                    f"is not attached to a history chunk"
                )
            else :
                contact = self.storage.upsert_contact(
                    business = business["id"],
                    wa_id    = message.user,
                    user_id  = message.user_id,
                )
                if not contact :
                    raise RuntimeError(
                        f"In {here()}: Unable to persist contact"
                    )
                if media_chunk is None :
                    media_chunk = self.storage.insert_history_chunk(
                        phone_number  = business["id"],
                        payload       = payload_id,
                        history_index = len(value.history),
                        phase         = 0,
                        chunk_order   = 0,
                        progress      = 0,
                        errors        = None,
                    )
                    if not media_chunk :
                        raise RuntimeError(
                            f"In {here()}: Unable to persist history chunk"
                        )
                contact_id      = contact["id"]
                message_payload = payload_id
                is_echo         = (
                    message.user == value.metadata.display_phone_number
                )
                history_chunk   = media_chunk["id"]
                history_context = None

            self.storage.insert_inbound_message(
                contact         = contact_id,
                payload         = message_payload,
                is_echo         = is_echo,
                msg_id          = message.id,
                msg_ts          = _timestamp(message.timestamp),
                msg_type        = message.type,
                msg_data        = _message_data(message),
                history_chunk   = history_chunk,
                history_context = history_context,
            )

        return
    
    def _persist_smb_app_contacts(
        self,
        waba_id : str,
        value   : WhatsApp_IB_Value,
    ) -> None :
        """
        Persist WhatsApp Business app address-book changes.
        """
        business = self.storage.upsert_business(
            waba_id              = waba_id,
            phone_number_id      = value.metadata.phone_number_id,
            display_phone_number = value.metadata.display_phone_number,
        )
        if not business :
            raise RuntimeError(f"In {here()}: Unable to persist business")
        
        for state in value.state_sync :
            contact = self.storage.upsert_contact(
                business = business["id"],
                wa_id    = state.contact.phone_number,
                user_id  = None,
            )
            if not contact :
                raise RuntimeError(f"In {here()}: Unable to persist contact")
            
            smb_contact = self.storage.upsert_smb_app_contact(
                phone_number = business["id"],
                contact      = contact["id"],
                full_name    = state.contact.full_name,
                first_name   = state.contact.first_name,
                is_active    = ( state.action == "add" ),
                changed_at   = _timestamp(
                    state.metadata.timestamp,
                    milliseconds = True,
                ),
            )
            if not smb_contact :
                raise RuntimeError(
                    f"In {here()}: Unable to persist SMB app contact"
                )
        
        if not self.storage.complete_smb_app_contact_sync(business["id"]) :
            raise RuntimeError(
                f"In {here()}: Unable to complete SMB app contact sync"
            )
        
        return
    
    def _persist_valid_payload(
        self,
        payload_id : int,
        payload    : WhatsApp_IB_Payload,
    ) -> bool :
        """
        Normalize a validated payload and enqueue newly persisted messages.
        """
        enqueued = False
        
        for item_index, item in enumerate(payload.entry) :
            
            item_ts = _timestamp(item.time) if item.time is not None else None
            
            for change_index, change in enumerate(item.changes) :
                
                value = change.value
                
                if (
                    ( change.field == "flows"               ) and
                    isinstance( value, WhatsApp_IB_FlowEvent)
                ) :
                    event_data = value.model_dump( mode = "json")
                    self.storage.insert_flow_event(
                        payload    = payload_id,
                        waba_id    = item.id,
                        flow_id    = value.flow_id,
                        event_type = value.event,
                        event_data = event_data,
                    )
                    continue

                elif (
                    ( change.field == "smb_app_state_sync"    ) and
                    isinstance( value, WhatsApp_IB_Value       )
                ) :
                    self._persist_smb_app_contacts( item.id, value)
                    continue
                
                elif (
                    ( change.field == "history"              ) and
                    isinstance( value, WhatsApp_IB_Value      )
                ) :
                    self._persist_history( payload_id, item.id, value)
                    continue
                
                elif not (
                    ( change.field in { "messages", "smb_message_echoes" } ) and
                    isinstance( value, WhatsApp_IB_Value) 
                ) :
                    continue
                
                business = self.storage.upsert_business(
                    waba_id              = item.id,
                    phone_number_id      = value.metadata.phone_number_id,
                    display_phone_number = value.metadata.display_phone_number,
                )
                if not business :
                    raise RuntimeError(f"In {here()}: Unable to persist business")
                
                contact_model = _value_contact(value)
                contact       = self.storage.upsert_contact(
                    business = business["id"],
                    wa_id    = contact_model.wa_id,
                    user_id  = contact_model.user_id,
                )
                if not contact :
                    raise RuntimeError(f"In {here()}: Unable to persist contact")
                
                if contact_model.profile :
                    profile = self.storage.upsert_contact_profile(
                        contact          = contact["id"],
                        profile_name     = contact_model.profile.name,
                        profile_username = contact_model.profile.username,
                    )
                    if not profile :
                        raise RuntimeError(
                            f"In {here()}: Unable to persist contact profile"
                        )
                
                payload_row = self.storage.update_inbound_payload_metadata(
                    payload_id   = payload_id,
                    contact      = contact["id"],
                    item_index   = item_index,
                    item_ts      = item_ts,
                    change_index = change_index,
                )
                if not payload_row :
                    raise RuntimeError(
                        f"In {here()}: Unable to update inbound payload metadata"
                    )
                
                messages = [ ( message, False) for message in value.messages ]
                messages.extend(
                    ( message, True) for message in value.message_echoes
                )
                for message, is_echo in messages :
                    message_row = self.storage.insert_inbound_message(
                        contact  = contact["id"],
                        payload  = payload_row["id"],
                        is_echo  = is_echo,
                        msg_id   = message.id,
                        msg_ts   = _timestamp(message.timestamp),
                        msg_type = message.type,
                        msg_data = _message_data(message),
                    )
                    if not message_row :
                        message_row = self.storage.get_inbound_message(message.id)
                    # Notifications remain auditable without invoking a chatbot.
                    if (
                        ( message.type == "system" ) or
                        ( message.errors           )
                    ) :
                        continue
                    if (
                        message_row                                  and
                        ( message_row["contact"] == contact["id"]  ) and
                        ( message_row.get("history_chunk") is None )
                    ) :
                        flow_reply = (
                            message.interactive.nfm_reply
                            if message.interactive else None
                        )
                        if flow_reply :
                            response   = flow_reply.response
                            flow_token = response.get("flow_token")
                            if isinstance( flow_token, str) and flow_token :
                                self.storage.complete_flow_session(
                                    flow_token_hash(flow_token),
                                    message_row["id"],
                                    response,
                                )
                        enqueued = self._enqueue_message(message.id) or enqueued
                
                for message_status in value.statuses :
                    status_row = self.storage.insert_status(
                        payload      = payload_row["id"],
                        msg_id       = message_status.id,
                        msg_status   = message_status.status,
                        status_ts    = _timestamp(message_status.timestamp),
                        conversation = (
                            message_status.conversation.model_dump( mode = "json")
                            if message_status.conversation else None
                        ),
                        pricing = (
                            message_status.pricing.model_dump( mode = "json")
                            if message_status.pricing else None
                        ),
                        errors = (
                            [
                                error.model_dump( mode = "json")
                                for error in message_status.errors
                            ]
                            if message_status.errors else None
                        ),
                    )
                    if not status_row :
                        raise RuntimeError(
                            f"In {here()}: Unable to persist message status"
                        )
        
        return enqueued
    
    def enqueue( self, data : dict[str, Any]) -> PayloadEnqueueResult :
        """
        Audit, validate, normalize, and enqueue one webhook payload.
        """
        raw_payload = self.storage.insert_inbound_payload(data)
        
        if not raw_payload or raw_payload.get("id") is None :
            raise RuntimeError(f"In {here()}: Unable to persist inbound payload")
        
        payload_id = int(raw_payload["id"])
        stored     = bool(raw_payload.get("inserted"))
        
        try :
            payload = WhatsApp_IB_Payload.model_validate(data)
        
        except ValidationError as ex :
            invalid = self.storage.mark_inbound_payload_invalid(
                payload_id,
                _validation_errors(ex),
            )
            if not invalid :
                raise RuntimeError(
                    f"In {here()}: Unable to persist payload validation errors"
                ) from ex
            raise
        
        with sync_pooled_conection(self.database_url) :
            
            locked = self._fetch_one(
                SQL_LOCK_PAYLOAD,
                { "payload_id" : payload_id },
            )
            if not locked :
                raise RuntimeError(f"In {here()}: Inbound payload disappeared")
            
            normalize = _requires_normalization( payload, not locked["validated"])
            enqueued  = (
                self._persist_valid_payload( payload_id, payload)
                if normalize else False
            )
            if normalize :
                valid = self.storage.mark_inbound_payload_valid(payload_id)
                if not valid :
                    raise RuntimeError(
                        f"In {here()}: Unable to mark inbound payload as valid"
                    )
        
        return {
            "stored"   : stored,
            "enqueued" : enqueued,
        }
    
    def claim_next(
        self,
        handler_keys : Collection[str] | None = None,
    ) -> dict[ str, Any] | None :
        """
        Atomically claim one message and its contact lease.
        """
        claimed_keys = _claimed_handler_keys(
            self.fallback_handler_key,
            handler_keys,
        )
        if not claimed_keys :
            return None
        
        owner_token = uuid4()
        queue_row   = self._fetch_one(
            SQL_CLAIM_NEXT,
            {
                "owner_token"          : owner_token,
                "handler_keys"         : claimed_keys,
                "fallback_handler_key" : self.fallback_handler_key,
                "max_retries"          : self.max_retries,
            },
        )
        if not queue_row :
            return None
        
        message_row = self.storage.get_inbound_message(queue_row["msg_id"])
        if not message_row :
            self.mark_error( queue_row["row_id"], owner_token = owner_token)
            self.storage.release_contact_lease(
                queue_row["contact"],
                owner_token,
            )
            raise RuntimeError(
                f"In {here()}: Queued WhatsApp message "
                f"'{queue_row['msg_id']}' was not found"
            )
        
        return {
            **message_row,
            "row_id"                  : queue_row["row_id"],
            "route_by_phone_number"   : queue_row["route_by_phone_number"],
            "route_by_contact"        : queue_row["route_by_contact"],
            "handler_key"             : queue_row["handler_key"],
            "msg_status"              : queue_row["msg_status"],
            "owner_token"             : owner_token,
            "ingested_at"             : queue_row["ingested_at"],
            "response_due_at"         : queue_row["response_due_at"],
            "case_stale_hours"           : queue_row["case_stale_hours"],
            "response_delay_seconds"     : queue_row["response_delay_seconds"],
            "max_response_delay_seconds" : queue_row["max_response_delay_seconds"],
            "burst_decay_minutes"        : queue_row["burst_decay_minutes"],
            "silence_timeout_minutes"    : queue_row.get("silence_timeout_minutes"),
        }
    
    def has_pending_echo( self, contact : int, after_row_id : int) -> bool :
        """
        Return whether a newer message echo is waiting for this contact.
        """
        return bool(
            self._fetch_one(
                SQL_HAS_PENDING_ECHO,
                { "contact" : contact, "after_row_id" : after_row_id },
            )
        )
    
    def claim_next_for_contact(
        self,
        contact      : int,
        owner_token  : UUID | str,
        after_row_id : int,
        handler_keys : Collection[str] | None = None,
    ) -> dict[ str, Any] | None :
        """
        Claim the next message for a contact using its existing active lease.
        """
        claimed_keys = _claimed_handler_keys(
            self.fallback_handler_key,
            handler_keys,
        )
        if not claimed_keys :
            return None
        
        queue_row = self._fetch_one(
            SQL_CLAIM_NEXT_FOR_CONTACT,
            {
                "contact"              : contact,
                "owner_token"          : owner_token,
                "after_row_id"         : after_row_id,
                "handler_keys"         : claimed_keys,
                "fallback_handler_key" : self.fallback_handler_key,
                "max_retries"          : self.max_retries,
            },
        )
        if not queue_row :
            return None
        
        message_row = self.storage.get_inbound_message(queue_row["msg_id"])
        if not message_row :
            self.mark_error( queue_row["row_id"], owner_token = owner_token)
            raise RuntimeError(
                f"In {here()}: Queued WhatsApp message "
                f"'{queue_row['msg_id']}' was not found"
            )
        
        return {
            **message_row,
            "row_id"                  : queue_row["row_id"],
            "route_by_phone_number"   : queue_row["route_by_phone_number"],
            "route_by_contact"        : queue_row["route_by_contact"],
            "handler_key"             : queue_row["handler_key"],
            "msg_status"              : queue_row["msg_status"],
            "owner_token"             : owner_token,
            "ingested_at"             : queue_row["ingested_at"],
            "response_due_at"         : queue_row["response_due_at"],
            "case_stale_hours"           : queue_row["case_stale_hours"],
            "response_delay_seconds"     : queue_row["response_delay_seconds"],
            "max_response_delay_seconds" : queue_row["max_response_delay_seconds"],
            "burst_decay_minutes"        : queue_row["burst_decay_minutes"],
            "silence_timeout_minutes"    : queue_row.get("silence_timeout_minutes"),
        }

    def mark_done(
        self,
        row_id : int,
        *,
        owner_token     : UUID | str,
        ingested        : bool = False,
        response_due_at : datetime | None = None,
    ) -> bool :
        """
        Commit ingestion/debounce state or finish a response under the contact lease.
        """
        row = self._fetch_one(
            SQL_MARK_DONE,
            {
                "row_id"          : row_id,
                "owner_token"     : owner_token,
                "ingested"        : ingested,
                "response_due_at" : response_due_at,
            },
        )
        if not row :
            raise RuntimeError("Contact lease lost before queue completion")
        
        return True
    
    def mark_error(
        self,
        row_id : int,
        *,
        owner_token : UUID | str,
    ) -> bool :
        """
        Schedule a bounded retry without allowing a stale owner to change the row.
        """
        row = self._fetch_one(
            SQL_MARK_ERROR,
            { "row_id" : row_id, "owner_token" : owner_token },
        )
        return bool(row)

    def release_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> bool :
        """
        Release the lease associated with a claimed queue row.
        """
        return self.storage.release_contact_lease( contact, owner_token)


class AsyncWhatsAppDatabaseQueue :
    """
    Asynchronous inbound-message queue.
    """
    
    def __init__(
        self,
        database_url         : str | None = None,
        fallback_handler_key : str | None = None,
    ) -> None :
        
        self.max_retries  = DEFAULT_MAX_RETRIES
        self.database_url = database_url or get_database_url()
        self.storage      = AsyncSupabaseStorage(self.database_url)
        self.fallback_handler_key = _validate_fallback_handler_key(
            fallback_handler_key,
        )
        
        return

    @asynccontextmanager
    async def connection_pool(self) -> AsyncIterator[None] :
        """
        Open the async database pool for the queue's lifetime.
        """
        await open_async_database_connection_pool(self.database_url)

        try :
            yield

        finally :
            await close_async_database_connection_pool()

        return
    
    async def _fetch_one(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> dict[str, Any] | None :
        
        async with async_pooled_connection(self.database_url) as conn :
            cursor = await conn.execute( sql, params)
            row    = await cursor.fetchone()
        
        return dict(row) if row else None
    
    async def _execute(
        self,
        sql    : str,
        params : dict[str, Any],
    ) -> None :
        
        async with async_pooled_connection(self.database_url) as conn :
            await conn.execute( sql, params)
        
        return
    
    async def _enqueue_message( self, msg_id : str) -> bool :
        
        return bool(
            await self._fetch_one(
                SQL_ENQUEUE,
                { "msg_id" : msg_id },
            )
        )

    async def _persist_history(
        self,
        payload_id : int,
        waba_id    : str,
        value      : WhatsApp_IB_Value,
    ) -> None :
        """
        Persist history chunks without adding their messages to the live queue.
        NOTE:
        Media with no stored placeholder is still history and stays off the live queue.
        Its chunk is anchored at zero progress, which does not complete the sync, and its lookaside URL is expired.
        """
        business = await self.storage.upsert_business(
            waba_id              = waba_id,
            phone_number_id      = value.metadata.phone_number_id,
            display_phone_number = value.metadata.display_phone_number,
        )
        if not business :
            raise RuntimeError(f"In {here()}: Unable to persist business")

        for history_index, history in enumerate(value.history) :
            metadata = history.metadata
            errors   = [
                error.model_dump( mode = "json")
                for error in history.errors
            ] or None
            chunk = await self.storage.insert_history_chunk(
                phone_number = business["id"],
                payload      = payload_id,
                history_index = history_index,
                phase         = metadata.phase if metadata else None,
                chunk_order   = metadata.chunk_order if metadata else None,
                progress      = metadata.progress if metadata else None,
                errors        = errors,
            )
            if not chunk :
                raise RuntimeError(
                    f"In {here()}: Unable to persist history chunk"
                )

            for thread in history.threads :
                contact = await self.storage.upsert_contact(
                    business = business["id"],
                    wa_id    = thread.id,
                    user_id  = None,
                )
                if not contact :
                    raise RuntimeError(
                        f"In {here()}: Unable to persist contact"
                    )

                for message in thread.messages :
                    await self.storage.insert_inbound_message(
                        contact         = contact["id"],
                        payload         = payload_id,
                        is_echo         = (
                            message.user == value.metadata.display_phone_number
                        ),
                        msg_id          = message.id,
                        msg_ts          = _timestamp(message.timestamp),
                        msg_type        = message.type,
                        msg_data        = _message_data(message),
                        history_chunk   = chunk["id"],
                        history_context = message.history_context.model_dump(
                            mode = "json"
                        ),
                    )

        media_chunk = None
        for message in value.messages :
            existing = await self.storage.get_inbound_message(message.id)
            if existing and ( existing.get("history_chunk") is not None ) :
                contact_id      = existing["contact"]
                message_payload = existing["payload"]
                is_echo         = existing["is_echo"]
                history_chunk   = existing["history_chunk"]
                history_context = existing["history_context"]
            elif existing :
                raise RuntimeError(
                    f"In {here()}: History media '{message.id}' "
                    f"is not attached to a history chunk"
                )
            else :
                contact = await self.storage.upsert_contact(
                    business = business["id"],
                    wa_id    = message.user,
                    user_id  = message.user_id,
                )
                if not contact :
                    raise RuntimeError(
                        f"In {here()}: Unable to persist contact"
                    )
                if media_chunk is None :
                    media_chunk = await self.storage.insert_history_chunk(
                        phone_number  = business["id"],
                        payload       = payload_id,
                        history_index = len(value.history),
                        phase         = 0,
                        chunk_order   = 0,
                        progress      = 0,
                        errors        = None,
                    )
                    if not media_chunk :
                        raise RuntimeError(
                            f"In {here()}: Unable to persist history chunk"
                        )
                contact_id      = contact["id"]
                message_payload = payload_id
                is_echo         = (
                    message.user == value.metadata.display_phone_number
                )
                history_chunk   = media_chunk["id"]
                history_context = None

            await self.storage.insert_inbound_message(
                contact         = contact_id,
                payload         = message_payload,
                is_echo         = is_echo,
                msg_id          = message.id,
                msg_ts          = _timestamp(message.timestamp),
                msg_type        = message.type,
                msg_data        = _message_data(message),
                history_chunk   = history_chunk,
                history_context = history_context,
            )

        return
    
    async def _persist_smb_app_contacts(
        self,
        waba_id : str,
        value   : WhatsApp_IB_Value,
    ) -> None :
        """
        Persist WhatsApp Business app address-book changes.
        """
        business = await self.storage.upsert_business(
            waba_id              = waba_id,
            phone_number_id      = value.metadata.phone_number_id,
            display_phone_number = value.metadata.display_phone_number,
        )
        if not business :
            raise RuntimeError(f"In {here()}: Unable to persist business")
        
        for state in value.state_sync :
            contact = await self.storage.upsert_contact(
                business = business["id"],
                wa_id    = state.contact.phone_number,
                user_id  = None,
            )
            if not contact :
                raise RuntimeError(f"In {here()}: Unable to persist contact")
            
            smb_contact = await self.storage.upsert_smb_app_contact(
                phone_number = business["id"],
                contact      = contact["id"],
                full_name    = state.contact.full_name,
                first_name   = state.contact.first_name,
                is_active    = ( state.action == "add" ),
                changed_at   = _timestamp(
                    state.metadata.timestamp,
                    milliseconds = True,
                ),
            )
            if not smb_contact :
                raise RuntimeError(
                    f"In {here()}: Unable to persist SMB app contact"
                )
        
        if not await self.storage.complete_smb_app_contact_sync(business["id"]) :
            raise RuntimeError(
                f"In {here()}: Unable to complete SMB app contact sync"
            )
        
        return
    
    async def _persist_valid_payload(
        self,
        payload_id : int,
        payload    : WhatsApp_IB_Payload,
    ) -> bool :
        """
        Normalize a validated payload and enqueue newly persisted messages.
        """
        enqueued = False
        
        for item_index, item in enumerate(payload.entry) :
            
            item_ts = _timestamp(item.time) if item.time is not None else None
            
            for change_index, change in enumerate(item.changes) :
                
                value = change.value
                
                if (
                    ( change.field == "flows"               ) and
                    isinstance( value, WhatsApp_IB_FlowEvent)
                ) :
                    event_data = value.model_dump( mode = "json")
                    await self.storage.insert_flow_event(
                        payload    = payload_id,
                        waba_id    = item.id,
                        flow_id    = value.flow_id,
                        event_type = value.event,
                        event_data = event_data,
                    )
                    continue

                elif (
                    ( change.field == "smb_app_state_sync"    ) and
                    isinstance( value, WhatsApp_IB_Value       )
                ) :
                    await self._persist_smb_app_contacts( item.id, value)
                    continue
                
                elif (
                    ( change.field == "history"              ) and
                    isinstance( value, WhatsApp_IB_Value      )
                ) :
                    await self._persist_history( payload_id, item.id, value)
                    continue
                
                elif not (
                    ( change.field in { "messages", "smb_message_echoes" } ) and
                    isinstance( value, WhatsApp_IB_Value) 
                ) :
                    continue
                
                business = await self.storage.upsert_business(
                    waba_id              = item.id,
                    phone_number_id      = value.metadata.phone_number_id,
                    display_phone_number = value.metadata.display_phone_number,
                )
                if not business :
                    raise RuntimeError(f"In {here()}: Unable to persist business")
                
                contact_model = _value_contact(value)
                contact       = await self.storage.upsert_contact(
                    business = business["id"],
                    wa_id    = contact_model.wa_id,
                    user_id  = contact_model.user_id,
                )
                if not contact :
                    raise RuntimeError(f"In {here()}: Unable to persist contact")
                
                if contact_model.profile :
                    profile = await self.storage.upsert_contact_profile(
                        contact          = contact["id"],
                        profile_name     = contact_model.profile.name,
                        profile_username = contact_model.profile.username,
                    )
                    if not profile :
                        raise RuntimeError(
                            f"In {here()}: Unable to persist contact profile"
                        )
                
                payload_row = await self.storage.update_inbound_payload_metadata(
                    payload_id   = payload_id,
                    contact      = contact["id"],
                    item_index   = item_index,
                    item_ts      = item_ts,
                    change_index = change_index,
                )
                if not payload_row :
                    raise RuntimeError(
                        f"In {here()}: Unable to update inbound payload metadata"
                    )
                
                messages = [ ( message, False) for message in value.messages ]
                messages.extend(
                    ( message, True) for message in value.message_echoes
                )
                for message, is_echo in messages :
                    message_row = await self.storage.insert_inbound_message(
                        contact  = contact["id"],
                        payload  = payload_row["id"],
                        is_echo  = is_echo,
                        msg_id   = message.id,
                        msg_ts   = _timestamp(message.timestamp),
                        msg_type = message.type,
                        msg_data = _message_data(message),
                    )
                    if not message_row :
                        message_row = await self.storage.get_inbound_message(message.id)
                    # Notifications remain auditable without invoking a chatbot.
                    if (
                        ( message.type == "system" ) or
                        ( message.errors           )
                    ) :
                        continue
                    if (
                        message_row                                  and
                        ( message_row["contact"] == contact["id"]  ) and
                        ( message_row.get("history_chunk") is None )
                    ) :
                        flow_reply = (
                            message.interactive.nfm_reply
                            if message.interactive else None
                        )
                        if flow_reply :
                            response   = flow_reply.response
                            flow_token = response.get("flow_token")
                            if isinstance( flow_token, str) and flow_token :
                                await self.storage.complete_flow_session(
                                    flow_token_hash(flow_token),
                                    message_row["id"],
                                    response,
                                )
                        enqueued = await self._enqueue_message(message.id) or enqueued
                
                for message_status in value.statuses :
                    status_row = await self.storage.insert_status(
                        payload      = payload_row["id"],
                        msg_id       = message_status.id,
                        msg_status   = message_status.status,
                        status_ts    = _timestamp(message_status.timestamp),
                        conversation = (
                            message_status.conversation.model_dump( mode = "json")
                            if message_status.conversation else None
                        ),
                        pricing = (
                            message_status.pricing.model_dump( mode = "json")
                            if message_status.pricing else None
                        ),
                        errors = (
                            [
                                error.model_dump( mode = "json")
                                for error in message_status.errors
                            ]
                            if message_status.errors else None
                        ),
                    )
                    if not status_row :
                        raise RuntimeError(
                            f"In {here()}: Unable to persist message status"
                        )
        
        return enqueued
    
    async def enqueue( self, data : dict[str, Any]) -> PayloadEnqueueResult :
        """
        Audit, validate, normalize, and enqueue one webhook payload.
        """
        raw_payload = await self.storage.insert_inbound_payload(data)
        
        if not raw_payload or raw_payload.get("id") is None :
            raise RuntimeError(f"In {here()}: Unable to persist inbound payload")
        
        payload_id = int(raw_payload["id"])
        stored     = bool(raw_payload.get("inserted"))
        
        try :
            payload = WhatsApp_IB_Payload.model_validate(data)
        except ValidationError as ex :
            invalid = await self.storage.mark_inbound_payload_invalid(
                payload_id,
                _validation_errors(ex),
            )
            if not invalid :
                raise RuntimeError(
                    f"In {here()}: Unable to persist payload validation errors"
                ) from ex
            raise
        
        async with async_pooled_connection(self.database_url) :
            
            locked = await self._fetch_one(
                SQL_LOCK_PAYLOAD,
                { "payload_id" : payload_id },
            )
            if not locked :
                raise RuntimeError(f"In {here()}: Inbound payload disappeared")
            
            normalize = _requires_normalization( payload, not locked["validated"])
            enqueued  = (
                await self._persist_valid_payload( payload_id, payload)
                if normalize else False
            )
            if normalize :
                valid = await self.storage.mark_inbound_payload_valid(payload_id)
                if not valid :
                    raise RuntimeError(
                        f"In {here()}: Unable to mark inbound payload as valid"
                    )
        
        return {
            "stored"   : stored,
            "enqueued" : enqueued,
        }
    
    async def claim_next(
        self,
        handler_keys : Collection[str] | None = None,
    ) -> dict[ str, Any] | None :
        """
        Atomically claim one message and its contact lease.
        """
        claimed_keys = _claimed_handler_keys(
            self.fallback_handler_key,
            handler_keys,
        )
        if not claimed_keys :
            return None
        
        owner_token = uuid4()
        queue_row   = await self._fetch_one(
            SQL_CLAIM_NEXT,
            {
                "owner_token"          : owner_token,
                "handler_keys"         : claimed_keys,
                "fallback_handler_key" : self.fallback_handler_key,
                "max_retries"          : self.max_retries,
            },
        )
        if not queue_row :
            return None
        
        message_row = await self.storage.get_inbound_message(queue_row["msg_id"])
        if not message_row :
            await self.mark_error( queue_row["row_id"], owner_token = owner_token)
            await self.storage.release_contact_lease(
                queue_row["contact"],
                owner_token,
            )
            raise RuntimeError(
                f"In {here()}: Queued WhatsApp message "
                f"'{queue_row['msg_id']}' was not found"
            )
        
        return {
            **message_row,
            "row_id"                  : queue_row["row_id"],
            "route_by_phone_number"   : queue_row["route_by_phone_number"],
            "route_by_contact"        : queue_row["route_by_contact"],
            "handler_key"             : queue_row["handler_key"],
            "msg_status"              : queue_row["msg_status"],
            "owner_token"             : owner_token,
            "ingested_at"             : queue_row["ingested_at"],
            "response_due_at"         : queue_row["response_due_at"],
            "case_stale_hours"           : queue_row["case_stale_hours"],
            "response_delay_seconds"     : queue_row["response_delay_seconds"],
            "max_response_delay_seconds" : queue_row["max_response_delay_seconds"],
            "burst_decay_minutes"        : queue_row["burst_decay_minutes"],
            "silence_timeout_minutes"    : queue_row.get("silence_timeout_minutes"),
        }
    
    async def has_pending_echo(
        self,
        contact      : int,
        after_row_id : int,
    ) -> bool :
        """
        Return whether a newer message echo is waiting for this contact.
        """
        row = await self._fetch_one(
            SQL_HAS_PENDING_ECHO,
            { "contact" : contact, "after_row_id" : after_row_id },
        )
        return bool(row)
    
    async def claim_next_for_contact(
        self,
        contact      : int,
        owner_token  : UUID | str,
        after_row_id : int,
        handler_keys : Collection[str] | None = None,
    ) -> dict[ str, Any] | None :
        """
        Claim the next message for a contact using its existing active lease.
        """
        claimed_keys = _claimed_handler_keys(
            self.fallback_handler_key,
            handler_keys,
        )
        if not claimed_keys :
            return None

        queue_row = await self._fetch_one(
            SQL_CLAIM_NEXT_FOR_CONTACT,
            {
                "contact"              : contact,
                "owner_token"          : owner_token,
                "after_row_id"         : after_row_id,
                "handler_keys"         : claimed_keys,
                "fallback_handler_key" : self.fallback_handler_key,
                "max_retries"          : self.max_retries,
            },
        )
        if not queue_row :
            return None

        message_row = await self.storage.get_inbound_message(queue_row["msg_id"])
        if not message_row :
            await self.mark_error( queue_row["row_id"], owner_token = owner_token)
            raise RuntimeError(
                f"In {here()}: Queued WhatsApp message "
                f"'{queue_row['msg_id']}' was not found"
            )

        return {
            **message_row,
            "row_id"                  : queue_row["row_id"],
            "route_by_phone_number"   : queue_row["route_by_phone_number"],
            "route_by_contact"        : queue_row["route_by_contact"],
            "handler_key"             : queue_row["handler_key"],
            "msg_status"              : queue_row["msg_status"],
            "owner_token"             : owner_token,
            "ingested_at"             : queue_row["ingested_at"],
            "response_due_at"         : queue_row["response_due_at"],
            "case_stale_hours"           : queue_row["case_stale_hours"],
            "response_delay_seconds"     : queue_row["response_delay_seconds"],
            "max_response_delay_seconds" : queue_row["max_response_delay_seconds"],
            "burst_decay_minutes"        : queue_row["burst_decay_minutes"],
            "silence_timeout_minutes"    : queue_row.get("silence_timeout_minutes"),
        }

    async def mark_done(
        self,
        row_id : int,
        *,
        owner_token     : UUID | str,
        ingested        : bool = False,
        response_due_at : datetime | None = None,
    ) -> bool :
        """
        Commit ingestion/debounce state or finish a response under the contact lease.
        """
        row = await self._fetch_one(
            SQL_MARK_DONE,
            {
                "row_id"          : row_id,
                "owner_token"     : owner_token,
                "ingested"        : ingested,
                "response_due_at" : response_due_at,
            },
        )
        if not row :
            raise RuntimeError("Contact lease lost before queue completion")
        
        return True
    
    async def mark_error(
        self,
        row_id : int,
        *,
        owner_token : UUID | str,
    ) -> bool :
        """
        Schedule a bounded retry without allowing a stale owner to change the row.
        """
        row = await self._fetch_one(
            SQL_MARK_ERROR,
            { "row_id" : row_id, "owner_token" : owner_token },
        )
        return bool(row)

    async def release_contact_lease(
        self,
        contact     : int,
        owner_token : UUID | str,
    ) -> bool :
        """
        Release the lease associated with a claimed queue row.
        """
        return await self.storage.release_contact_lease( contact, owner_token)
