import asyncio
import os

from contextlib import nullcontext
from datetime import (
    UTC,
    datetime,
)
from unittest.mock import (
    AsyncMock,
    Mock,
)

import pytest

from cachetools import LRUCache
from psycopg.errors import InsufficientPrivilege


os.environ.setdefault( "BUCKET_REGION", "test-region")
os.environ.setdefault( "BUCKET_KEY_ID", "test-key")
os.environ.setdefault( "BUCKET_KEY_SECRET", "test-secret")
os.environ.setdefault( "BUCKET_NAME", "test-bucket")
os.environ.setdefault( "SUPABASE_DB_CONNECTION_URL_IPv4", "postgresql://test")


from wa_agents import S3_bucket_storage
from wa_agents import supabase
from wa_agents.S3_bucket_storage import (
    AsyncS3BucketStorage,
    S3BucketStorage,
    media_object_key,
)
from wa_agents.case_handler_models import (
    AssistantMsg,
    CaseManifest,
    MediaObject,
    ServerTextMsg,
)


def _use_media_cache(
    monkeypatch,
    max_bytes : int,
) -> LRUCache[ str, bytes] :
    cache = LRUCache(
        maxsize   = max_bytes,
        getsizeof = len,
    )
    monkeypatch.setattr( S3_bucket_storage, "_media_cache", cache)
    
    return cache


def test_database_url_prefers_ipv4( monkeypatch) -> None :
    monkeypatch.setenv( "SUPABASE_DB_CONNECTION_URL_IPv4", "postgresql://ipv4")
    monkeypatch.setenv( "SUPABASE_DB_CONNECTION_URL_IPv6", "postgresql://ipv6")

    assert supabase.get_database_url() == "postgresql://ipv4"


def test_payload_hash_is_canonical() -> None :
    payload_1 = { "entry" : [ { "id" : "123" } ], "object" : "whatsapp" }
    payload_2 = { "object" : "whatsapp", "entry" : [ { "id" : "123" } ] }

    assert supabase._payload_hash(payload_1) == supabase._payload_hash(payload_2)


def test_get_business_uses_business_row_id( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")
    calls   = []

    def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return { "id" : params["business"] }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)

    assert storage.get_business(41) == { "id" : 41 }
    assert calls == [ ( supabase.SQL_GET_BUSINESS, { "business" : 41 } ) ]


def test_async_get_business_uses_business_row_id( monkeypatch) -> None :
    storage = supabase.AsyncSupabaseStorage("postgresql://test")
    calls   = []

    async def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return { "id" : params["business"] }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)

    assert asyncio.run(storage.get_business(41)) == { "id" : 41 }
    assert calls == [ ( supabase.SQL_GET_BUSINESS, { "business" : 41 } ) ]


def test_get_blocking_flow_session_uses_inbound_message( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")
    calls   = []

    def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return { "id" : 17 }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)

    assert storage.get_blocking_flow_session( 31, 47) == { "id" : 17 }
    assert calls == [
        (
            supabase.SQL_GET_BLOCKING_FLOW_SESSION,
            { "contact" : 31, "inbound_message" : 47 },
        )
    ]


def test_async_get_blocking_flow_session_uses_inbound_message( monkeypatch) -> None :
    storage = supabase.AsyncSupabaseStorage("postgresql://test")
    calls   = []

    async def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return { "id" : 17 }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)

    assert asyncio.run(
        storage.get_blocking_flow_session( 31, 47)
    ) == { "id" : 17 }
    assert calls == [
        (
            supabase.SQL_GET_BLOCKING_FLOW_SESSION,
            { "contact" : 31, "inbound_message" : 47 },
        )
    ]


def test_resolve_business_and_contact( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")

    monkeypatch.setattr(
        storage,
        "get_business",
        lambda _business : {
            "id"                   : 41,
            "waba_id"              : "123456789012345",
            "phone_number_id"      : "1234567890",
            "display_phone_number" : "15551234567",
        },
    )
    monkeypatch.setattr(
        storage,
        "get_contact",
        lambda _contact : {
            "id"               : 31,
            "business"         : 41,
            "wa_id"            : "593995341161",
            "user_id"          : None,
            "profile_name"     : "Test User",
            "profile_username" : None,
        },
    )

    business, contact = storage.resolve_business_and_contact( 41, 31)

    assert business.row_id == 41
    assert business.api_id == "1234567890"
    assert contact.row_id == 31
    assert contact.api_id == "593995341161"
    assert contact.profile and contact.profile.name == "Test User"


def test_async_resolve_business_and_contact( monkeypatch) -> None :
    storage = supabase.AsyncSupabaseStorage("postgresql://test")

    async def get_business( _business) :
        return {
            "id"                   : 41,
            "waba_id"              : "123456789012345",
            "phone_number_id"      : "1234567890",
            "display_phone_number" : "15551234567",
        }

    async def get_contact( _contact) :
        return {
            "id"               : 31,
            "business"         : 41,
            "wa_id"            : "593995341161",
            "user_id"          : None,
            "profile_name"     : "Test User",
            "profile_username" : None,
        }

    monkeypatch.setattr( storage, "get_business", get_business)
    monkeypatch.setattr( storage, "get_contact", get_contact)

    business, contact = asyncio.run(storage.resolve_business_and_contact( 41, 31))

    assert business.row_id == 41
    assert business.api_id == "1234567890"
    assert contact.row_id == 31
    assert contact.api_id == "593995341161"
    assert contact.profile and contact.profile.name == "Test User"


def test_inbound_payload_is_bound_as_jsonb( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")
    calls   = []

    def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return { "id" : 7, "inserted" : True }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)
    row = storage.insert_inbound_payload({ "hello" : "world" })

    assert row == { "id" : 7, "inserted" : True }
    assert calls[0][0] == supabase.SQL_INSERT_INBOUND_PAYLOAD
    assert calls[0][1]["data_raw"].obj == { "hello" : "world" }
    assert calls[0][1]["data_hash"] == supabase._payload_hash(
        { "hello" : "world" }
    )


def test_inbound_payload_recovers_concurrent_duplicate( monkeypatch) -> None :
    storage      = supabase.SyncSupabaseStorage("postgresql://test")
    payload_hash = supabase._payload_hash({ "hello" : "world" })
    calls        = []

    def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        if sql == supabase.SQL_INSERT_INBOUND_PAYLOAD :
            return None
        return { "id" : 7, "inserted" : False }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)
    row = storage.insert_inbound_payload({ "hello" : "world" })

    assert row == { "id" : 7, "inserted" : False }
    assert calls[0][0] == supabase.SQL_INSERT_INBOUND_PAYLOAD
    assert calls[0][1]["data_raw"].obj == { "hello" : "world" }
    assert calls[0][1]["data_hash"] == payload_hash
    assert calls[1] == (
        supabase.SQL_GET_INBOUND_PAYLOAD_BY_HASH,
        { "data_hash" : payload_hash },
    )


def test_case_handler_message_round_trip_and_state_update( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")
    message = ServerTextMsg( text = "hello", origin = "test")
    calls   = []

    def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return {
            "id"            : 41,
            "ts"            : message.ts,
            "case_id"       : 9,
            "message_index" : 1,
            "basemodel"     : message.basemodel,
            "origin"        : message.origin,
            "data"          : params["data"].obj,
            "machine_state" : "awaiting_photo",
        }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)
    stored = storage.insert_case_handler_message(
        case_id       = 9,
        message       = message,
        machine_state = "awaiting_photo",
        silenced_until = message.ts,
    )

    assert isinstance( stored, ServerTextMsg)
    assert stored.id == 41
    assert stored.message_index == 1
    assert stored.text == "hello"
    assert calls[0][0] == supabase.SQL_INSERT_CASE_HANDLER_MESSAGE
    assert calls[0][1]["machine_state"] == "awaiting_photo"
    assert calls[0][1]["silenced_until"] == message.ts


def test_llm_model_is_stored_with_assistant_message( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")
    message = AssistantMsg( text = "hello", model = "gpt-test")
    calls   = []

    def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return None

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)
    storage.insert_case_handler_message(
        case_id       = 9,
        message       = message,
        machine_state = "confirm_drone_model",
    )

    assert calls[0][1]["data"].obj["model"] == "gpt-test"
    assert calls[0][1]["machine_state"] == "confirm_drone_model"


def test_manifest_loads_ordered_message_ids( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")
    now     = datetime.now(UTC)

    monkeypatch.setattr(
        storage,
        "_fetch_one",
        lambda _sql, _params : {
            "id"            : 5,
            "contact"       : 3,
            "case_index"    : 2,
            "created_at"    : now,
            "updated_at"    : now,
            "is_open"       : True,
            "route_by_phone_number" : 7,
            "route_by_contact"      : None,
            "machine_state" : "confirm_model",
            "silenced_until": now,
        },
    )
    monkeypatch.setattr(
        storage,
        "_fetch_all",
        lambda _sql, _params : [ { "id" : 11 }, { "id" : 12 } ],
    )

    manifest = storage.get_case_manifest( case_id = 5, contact = 3)

    assert isinstance( manifest, CaseManifest)
    assert manifest.machine_state == "confirm_model"
    assert manifest.route_by_phone_number == 7
    assert manifest.case_index == 2
    assert manifest.silenced_until == now
    assert manifest.message_ids == [ 11, 12 ]


def test_contact_leases_are_explicit_operations( monkeypatch) -> None :
    storage = supabase.SyncSupabaseStorage("postgresql://test")
    calls   = []

    def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return { "contact" : params["contact"] }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)

    assert storage.acquire_contact_lease( 3, "token")
    assert storage.renew_contact_lease( 3, "token")
    assert storage.release_contact_lease( 3, "token") is True
    assert [ sql for sql, _params in calls ] == [
        supabase.SQL_ACQUIRE_CONTACT_LEASE,
        supabase.SQL_RENEW_CONTACT_LEASE,
        supabase.SQL_RELEASE_CONTACT_LEASE,
    ]
    assert not hasattr( storage, "__enter__")


def test_async_payload_insert_uses_same_contract( monkeypatch) -> None :
    storage = supabase.AsyncSupabaseStorage("postgresql://test")
    calls   = []

    async def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        return { "id" : 8, "inserted" : True }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)
    row = asyncio.run(storage.insert_inbound_payload({ "hello" : "async" }))

    assert row == { "id" : 8, "inserted" : True }
    assert calls[0][0] == supabase.SQL_INSERT_INBOUND_PAYLOAD
    assert calls[0][1]["data_raw"].obj == { "hello" : "async" }


def test_async_payload_insert_recovers_concurrent_duplicate( monkeypatch) -> None :
    storage      = supabase.AsyncSupabaseStorage("postgresql://test")
    payload_hash = supabase._payload_hash({ "hello" : "async" })
    calls        = []

    async def fake_fetch_one( sql, params) :
        calls.append(( sql, params))
        if sql == supabase.SQL_INSERT_INBOUND_PAYLOAD :
            return None
        return { "id" : 8, "inserted" : False }

    monkeypatch.setattr( storage, "_fetch_one", fake_fetch_one)
    row = asyncio.run(storage.insert_inbound_payload({ "hello" : "async" }))

    assert row == { "id" : 8, "inserted" : False }
    assert calls[1] == (
        supabase.SQL_GET_INBOUND_PAYLOAD_BY_HASH,
        { "data_hash" : payload_hash },
    )


def test_media_object_key_uses_phone_user_and_ordinals() -> None :
    assert media_object_key(
        "15551234567",
        "EC.Abc123",
        1,
        1,
        "jpeg",
    ) == "15551234567/EC.Abc123/1_1.jpeg"


@pytest.mark.parametrize(
    "business_phone, contact_user_id, case_index, message_index, extension",
    [
        ( "",      "123", 1,  1, "jpeg"       ),
        ( "123/4", "123", 1,  1, "jpeg"       ),
        ( "123",   "",    1,  1, "jpeg"       ),
        ( "123",   "..",  1,  1, "jpeg"       ),
        ( "123",   "456", 0,  1, "jpeg"       ),
        ( "123",   "456", 1,  0, "jpeg"       ),
        ( "123",   "456", -1, 1, "jpeg"       ),
        ( "123",   "456", 1, -1, "jpeg"       ),
        ( "123",   "456", 1,  1, ".jpeg"      ),
        ( "123",   "456", 1,  1, "nested/png" ),
    ],
)
def test_media_object_key_rejects_invalid_components(
    business_phone  : str,
    contact_user_id : str,
    case_index      : int,
    message_index   : int,
    extension       : str,
) -> None :
    with pytest.raises(ValueError) :
        media_object_key(
            business_phone,
            contact_user_id,
            case_index,
            message_index,
            extension,
        )


def test_case_and_message_models_reject_zero_based_indices() -> None :
    assert CaseManifest( id = 1, contact = 1).case_index == 1

    with pytest.raises(ValueError) :
        CaseManifest( id = 1, contact = 1, case_index = 0)

    with pytest.raises(ValueError) :
        ServerTextMsg( text = "message", message_index = 0)


def test_media_cache_configuration( monkeypatch) -> None :
    monkeypatch.delenv( "WA_AGENTS_MEDIA_CACHE_MB", raising = False)
    assert (
        S3_bucket_storage._media_cache_size() ==
        S3_bucket_storage.MEDIA_CACHE_DEFAULT_MB * 1024 * 1024
    )
    
    monkeypatch.setenv( "WA_AGENTS_MEDIA_CACHE_MB", "0")
    assert S3_bucket_storage._media_cache_size() == 0


@pytest.mark.parametrize(
    "configured",
    [ "invalid", "-1" ],
)
def test_media_cache_configuration_rejects_invalid_limits(
    monkeypatch,
    configured : str,
) -> None :
    monkeypatch.setenv( "WA_AGENTS_MEDIA_CACHE_MB", configured)
    
    with pytest.raises(ValueError) :
        S3_bucket_storage._media_cache_size()


def test_media_cache_evicts_least_recently_used_content( monkeypatch) -> None :
    cache = _use_media_cache( monkeypatch, 4)
    S3_bucket_storage._media_cache_set( "first",  b"aa")
    S3_bucket_storage._media_cache_set( "second", b"bb")
    
    assert S3_bucket_storage._media_cache_get("first") == b"aa"
    
    S3_bucket_storage._media_cache_set( "third", b"cc")
    
    assert S3_bucket_storage._media_cache_get("second") is None
    assert S3_bucket_storage._media_cache_get("first") == b"aa"
    assert S3_bucket_storage._media_cache_get("third") == b"cc"
    assert cache.currsize == 4


def test_media_cache_replaces_and_bypasses_content_by_size( monkeypatch) -> None :
    cache = _use_media_cache( monkeypatch, 4)
    S3_bucket_storage._media_cache_set( "media", b"abc")
    S3_bucket_storage._media_cache_set( "media", b"de")
    
    assert S3_bucket_storage._media_cache_get("media") == b"de"
    assert cache.currsize == 2
    
    S3_bucket_storage._media_cache_set( "media", b"oversized")
    
    assert S3_bucket_storage._media_cache_get("media") is None
    assert cache.currsize == 0


def test_media_cache_can_be_disabled( monkeypatch) -> None :
    cache = _use_media_cache( monkeypatch, 0)
    S3_bucket_storage._media_cache_set( "media", b"content")
    
    assert S3_bucket_storage._media_cache_get("media") is None
    assert cache.currsize == 0


def test_s3_media_write_returns_database_object_key( monkeypatch) -> None :
    calls = []
    _use_media_cache( monkeypatch, 100)
    media = MediaObject(
        mime    = "image/jpeg",
        name    = "31.jpeg",
        content = b"image bytes",
    )

    monkeypatch.setattr(
        S3_bucket_storage,
        "b3_put_media",
        lambda *args : calls.append(args),
    )

    object_key = S3BucketStorage().media_write(
        "15551234567",
        "EC.Abc123",
        2,
        3,
        media,
    )

    assert object_key == "15551234567/EC.Abc123/2_3.jpeg"
    assert calls == [
        (
            "15551234567/EC.Abc123/2_3.jpeg",
            b"image bytes",
            "image/jpeg",
        ),
    ]
    assert S3_bucket_storage._media_cache_get(object_key) == b"image bytes"


def test_s3_media_write_failure_does_not_populate_cache( monkeypatch) -> None :
    _use_media_cache( monkeypatch, 100)
    media = MediaObject(
        mime    = "image/jpeg",
        name    = "31.jpeg",
        content = b"image bytes",
    )
    
    def fail_write( *_args) -> None :
        raise RuntimeError("write failed")
    
    monkeypatch.setattr( S3_bucket_storage, "b3_put_media", fail_write)
    
    with pytest.raises( RuntimeError, match = "write failed") :
        S3BucketStorage().media_write( "15551234567", "EC.Abc123", 2, 3, media)
    
    assert (
        S3_bucket_storage._media_cache_get(
            "15551234567/EC.Abc123/2_3.jpeg"
        ) is None
    )


def test_s3_media_read_uses_read_through_cache( monkeypatch) -> None :
    _use_media_cache( monkeypatch, 100)
    calls = []
    
    def read_media( object_key : str) -> bytes :
        calls.append(object_key)
        return b"image bytes"
    
    monkeypatch.setattr( S3_bucket_storage, "b3_get_file", read_media)
    storage = S3BucketStorage()
    
    assert (
        storage.media_read("15551234567/EC.Abc123/2_3.jpeg") == b"image bytes"
    )
    assert (
        storage.media_read("15551234567/EC.Abc123/2_3.jpeg") == b"image bytes"
    )
    assert calls == [ "15551234567/EC.Abc123/2_3.jpeg" ]


def test_s3_media_read_failure_does_not_populate_cache( monkeypatch) -> None :
    _use_media_cache( monkeypatch, 100)
    
    def fail_read( _object_key : str) -> bytes :
        raise RuntimeError("read failed")
    
    monkeypatch.setattr( S3_bucket_storage, "b3_get_file", fail_read)
    
    with pytest.raises( RuntimeError, match = "read failed") :
        S3BucketStorage().media_read("15551234567/EC.Abc123/2_3.jpeg")
    
    assert (
        S3_bucket_storage._media_cache_get(
            "15551234567/EC.Abc123/2_3.jpeg"
        ) is None
    )


def test_s3_media_delete_invalidates_cache_after_success( monkeypatch) -> None :
    _use_media_cache( monkeypatch, 100)
    object_key = "15551234567/EC.Abc123/2_3.jpeg"
    S3_bucket_storage._media_cache_set( object_key, b"image bytes")
    calls = []
    
    monkeypatch.setattr(
        S3_bucket_storage,
        "b3_delete",
        lambda object_key : calls.append(object_key),
    )
    S3BucketStorage().media_delete(object_key)
    
    assert calls == [ object_key ]
    assert S3_bucket_storage._media_cache_get(object_key) is None


def test_s3_media_delete_failure_keeps_cached_content( monkeypatch) -> None :
    _use_media_cache( monkeypatch, 100)
    object_key = "15551234567/EC.Abc123/2_3.jpeg"
    S3_bucket_storage._media_cache_set( object_key, b"image bytes")
    
    def fail_delete( _object_key : str) -> None :
        raise RuntimeError("delete failed")
    
    monkeypatch.setattr( S3_bucket_storage, "b3_delete", fail_delete)
    
    with pytest.raises( RuntimeError, match = "delete failed") :
        S3BucketStorage().media_delete(object_key)
    
    assert S3_bucket_storage._media_cache_get(object_key) == b"image bytes"


def test_async_s3_media_write_returns_database_object_key( monkeypatch) -> None :
    calls = []
    _use_media_cache( monkeypatch, 100)
    media = MediaObject(
        mime    = "image/jpeg",
        name    = "31.jpeg",
        content = b"image bytes",
    )

    async def fake_put_media( *args) :
        calls.append(args)

    monkeypatch.setattr( S3_bucket_storage, "async_b3_put_media", fake_put_media)
    object_key = asyncio.run(
        AsyncS3BucketStorage().media_write(
            "15551234567",
            "EC.Abc123",
            2,
            3,
            media,
        )
    )

    assert object_key == "15551234567/EC.Abc123/2_3.jpeg"
    assert calls == [
        (
            "15551234567/EC.Abc123/2_3.jpeg",
            b"image bytes",
            "image/jpeg",
        ),
    ]
    assert S3_bucket_storage._media_cache_get(object_key) == b"image bytes"


def test_async_s3_media_read_and_delete_use_cache( monkeypatch) -> None :
    _use_media_cache( monkeypatch, 100)
    read_calls   = []
    delete_calls = []
    
    async def read_media( object_key : str) -> bytes :
        read_calls.append(object_key)
        return b"image bytes"
    
    async def delete_media( object_key : str) -> None :
        delete_calls.append(object_key)
        return
    
    monkeypatch.setattr( S3_bucket_storage, "async_b3_get_file", read_media)
    monkeypatch.setattr( S3_bucket_storage, "async_b3_delete", delete_media)
    storage = AsyncS3BucketStorage()
    
    async def exercise() -> None :
        object_key = "15551234567/EC.Abc123/2_3.jpeg"
        assert await storage.media_read(object_key) == b"image bytes"
        assert await storage.media_read(object_key) == b"image bytes"
        await storage.media_delete(object_key)
    
    asyncio.run(exercise())
    
    object_key = "15551234567/EC.Abc123/2_3.jpeg"
    assert read_calls == [ object_key ]
    assert delete_calls == [ object_key ]
    assert S3_bucket_storage._media_cache_get(object_key) is None


def test_sync_and_async_s3_storage_share_media_cache( monkeypatch) -> None :
    _use_media_cache( monkeypatch, 100)
    media = MediaObject(
        mime    = "image/jpeg",
        name    = "31.jpeg",
        content = b"image bytes",
    )
    
    monkeypatch.setattr( S3_bucket_storage, "b3_put_media", lambda *_args : None)
    object_key = S3BucketStorage().media_write(
        "15551234567",
        "EC.Abc123",
        2,
        3,
        media,
    )
    
    async def fail_read( _object_key : str) -> bytes :
        raise AssertionError("cached media should not be read from S3")
    
    monkeypatch.setattr( S3_bucket_storage, "async_b3_get_file", fail_read)
    content = asyncio.run(AsyncS3BucketStorage().media_read(object_key))
    
    assert content == b"image bytes"


@pytest.mark.parametrize( "asynchronous", [ False, True ])
@pytest.mark.parametrize( "lookup", [ "operator", "flows" ])
@pytest.mark.parametrize( "found", [ False, True ])
def test_flow_setup_lookups_preserve_missing_and_multiple_matches(
    monkeypatch, asynchronous, lookup, found,
) -> None :
    
    storage_class = (
        supabase.AsyncSupabaseStorage if asynchronous else supabase.SyncSupabaseStorage
    )
    storage = storage_class("postgresql://test")
    if lookup == "operator" :
        rows = { "waba_id" : "123", "phone_number_id" : "111" } if found else None
        sql = supabase.SQL_GET_WA_OPERATOR_BY_DISPLAY
        params = { "display_phone_number" : "593000000000" }
        fetch_name = "_fetch_one"
        method = storage.get_wa_operator_by_display
        args = ( "593000000000", )
    else :
        rows = [ { "flow_id" : "456" }, { "flow_id" : "789" } ] if found else []
        sql = supabase.SQL_GET_ACTIVE_FLOWS_BY_NAME
        params = { "waba_id" : "123", "flow_name" : "support" }
        fetch_name = "_fetch_all"
        method = storage.get_active_flows_by_name
        args = ( "123", "support" )
    fetch = AsyncMock(return_value = rows) if asynchronous else Mock(return_value = rows)
    monkeypatch.setattr( storage, fetch_name, fetch)
    result = asyncio.run(method(*(args))) if asynchronous else method(*(args))
    assert result == rows
    fetch.assert_called_once_with( sql, params)
    if asynchronous :
        fetch.assert_awaited_once()


@pytest.mark.parametrize( "asynchronous", [ False, True ])
@pytest.mark.parametrize( "failure", [ None, "missing-key", "permissions" ])
def test_flow_setup_preflight_plans_without_writing(
    monkeypatch, asynchronous, failure,
) -> None :
    
    if failure == "missing-key" :
        monkeypatch.delenv( "ENCRYPTION_KEY", raising = False)
    else :
        monkeypatch.setenv( "ENCRYPTION_KEY", "worker-secret")
    if asynchronous :
        storage = supabase.AsyncSupabaseStorage("postgresql://test")
        connection = AsyncMock()
        connection.__aenter__.return_value = connection
        connect = AsyncMock(return_value = connection)
        monkeypatch.setattr( supabase, "AsyncConnection", Mock(connect = connect))
    else :
        storage = supabase.SyncSupabaseStorage("postgresql://test")
        connection = Mock()
        connect = Mock(return_value = nullcontext(connection))
        monkeypatch.setattr( supabase, "connect", connect)
    if failure == "permissions" :
        connection.execute.side_effect = InsufficientPrivilege("denied")
    error = {
        "missing-key" : RuntimeError,
        "permissions" : InsufficientPrivilege,
    }.get(failure)
    with pytest.raises(error) if error else nullcontext() :
        if asynchronous :
            asyncio.run(storage.check_flow_waba_provisioning("123"))
        else :
            storage.check_flow_waba_provisioning("123")
    if failure == "missing-key" :
        connect.assert_not_called()
        connection.execute.assert_not_called()
    else :
        connect.assert_called_once_with(
            conninfo        = "postgresql://test",
            connect_timeout = 10,
            options         = "-c statement_timeout=10000",
        )
        connection.execute.assert_called_once_with(
            "EXPLAIN " + supabase.SQL_UPSERT_FLOW_WABA,
            {
                "waba_id"                : "123",
                "public_key"             : "preflight",
                "public_key_fingerprint" : "0" * 64,
                "private_key"            : "preflight",
                "secret_key"             : "worker-secret",
            },
        )
        if asynchronous :
            connection.execute.assert_awaited_once()


@pytest.mark.parametrize( "asynchronous", [ False, True ])
@pytest.mark.parametrize( "denied", [ False, True ])
def test_flow_registration_preflight_plans_without_writing(
    monkeypatch, asynchronous, denied,
) -> None :
    
    flow = {
        "flow_id" : "456", "flow_name" : "support", "flow_key" : "support",
        "handler_key" : "test-handler", "flow_status" : "PUBLISHED",
        "flow_json_version" : "7.1", "data_api_version" : "3.0",
        "endpoint_uri" : None,
    }
    if asynchronous :
        storage = supabase.AsyncSupabaseStorage("postgresql://test")
        connection = AsyncMock()
        connection.__aenter__.return_value = connection
        connect = AsyncMock(return_value = connection)
        monkeypatch.setattr( supabase, "AsyncConnection", Mock(connect = connect))
    else :
        storage = supabase.SyncSupabaseStorage("postgresql://test")
        connection = Mock()
        connect = Mock(return_value = nullcontext(connection))
        monkeypatch.setattr( supabase, "connect", connect)
    if denied :
        connection.execute.side_effect = InsufficientPrivilege("denied")
    with pytest.raises(InsufficientPrivilege) if denied else nullcontext() :
        if asynchronous :
            asyncio.run(storage.check_flow_registration( "123", flow))
        else :
            storage.check_flow_registration( "123", flow)
    connect.assert_called_once_with(
        conninfo        = "postgresql://test",
        connect_timeout = 10,
        options         = "-c statement_timeout=10000",
    )
    connection.execute.assert_called_once_with(
        "EXPLAIN " + supabase.SQL_UPSERT_FLOW,
        { **flow, "waba_id" : "123" },
    )
    if asynchronous :
        connection.execute.assert_awaited_once()


@pytest.mark.parametrize( "is_async", [ False, True ])
@pytest.mark.parametrize( "result", [ None, { "payload_id" : 17 } ])
def test_latest_flow_endpoint_availability_wrapper( monkeypatch, is_async, result) -> None :
    
    storage_class = (
        supabase.AsyncSupabaseStorage if is_async else supabase.SyncSupabaseStorage
    )
    storage = storage_class("postgresql://test")
    fetch = ( AsyncMock if is_async else Mock )(return_value = result)
    monkeypatch.setattr( storage, "_fetch_one", fetch)
    call = storage.get_latest_flow_endpoint_availability( "123", "456")
    assert ( asyncio.run(call) if is_async else call ) == result
    fetch.assert_called_once_with(
        supabase.SQL_GET_LATEST_FLOW_ENDPOINT_AVAILABILITY,
        { "waba_id" : "123", "flow_id" : "456" },
    )
