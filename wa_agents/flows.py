"""
WhatsApp Flows endpoint service, encryption, key provisioning, and publication.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import inspect
import json
import logging
import sys
import time

from dotenv import (
    find_dotenv,
    load_dotenv,
)
from datetime import (
    UTC,
    datetime,
)
from pathlib import Path
from typing import (
    Any,
    Literal,
)

import httpx

from cryptography.hazmat.primitives import (
    hashes,
    padding as symmetric_padding,
    serialization,
)
from cryptography.hazmat.primitives.asymmetric import (
    padding as asymmetric_padding,
    rsa,
)
from cryptography.hazmat.primitives.ciphers import (
    Cipher,
    algorithms,
    modes,
)
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi import status
from fastapi.responses import PlainTextResponse
from psycopg import (
    Error as PsycopgError,
    connect,
    sql,
)
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
)
from sofia_utils.pydantic import (
    NO_WS_str,
    NumericID,
)
from sofia_utils.printing import get_qualname as here

from .io_functions import (
    META_GRAPH_API_URL,
    MetaGraphError,
    parse_graph_response,
    write_headers,
)
from .io_models import (
    WhatsAppFlowMediaError,
    WhatsApp_IB_Decrypted_FlowRequest,
    WhatsApp_IB_Encrypted_FlowRequest,
    WhatsApp_IB_FlowCDNMedia,
    WhatsApp_OB_FlowResponse,
)
from .supabase import (
    SQL_UPSERT_FLOW_WABA,
    AsyncSupabaseStorage,
    SyncSupabaseStorage,
    get_database_url,
    get_encryption_key,
)


# =========================================================================================
# INTERNAL HANDLER MODELS

class WhatsApp_Local_FlowContext (BaseModel) :
    """
    Persisted routing context supplied to an application Flow handler
        `flow_waba_id` : Database ID of the Flow WABA configuration
        `session_id`   : Database ID of the active Flow session
        `flow_id`      : Meta Flow ID
        `flow_key`     : Stable application Flow key
        `business_id`  : Database ID of the sending WhatsApp phone number
        `contact_id`   : Database ID of the WhatsApp contact
        `state`        : Decrypted application state from the previous exchange
    """
    model_config = ConfigDict( frozen = True)
    
    flow_waba_id : int
    session_id   : int
    flow_id      : NumericID
    flow_key     : NO_WS_str
    business_id  : int
    contact_id   : int
    state        : dict[ str, Any] = Field( default_factory = dict)


class WhatsApp_Local_FlowHandlerResult (BaseModel) :
    """
    Result returned by an application Flow handler
        `response`       : Logical response for the Flow client
        `state`          : Application state to encrypt for the next exchange | null
        `session_status` : Resulting Flow session status
    """
    model_config = ConfigDict( frozen = True)
    
    response       : WhatsApp_OB_FlowResponse
    state          : dict[str, Any] | None = None
    session_status : Literal[ "active", "completed", "failed"] = "active"


def flow_token_hash( flow_token : NO_WS_str) -> str :
    """
    Return the SHA-256 digest used to look up a Flow session token
    """
    return hashlib.sha256(flow_token.encode("utf-8")).hexdigest()


def canonical_flow_json( value : dict[str, Any] | BaseModel) -> bytes :
    """
    Serialize a Flow payload to deterministic UTF-8 JSON bytes
    """
    if isinstance( value, BaseModel) :
        value = value.model_dump( mode = "json", exclude_none = True)
    return json.dumps(
        value,
        ensure_ascii = False,
        separators   = ( ",", ":"),
        sort_keys    = True,
    ).encode("utf-8")


def decrypt_flow_request(
    envelope       : WhatsApp_IB_Encrypted_FlowRequest,
    private_key_pem: str | bytes,
) -> tuple[ WhatsApp_IB_Decrypted_FlowRequest, bytes, bytes] :
    """
    Decrypt and validate Meta's RSA-OAEP/AES-GCM request envelope \\
    Args:
        envelope        : Encrypted transport fields received from Meta
        private_key_pem : WABA private key used to decrypt the ephemeral AES key
    Returns:
        Decrypted request, ephemeral AES key, and request initialization vector
    """
    private_key = serialization.load_pem_private_key(
        private_key_pem.encode("utf-8")
        if isinstance( private_key_pem, str) else private_key_pem,
        password = None,
    )
    aes_key = private_key.decrypt(
        base64.b64decode(envelope.encrypted_aes_key),
        asymmetric_padding.OAEP(
            mgf       = asymmetric_padding.MGF1( algorithm = hashes.SHA256()),
            algorithm = hashes.SHA256(),
            label     = None,
        ),
    )
    iv         = base64.b64decode(envelope.initial_vector)
    ciphertext = base64.b64decode(envelope.encrypted_flow_data)
    plaintext  = AESGCM(aes_key).decrypt( iv, ciphertext, None)
    request    = WhatsApp_IB_Decrypted_FlowRequest.model_validate_json(plaintext)
    
    return request, aes_key, iv


def encrypt_flow_response(
    response : WhatsApp_OB_FlowResponse | dict[str, Any],
    aes_key  : bytes,
    request_iv: bytes,
) -> str :
    """
    Encrypt a logical response using Meta's bitwise-inverted request IV \\
    Args:
        response   : Logical response for the Flow client
        aes_key    : Ephemeral AES key recovered from the request
        request_iv : Initialization vector recovered from the request
    Returns:
        Base64-encoded AES-GCM ciphertext and authentication tag
    """
    response_iv = bytes( byte ^ 0xFF for byte in request_iv)
    ciphertext  = AESGCM(aes_key).encrypt(
        response_iv,
        canonical_flow_json(response),
        None,
    )
    return base64.b64encode(ciphertext).decode("ascii")


# =========================================================================================
# FLOW MEDIA

def _decrypt_flow_cdn_media(
    media    : WhatsApp_IB_FlowCDNMedia,
    cdn_file : bytes,
) -> bytes :
    """
    Verify and decrypt one downloaded Flow CDN file
    """
    metadata       = media.encryption_metadata
    encrypted_hash = base64.b64decode(metadata.encrypted_hash)
    actual_hash    = hashlib.sha256(cdn_file).digest()
    if not hmac.compare_digest( actual_hash, encrypted_hash) :
        raise WhatsAppFlowMediaError(
            f"In {here()}: Flow media encrypted hash mismatch"
        )
    
    if len(cdn_file) <= 10 :
        raise WhatsAppFlowMediaError(
            f"In {here()}: Flow media CDN file is truncated"
        )
    
    ciphertext    = cdn_file[:-10]
    hmac_tag      = cdn_file[-10:]
    iv            = base64.b64decode(metadata.iv)
    hmac_key      = base64.b64decode(metadata.hmac_key)
    expected_hmac = hmac.new(
        hmac_key,
        iv + ciphertext,
        hashlib.sha256,
    ).digest()[:10]
    if not hmac.compare_digest( hmac_tag, expected_hmac) :
        raise WhatsAppFlowMediaError(
            f"In {here()}: Flow media HMAC mismatch"
        )
    
    if ( len(ciphertext) % 16) != 0 :
        raise WhatsAppFlowMediaError(
            f"In {here()}: Flow media ciphertext is not block aligned"
        )
    
    try :
        encryption_key = base64.b64decode(metadata.encryption_key)
        decryptor       = Cipher(
            algorithms.AES(encryption_key),
            modes.CBC(iv),
        ).decryptor()
        padded         = decryptor.update(ciphertext) + decryptor.finalize()
        unpadder       = symmetric_padding.PKCS7(128).unpadder()
        plaintext      = unpadder.update(padded) + unpadder.finalize()
    except ValueError :
        raise WhatsAppFlowMediaError(
            f"In {here()}: Flow media padding is invalid"
        ) from None
    
    plaintext_hash = base64.b64decode(metadata.plaintext_hash)
    actual_hash    = hashlib.sha256(plaintext).digest()
    if not hmac.compare_digest( actual_hash, plaintext_hash) :
        raise WhatsAppFlowMediaError(
            f"In {here()}: Flow media plaintext hash mismatch"
        )
    
    return plaintext


def _flow_media_download_error( ex : httpx.HTTPError) -> WhatsAppFlowMediaError :
    """
    Return a download error that does not expose Meta's signed CDN URL
    """
    status_code = (
        ex.response.status_code
        if isinstance( ex, httpx.HTTPStatusError) else None
    )
    detail = (
        f" with HTTP status {status_code}"
        if status_code is not None else ""
    )
    return WhatsAppFlowMediaError(
        f"In {here()}: Flow media download failed{detail}"
    )


def fetch_flow_cdn_media( media : WhatsApp_IB_FlowCDNMedia) -> bytes :
    """
    Download, verify, and decrypt one Flow data-exchange media file
    """
    try :
        response = httpx.get(media.cdn_url)
        response.raise_for_status()
    
    except httpx.HTTPError as ex :
        raise _flow_media_download_error(ex) from None
    
    return _decrypt_flow_cdn_media( media, response.content)


async def async_fetch_flow_cdn_media(
    media : WhatsApp_IB_FlowCDNMedia,
) -> bytes :
    """
    Download, verify, and decrypt one Flow data-exchange media file asynchronously
    """
    try :
        async with httpx.AsyncClient() as client :
            response = await client.get(media.cdn_url)
            response.raise_for_status()
    
    except httpx.HTTPError as ex :
        raise _flow_media_download_error(ex) from None
    
    return _decrypt_flow_cdn_media( media, response.content)


# =========================================================================================
# DATA ENDPOINT SERVICE

class WhatsAppFlowEndpoint :
    """
    Decrypt, route, audit, and encrypt Flow data-exchange requests
    """
    
    def __init__(
        self,
        storage         : AsyncSupabaseStorage,
        handler_classes : dict[str, type[Any]],
    ) -> None :
        """
        Initialize the Flow endpoint service \\
        Args:
            storage         : Async persistence gateway
            handler_classes : Case handlers keyed by their registered handler key
        """
        self.storage         = storage
        self.handler_classes = handler_classes
    
    @staticmethod
    def _plain( body : str, status_code : int = 200) -> PlainTextResponse :
        """
        Return a plain-text Flow endpoint response
        """
        return PlainTextResponse(
            content     = body,
            status_code = status_code,
            media_type  = "text/plain",
        )
    
    async def handle(
        self,
        waba_id : str,
        payload : dict[str, Any],
    ) -> PlainTextResponse :
        """
        Process one encrypted Flow data-exchange request \\
        Args:
            waba_id : WABA whose private key decrypts the request
            payload : Encrypted request envelope received from Meta
        Returns:
            Encrypted success response or plain-text transport error
        """
        started   = time.perf_counter()
        flow_waba = await self.storage.get_flow_waba(waba_id)
        if not flow_waba :
            return self._plain( "Unknown WABA", status.HTTP_404_NOT_FOUND)
        
        try :
            envelope = WhatsApp_IB_Encrypted_FlowRequest.model_validate(payload)
            request, aes_key, request_iv = decrypt_flow_request(
                envelope,
                flow_waba["private_key"],
            )
        
        except Exception :
            logging.exception("Unable to decrypt WhatsApp Flow request")
            return self._plain(
                "Unable to decrypt request",
                status.HTTP_421_MISDIRECTED_REQUEST,
            )
        
        if request.action == "ping" :
            response     = WhatsApp_OB_FlowResponse.health_check()
            request_data = request.model_dump( mode = "json", exclude_none = True)
            exchange = await self.storage.insert_flow_exchange(
                flow_waba      = flow_waba["id"],
                request_hash   = flow_token_hash(
                    canonical_flow_json(request_data).decode("utf-8")
                ),
                request_action = request.action,
                request_data   = request_data,
            )
            if exchange :
                await self.storage.finish_flow_exchange(
                    exchange["id"],
                    response_data = response.model_dump(
                        mode         = "json",
                        exclude_none = True,
                    ),
                    exchange_status = "succeeded",
                    http_status     = 200,
                    latency_ms      = round(
                        ( time.perf_counter() - started) * 1000
                    ),
                )
            return self._plain(
                encrypt_flow_response( response, aes_key, request_iv)
            )
        
        if not request.flow_token :
            return self._plain( "Missing flow token", 432)
        
        token_hash = flow_token_hash(request.flow_token)
        session    = await self.storage.get_flow_session(token_hash)
        if not session :
            return self._plain( "Invalid flow token", 432)
        if (
            session["session_status"] in { "completed", "failed", "expired",
                                           "superseded" } or
            session["expires_at"] <= datetime.now(UTC)
        ) :
            if session["expires_at"] <= datetime.now(UTC) :
                await self.storage.update_flow_session( session["id"], "expired")
            return self._plain( "Expired flow token", 432)
        
        request_data = request.model_dump( mode = "json", exclude_none = True)
        request_hash = flow_token_hash(
            canonical_flow_json(request_data).decode("utf-8")
        )
        cached = await self.storage.get_flow_exchange(
            session["id"],
            request_hash,
        )
        if cached and cached.get("response_data_decrypted") :
            response = WhatsApp_OB_FlowResponse.model_validate(
                cached["response_data_decrypted"]
            )
            return self._plain(
                encrypt_flow_response( response, aes_key, request_iv)
            )
        
        exchange = await self.storage.insert_flow_exchange(
            flow_waba      = flow_waba["id"],
            session_id     = session["id"],
            request_hash   = request_hash,
            request_action = request.action,
            request_screen = request.screen,
            request_data   = request_data,
        )
        if not exchange :
            return self._plain( "Request already processing", 409)
        
        try :
            if request.is_client_error :
                response = WhatsApp_OB_FlowResponse.acknowledge_error()
                result   = WhatsApp_Local_FlowHandlerResult(response = response)
            else :
                Handler  = self.handler_classes.get(session["handler_key"])
                callback = getattr( Handler, "handle_flow_request", None)
                if not callable(callback) :
                    raise RuntimeError(
                        f"No Flow handler for '{session['handler_key']}'"
                    )
                context = WhatsApp_Local_FlowContext(
                    flow_waba_id = flow_waba["id"],
                    session_id   = session["id"],
                    flow_id      = session["flow_id"],
                    flow_key     = session["flow_key"],
                    business_id  = session["phone_number"],
                    contact_id   = session["contact"],
                    state        = session.get("session_state_data") or {},
                )
                result = callback( context, request)
                if inspect.isawaitable(result) :
                    result = await result
                result = WhatsApp_Local_FlowHandlerResult.model_validate(result)
            
            latency_ms = round( ( time.perf_counter() - started) * 1000)
            response_data = result.response.model_dump(
                mode         = "json",
                exclude_none = True,
            )
            await self.storage.finish_flow_exchange(
                exchange["id"],
                response_data   = response_data,
                exchange_status = "succeeded",
                http_status     = 200,
                latency_ms      = latency_ms,
            )
            await self.storage.update_flow_session(
                session["id"],
                result.session_status,
                session_state = result.state,
            )
            return self._plain(
                encrypt_flow_response( result.response, aes_key, request_iv)
            )
        
        except ( ValidationError, ValueError) as ex :
            error_code = "invalid_flow_response"
            error_name = type(ex).__name__
            logging.exception("Invalid WhatsApp Flow handler response")
        
        except Exception as ex :
            error_code = "flow_handler_error"
            error_name = type(ex).__name__
            logging.exception("WhatsApp Flow handler failed")
        
        latency_ms = round( ( time.perf_counter() - started) * 1000)
        await self.storage.finish_flow_exchange(
            exchange["id"],
            response_data   = None,
            exchange_status = "failed",
            http_status     = 500,
            latency_ms      = latency_ms,
            error_code      = error_code,
            error_message   = error_name,
        )
        await self.storage.update_flow_session(
            session["id"],
            "failed",
            last_error = { "code" : error_code },
        )
        return self._plain( "Flow handler failed", 500)


# =========================================================================================
# KEY PROVISIONING

def generate_flow_key_pair() -> tuple[ str, str, str] :
    """
    Generate one RSA-2048 key pair and its public-key SHA-256 fingerprint
    """
    private_key = rsa.generate_private_key(
        public_exponent = 65537,
        key_size        = 2048,
    )
    private_pem = private_key.private_bytes(
        encoding           = serialization.Encoding.PEM,
        format             = serialization.PrivateFormat.PKCS8,
        encryption_algorithm = serialization.NoEncryption(),
    ).decode("ascii")
    public_pem = private_key.public_key().public_bytes(
        encoding = serialization.Encoding.PEM,
        format   = serialization.PublicFormat.SubjectPublicKeyInfo,
    ).decode("ascii")
    fingerprint = hashlib.sha256(public_pem.encode("ascii")).hexdigest()
    return private_pem, public_pem, fingerprint


def upload_flow_public_key( phone_number_id : str, public_key : str) -> None :
    """
    Upload a Flow endpoint public key to one WhatsApp phone number \\
    Args:
        phone_number_id : Meta WhatsApp phone-number ID
        public_key      : PEM-encoded RSA public key
    """
    response = httpx.post(
        f"{META_GRAPH_API_URL}/{phone_number_id}/whatsapp_business_encryption",
        headers = write_headers( content_type = False),
        data    = { "business_public_key" : public_key },
        timeout = 30,
    )
    parse_graph_response(response)


def _persist_flow_waba_key(
    waba_id           : str,
    *,
    database_url      : str | None,
    manual_db_fallback: bool,
) -> tuple[str, str] :
    """
    Persist a new WABA key pair or print the manual upsert and exit the CLI
    """
    private_key, public_key, fingerprint = generate_flow_key_pair()
    try :
        if manual_db_fallback :
            with connect(database_url or get_database_url()) as connection :
                record = connection.execute(
                    SQL_UPSERT_FLOW_WABA,
                    {
                        "waba_id"                : waba_id,
                        "public_key"             : public_key,
                        "public_key_fingerprint" : fingerprint,
                        "private_key"            : private_key,
                        "secret_key"             : get_encryption_key(),
                    },
                ).fetchone()
        else :
            storage = SyncSupabaseStorage(database_url)
            record = storage.upsert_flow_waba( waba_id, public_key, fingerprint, private_key)
    except ( PsycopgError, RuntimeError) as ex :
        if not manual_db_fallback :
            raise
        detail = type(ex).__name__
    else :
        if record :
            return public_key, fingerprint
        if not manual_db_fallback :
            raise RuntimeError(f"In {here()}: Unable to persist WhatsApp Flow WABA key")
        detail = "no row returned for the WABA"
    
    from pgpy import PGPMessage
    from pgpy.constants import (
        CompressionAlgorithm,
        SymmetricKeyAlgorithm,
    )
    
    message = PGPMessage.new( private_key, compression = CompressionAlgorithm.Uncompressed)
    encrypted = message.encrypt( get_encryption_key(), cipher = SymmetricKeyAlgorithm.AES256)
    ciphertext = bytes(encrypted).hex()
    statement = SQL_UPSERT_FLOW_WABA.replace(
        "wa_agents.encrypt_text( %(private_key)s, %(secret_key)s)",
        "%(private_key_encrypted)s",
    ) % {
        "waba_id"                : sql.Literal(waba_id).as_string(),
        "public_key"             : sql.Literal(public_key).as_string(),
        "public_key_fingerprint" : sql.Literal(fingerprint).as_string(),
        "private_key_encrypted"  : f"decode('{ciphertext}', 'hex')",
    }
    print(
        f"Flow key database write failed ({detail}). "
        "Run the SQL below as printed in the worker's database.",
        statement,
        "After the statement returns a row and commits, save the public_key column "
        "as flow-public-key.pem. Run your original command again with "
        "--stored-public-key flow-public-key.pem to upload that key and continue.",
        sep  = "\n\n",
        file = sys.stderr,
    )
    raise SystemExit(1)


def provision_flow_waba(
    waba_id           : str,
    phone_number_ids  : list[str],
    *,
    database_url      : str | None = None,
    manual_db_fallback: bool = False,
    stored_public_key : str | None = None,
) -> dict[str, Any] :
    """
    Upload and verify a new or manually persisted WABA Flow key pair \\
    Args:
        waba_id            : Meta WhatsApp Business Account ID
        phone_number_ids   : Phone-number IDs that belong to the WABA
        database_url       : Optional PostgreSQL connection URL override
        manual_db_fallback : Print the manual upsert and exit after a failed write
        stored_public_key  : Canonical PEM from a committed WABA key row
    Returns:
        Provisioned WABA, phone-number IDs, key fingerprint, and timestamp
    """
    if stored_public_key is None :
        public_key, fingerprint = _persist_flow_waba_key(
            waba_id,
            database_url       = database_url,
            manual_db_fallback = manual_db_fallback,
        )
    else :
        public_key = stored_public_key
        fingerprint = hashlib.sha256(public_key.encode("ascii")).hexdigest()
    
    for phone_number_id in phone_number_ids :
        try :
            upload_flow_public_key( phone_number_id, public_key)
            response = httpx.get(
                f"{META_GRAPH_API_URL}/{phone_number_id}/whatsapp_business_encryption",
                headers = write_headers( content_type = False),
                timeout = 30,
            )
            keys = parse_graph_response(response).get("data", [])
        except ( MetaGraphError, httpx.RequestError) as ex :
            raise RuntimeError(
                f"In {here()}: Flow key provisioning failed for '{phone_number_id}': {ex}"
            ) from ex
        
        signature = keys[0].get("business_public_key_signature_status") if keys else None
        if signature != "VALID" :
            raise RuntimeError(
                f"In {here()}: Meta Flow key signature for '{phone_number_id}': "
                f"{signature or 'missing'} (expected VALID)"
            )
    
    return {
        "waba_id"                : waba_id,
        "phone_number_ids"       : phone_number_ids,
        "public_key_fingerprint" : fingerprint,
        "provisioned_at"         : datetime.now(UTC).isoformat(),
    }


def main() -> None :
    """
    Provision a WABA key pair and/or publish a new or existing Flow
    """
    
    parser = argparse.ArgumentParser(
        description = "Provision a WhatsApp Flows key and/or publish a Flow",
    )
    parser.add_argument( "--waba-id", required = True)
    parser.add_argument(
        "--phone-number-id",
        action   = "append",
        dest     = "phone_number_ids",
        help     = "Provision a new key pair for these numbers; repeat for each number",
    )
    parser.add_argument(
        "--stored-public-key",
        type = Path,
        help = "PEM from the committed WABA key row to upload after manual provisioning",
    )
    flow_source = parser.add_mutually_exclusive_group()
    flow_source.add_argument(
        "--flow-json",
        type = Path,
        help = "Flow JSON file to create as a new draft and then publish",
    )
    flow_source.add_argument(
        "--flow-id",
        help = "Publish an existing draft belonging to this WABA",
    )
    parser.add_argument( "--flow-name", help = "Defaults to the JSON filename stem")
    parser.add_argument(
        "--flow-category",
        action = "append",
        help   = "Meta Flow category; repeat for multiple categories (default: OTHER)",
    )
    parser.add_argument(
        "--endpoint-base-uri",
        help = "Public endpoint base URL without the WABA ID, e.g. https://host/flows",
    )
    args = parser.parse_args()
    
    stored_public_key = None
    if args.stored_public_key :
        if not args.phone_number_ids :
            parser.error(f"In {here()}: --stored-public-key requires --phone-number-id")
        try :
            public_key = serialization.load_pem_public_key(args.stored_public_key.read_bytes())
        except ( OSError, ValueError) as ex :
            parser.error(f"In {here()}: Cannot read the stored public key: {ex}")
        if not isinstance( public_key, rsa.RSAPublicKey) :
            parser.error(f"In {here()}: The stored public key must be an RSA public key")
        stored_public_key = public_key.public_bytes(
            encoding = serialization.Encoding.PEM,
            format   = serialization.PublicFormat.SubjectPublicKeyInfo,
        ).decode("ascii")
    
    if not (
        ( args.phone_number_ids ) or
        ( args.flow_json        ) or
        ( args.flow_id          )
    ) :
        parser.error(f"In {here()}: Provide --phone-number-id, --flow-json, or --flow-id")
    if (
        ( not args.flow_json ) and
        (
            ( args.flow_name         ) or
            ( args.flow_category     ) or
            ( args.endpoint_base_uri )
        )
    ) :
        parser.error(f"In {here()}: Flow metadata options require --flow-json")
    
    if args.flow_json :
        try :
            flow_json  = args.flow_json.read_text(encoding = "utf-8")
            definition = json.loads(flow_json)
        except ( OSError, ValueError) as ex :
            parser.error(f"In {here()}: Cannot read Flow JSON: {ex}")
        
        if not isinstance( definition, dict) :
            parser.error(f"In {here()}: Flow JSON must contain an object")
        if (
            ( definition.get("data_api_version") ) and
            ( not args.endpoint_base_uri         )
        ) :
            parser.error(f"In {here()}: Endpoint-backed Flows require --endpoint-base-uri")
    
    flow_id      = args.flow_id
    endpoint_uri = None
    result       = { "waba_id" : args.waba_id }
    if args.flow_id :
        response = httpx.get(
            f"{META_GRAPH_API_URL}/{flow_id}",
            headers = write_headers( content_type = False),
            params  = {
                "fields" : (
                    "status,validation_errors,endpoint_uri,whatsapp_business_account"
                ),
            },
            timeout = 30,
        )
        draft = parse_graph_response(response)
        if ( draft.get("whatsapp_business_account") or {} ).get("id") != args.waba_id :
            parser.error(
                f"In {here()}: Flow {flow_id} does not belong to WABA {args.waba_id}"
            )
        endpoint_uri = draft.get("endpoint_uri")
        if endpoint_uri :
            result["endpoint_uri"] = endpoint_uri
        
        flow_status = draft.get("status")
        if flow_status == "PUBLISHED" :
            result.update( flow_id = flow_id, flow_status = flow_status)
            print(json.dumps( result, indent = 2))
            return
        
        if flow_status != "DRAFT" :
            parser.error(f"In {here()}: Flow {flow_id} is not a draft")
        if draft.get("validation_errors") :
            parser.error(
                f"In {here()}: Flow {flow_id} has validation errors: "
                f"{json.dumps(draft['validation_errors'])}"
            )
    elif args.endpoint_base_uri :
        endpoint_uri = f"{args.endpoint_base_uri.rstrip('/')}/{args.waba_id}"
        result["endpoint_uri"] = endpoint_uri
    
    if endpoint_uri :
        print( f"Flow endpoint URI: {endpoint_uri}", file = sys.stderr)
        # The worker rejects malformed JSON before looking up a WABA or decrypting a request.
        try :
            probe = httpx.post(
                endpoint_uri,
                content = b"{",
                headers = { "Content-Type" : "application/json" },
                timeout = 10,
            )
        except httpx.RequestError as ex :
            raise SystemExit(f"Flow endpoint POST failed at {endpoint_uri}: {ex}") from ex
        if (
            ( not probe.is_success                    ) and
            ( probe.status_code not in {400, 421, 422} )
        ) :
            detail = probe.headers.get( "x-amzn-errortype", probe.reason_phrase)
            raise SystemExit(
                f"Flow endpoint POST rejected at {endpoint_uri}: "
                f"HTTP {probe.status_code} {detail}. "
                "Verify the public route forwards POST requests to the Flow worker."
            )
    
    if args.phone_number_ids :
        result.update(provision_flow_waba(
            args.waba_id,
            args.phone_number_ids,
            manual_db_fallback = True,
            stored_public_key  = stored_public_key,
        ))
    
    if args.flow_json :
        headers = write_headers()
        payload = {
            "name"       : args.flow_name or args.flow_json.stem,
            "categories" : args.flow_category or [ "OTHER" ],
            "flow_json"  : flow_json,
            "publish"    : False,
        }
        if endpoint_uri :
            payload["endpoint_uri"] = endpoint_uri
        
        response = httpx.post(
            url     = f"{META_GRAPH_API_URL}/{args.waba_id}/flows",
            headers = headers,
            json    = payload,
            timeout = 30,
        )
        created = parse_graph_response(response)
        flow_id = created.get("id")
        if not flow_id :
            raise RuntimeError(f"In {here()}: Meta did not return a new Flow ID")
        
        print( f"Created draft Flow {flow_id}", file = sys.stderr)
        
        if (
            ( created.get("success") is False ) or
            ( created.get("validation_errors") )
        ) :
            raise RuntimeError(
                f"In {here()}: Flow {flow_id} was not published: "
                f"{json.dumps(created)}"
            )
        
    if flow_id :
        try :
            response = httpx.post(
                url     = f"{META_GRAPH_API_URL}/{flow_id}/publish",
                headers = write_headers(),
                timeout = 30,
            )
            published = parse_graph_response(response)
            if published.get("success") is not True :
                raise MetaGraphError("Meta did not confirm publication")
        except ( MetaGraphError, httpx.RequestError) as ex :
            message = f"In {here()}: Could not confirm publication of Flow {flow_id}: {ex}"
            try :
                response = httpx.get(
                    f"{META_GRAPH_API_URL}/{flow_id}",
                    headers = write_headers( content_type = False),
                    params  = { "fields" : "health_status" },
                    timeout = 30,
                )
                health = parse_graph_response(response).get("health_status") or {}
            except ( MetaGraphError, httpx.RequestError) :
                health = {}
            for entity in health.get("entities", []) :
                for error in entity.get("errors", []) :
                    if description := error.get("error_description") :
                        message += f"\n{description}"
            raise SystemExit(
                f"{message}\nRetry with --waba-id {args.waba_id} --flow-id {flow_id}"
            ) from ex
        result.update({ "flow_id" : flow_id, "flow_status" : "PUBLISHED" })
    
    print(json.dumps( result, indent = 2))


if __name__ == "__main__" :
    load_dotenv(find_dotenv(usecwd = True))
    main()
