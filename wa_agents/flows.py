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
import secrets
import shlex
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
from urllib.parse import urlsplit

import httpx

from cryptography.exceptions import InvalidTag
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
from psycopg import Error as PsycopgError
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
    AsyncSupabaseStorage,
    SyncSupabaseStorage,
)


HTTP_432_INVALID_FLOW_TOKEN = 432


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
    def _plain(
        body        : str,
        status_code : int = status.HTTP_200_OK,
    ) -> PlainTextResponse :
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
                    http_status     = status.HTTP_200_OK,
                    latency_ms      = round(
                        ( time.perf_counter() - started) * 1000
                    ),
                )
            return self._plain(
                encrypt_flow_response( response, aes_key, request_iv)
            )
        
        if not request.flow_token :
            return self._plain( "Missing flow token", HTTP_432_INVALID_FLOW_TOKEN)
        
        token_hash = flow_token_hash(request.flow_token)
        session    = await self.storage.get_flow_session(token_hash)
        if not session :
            return self._plain( "Invalid flow token", HTTP_432_INVALID_FLOW_TOKEN)
        if (
            (
                session["session_status"] in {
                    "completed",
                    "expired",
                    "failed",
                    "superseded",
                }
            ) or (
                session["expires_at"] <= datetime.now(UTC)
            )
        ) :
            if session["expires_at"] <= datetime.now(UTC) :
                await self.storage.update_flow_session( session["id"], "expired")
            
            return self._plain( "Expired flow token", HTTP_432_INVALID_FLOW_TOKEN)
        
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
            return self._plain( "Request already processing", status.HTTP_409_CONFLICT)
        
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
                http_status     = status.HTTP_200_OK,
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
            http_status     = status.HTTP_500_INTERNAL_SERVER_ERROR,
            latency_ms      = latency_ms,
            error_code      = error_code,
            error_message   = error_name,
        )
        await self.storage.update_flow_session(
            session["id"],
            "failed",
            last_error = { "code" : error_code },
        )
        return self._plain(
            "Flow handler failed",
            status.HTTP_500_INTERNAL_SERVER_ERROR,
        )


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


def provision_flow_waba(
    waba_id          : str,
    phone_number_ids : list[str],
    *,
    database_url     : str | None = None,
) -> dict[str, Any] :
    """
    Generate, persist, upload, and verify one WABA's Flow key pair \\
    Args:
        waba_id          : Meta WhatsApp Business Account ID
        phone_number_ids : Phone-number IDs that belong to the WABA
        database_url     : Optional PostgreSQL connection URL override
    Returns:
        Provisioned WABA, phone-number IDs, key fingerprint, and timestamp
    """
    private_key, public_key, fingerprint = generate_flow_key_pair()
    storage = SyncSupabaseStorage(database_url)
    record  = storage.upsert_flow_waba(
        waba_id,
        public_key,
        fingerprint,
        private_key,
    )
    if not record :
        raise RuntimeError(f"In {here()}: Unable to persist WhatsApp Flow WABA key")
    
    for phone_number_id in phone_number_ids :
        try :
            upload_flow_public_key( phone_number_id, public_key)
            response = httpx.get(
                f"{META_GRAPH_API_URL}/{phone_number_id}/whatsapp_business_encryption",
                headers = write_headers( content_type = False),
                timeout = 30,
            )
            keys = parse_graph_response(response).get( "data", [])
        
        except ( MetaGraphError, httpx.RequestError) as ex :
            raise RuntimeError(
                f"In {here()}: Flow key provisioning failed for '{phone_number_id}': {ex}"
            ) from ex
        
        signature = (
            keys[0].get("business_public_key_signature_status")
            if keys else None
        )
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


def check_flow_endpoint(
    endpoint_uri     : str,
    public_key       : str,
    *,
    data_api_version : str = "3.0",
) -> None :
    """
    Send an encrypted ping and require an authenticated, active endpoint response.
    """
    key = serialization.load_pem_public_key(public_key.encode("ascii"))
    if not isinstance( key, rsa.RSAPublicKey) :
        raise ValueError(f"In {here()}: Expected an RSA public key")
    
    aes_key = AESGCM.generate_key(bit_length = 128)
    iv      = secrets.token_bytes(16)
    payload = canonical_flow_json({
        "version" : data_api_version,
        "action"  : "ping",
    })
    
    encrypted_key = key.encrypt(
        aes_key,
        asymmetric_padding.OAEP(
            mgf       = asymmetric_padding.MGF1(hashes.SHA256()),
            algorithm = hashes.SHA256(),
            label     = None,
        ),
    )
    response = httpx.post(
        endpoint_uri,
        json = {
            "encrypted_aes_key"   : base64.b64encode(encrypted_key).decode("ascii"),
            "initial_vector"      : base64.b64encode(iv).decode("ascii"),
            "encrypted_flow_data" : base64.b64encode(
                AESGCM(aes_key).encrypt( iv, payload, None),
            ).decode("ascii"),
        },
        timeout = 30,
    )
    if not response.is_success :
        raise RuntimeError(
            f"In {here()}: Endpoint returned HTTP {response.status_code}"
        )
    
    try :
        plaintext = AESGCM(aes_key).decrypt(
            bytes( byte ^ 0xFF for byte in iv),
            base64.b64decode( response.text.strip(), validate = True),
            None,
        )
        health = json.loads(plaintext)
    
    except ( ValueError, InvalidTag) as ex :
        raise RuntimeError(
            f"In {here()}: Endpoint response is not valid encrypted JSON"
        ) from ex
    
    if (
        ( not isinstance( health, dict)             ) or
        ( not isinstance( health.get("data"), dict) ) or
        ( health["data"].get("status") != "active"  )
    ) :
        raise RuntimeError(
            f"In {here()}: Endpoint did not report data.status = active"
        )
    
    return


def main() -> None :
    """
    Create or manage a registered Flow, including its WABA's encryption keys
    """
    
    parser = argparse.ArgumentParser(
        description = "Create a Flow draft, or manage and check a registered Flow by name",
    )
    mode = parser.add_mutually_exclusive_group(required = True)
    mode.add_argument(
        "--create-draft",
        action = "store_true",
        help   = "Provision keys and register a draft; stop before endpoint checks",
    )
    mode.add_argument(
        "--reprovision-keys",
        action = "store_true",
        help   = "Replace the WABA keys and upload to the selected phone; preserve the Flow",
    )
    mode.add_argument(
        "--publish",
        action = "store_true",
        help   = "Check and publish a registered Flow by name without rotating keys",
    )
    mode.add_argument(
        "--update",
        action = "store_true",
        help   = "Replace a registered Flow's JSON and attempt republication",
    )
    mode.add_argument(
        "--health-check",
        action = "store_true",
        help   = "Check Meta health and encrypted endpoint ping without publishing",
    )
    mode.add_argument(
        "--compare",
        action = "store_true",
        help   = "Compare the current remote JSON with --flow-json without changing either",
    )
    mode.add_argument(
        "--download",
        action = "store_true",
        help   = "Download a registered Flow's current JSON without changing it",
    )
    parser.add_argument(
        "--output",
        type = Path,
        help = "Download destination (default: JSON to stdout); only with --download",
    )
    parser.add_argument(
        "--display-phone-number",
        required = True,
        help     = "Active business display phone number, including country code",
    )
    parser.add_argument(
        "--flow-json",
        type = Path,
        help = "Required for update/compare; draft creation reads <handler-key>.json",
    )
    parser.add_argument(
        "--handler-key",
        help = "Required for draft creation; also sets the Flow key, name, and JSON stem",
    )
    parser.add_argument(
        "--flow-name",
        help = "Required for existing-Flow operations; creation uses --handler-key",
    )
    parser.add_argument(
        "--flow-category",
        action  = "append",
        help    = (
            "Meta Flow category (default: CUSTOMER_SUPPORT); "
            "repeat for multiple categories"
        ),
    )
    parser.add_argument(
        "--endpoint-base-uri",
        help = "Public hostname or HTTPS origin; /flows/<WABA_ID> is appended",
    )
    args = parser.parse_args()
    
    if (
        ( args.output       ) and
        ( not args.download )
    ) :
        parser.error(f"In {here()}: --output requires --download")
    
    if args.create_draft :
        if not args.handler_key :
            parser.error(
                f"In {here()}: --create-draft requires --handler-key"
            )
        if any([ args.flow_json, args.flow_name ]) :
            parser.error(
                f"In {here()}: --create-draft derives the JSON filename and "
                f"Flow name from --handler-key"
            )
        args.flow_json = Path(f"{args.handler_key}.json")
        args.flow_name = args.handler_key
    
    else :
        operation = (
            "--reprovision-keys"
            if args.reprovision_keys else
            "--compare"
            if args.compare else
            "--download"
            if args.download else
            "--health-check"
            if args.health_check else
            "--update"
            if args.update   else
            "--publish"
        )
        
        if not args.flow_name :
            parser.error(f"In {here()}: {operation} requires --flow-name")
        
        if ( ( args.update or args.compare ) and ( not args.flow_json ) ) :
            parser.error(f"In {here()}: {operation} requires --flow-json")
        
        if any([
            args.flow_json if not ( args.update or args.compare ) else None,
            args.handler_key,
            args.flow_category,
            args.endpoint_base_uri,
        ]) :
            parser.error(
                f"In {here()}: {operation} reuses the registered Flow's metadata"
            )
    
    endpoint_base_uri = None
    
    if args.endpoint_base_uri :
        
        endpoint_base_uri = args.endpoint_base_uri
        if "://" not in endpoint_base_uri :
            endpoint_base_uri = f"https://{endpoint_base_uri}"
        
        try :
            origin = urlsplit(endpoint_base_uri)
            if (
                ( origin.scheme != "https"       ) or
                ( not origin.hostname            ) or
                ( origin.username is not None    ) or
                ( origin.password is not None    ) or
                ( origin.port == 0               ) or
                ( any(char.isspace() for char in endpoint_base_uri) ) or
                ( origin.path not in { "", "/" } ) or
                ( origin.query                   ) or
                ( origin.fragment                )
            ) :
                raise ValueError("Expected an HTTPS hostname without a path")
        
        except ValueError as ex :
            parser.error(f"In {here()}: Invalid --endpoint-base-uri: {ex}")
        
        endpoint_base_uri = endpoint_base_uri.rstrip("/")
    
    if args.flow_json :
        try :
            flow_json = (
                args.flow_json.read_bytes()
                if args.compare else
                args.flow_json.read_text(encoding = "utf-8")
            )
            definition = json.loads(flow_json)
        
        except ( OSError, ValueError) as ex :
            parser.error(f"In {here()}: Cannot read Flow JSON: {ex}")
        
        if not isinstance( definition, dict) :
            parser.error(f"In {here()}: Flow JSON must contain an object")
        if (
            ( args.create_draft                  ) and
            ( definition.get("data_api_version") ) and
            ( not args.endpoint_base_uri         )
        ) :
            parser.error(
                f"In {here()}: Endpoint-backed Flows require --endpoint-base-uri"
            )
    
    registered = None
    try :
        storage = SyncSupabaseStorage()
        operator = storage.get_wa_operator_by_display(args.display_phone_number)
        if operator is None :
            parser.error(f"In {here()}: No active business phone registration found")
        waba_id         = operator["waba_id"]
        phone_number_id = operator["phone_number_id"]
        
        if not args.create_draft :
            matches = storage.get_active_flows_by_name( waba_id, args.flow_name)
            if len(matches) != 1 :
                parser.error(
                    f"In {here()}: Expected one active Flow registration with this "
                    f"name in the selected WABA, found {len(matches)}"
                )
            registered = matches[0]
            if args.update :
                storage.check_flow_registration( waba_id, registered)
            if args.reprovision_keys :
                storage.check_flow_waba_provisioning(waba_id)
        else :
            if storage.get_active_flow( waba_id, args.handler_key) :
                parser.error(
                    f"In {here()}: An active Flow already uses this --handler-key "
                    "as its Flow key in the selected WABA. "
                    "Use --publish for the existing Flow; "
                    "no keys were provisioned and no draft was created."
                )
            storage.check_flow_waba_provisioning(waba_id)
    
    except ( PsycopgError, RuntimeError) as ex :
        raise SystemExit(
            f"In {here()}: Database preflight failed ({type(ex).__name__}). "
            "Check the database connection and lookup permissions, "
            "SELECT/INSERT/UPDATE permissions for the upserts, and, for key setup, "
            "ENCRYPTION_KEY. No keys were provisioned and no Flow was created, "
            "updated, or published."
        ) from ex
    
    flow_id           = registered["flow_id"] if registered else None
    flow_name         = args.flow_name
    flow_status       = "DRAFT"
    endpoint_uri      = None
    validation_errors = []
    flow_json_version = (
        definition.get( "version", "7.1") if args.flow_json else "7.1"
    )
    data_api_version  = (
        definition.get( "data_api_version", "3.0") if args.flow_json else "3.0"
    )
    flow_key          = registered["flow_key"]    if registered else args.handler_key
    handler_key       = registered["handler_key"] if registered else args.handler_key
    result            = { "waba_id" : waba_id }
    
    if not args.create_draft :
        metadata_error = None
        try :
            response = httpx.get(
                f"{META_GRAPH_API_URL}/{flow_id}",
                headers = write_headers( content_type = False),
                params  = {
                    "fields" : (
                        "name,status,validation_errors,"
                        "endpoint_uri,whatsapp_business_account,json_version,data_api_version"
                        + (
                            f",health_status.phone_number({phone_number_id})"
                            if args.health_check else ""
                        )
                    ),
                },
                timeout = 30,
            )
        
            draft = parse_graph_response(response)
        except ( MetaGraphError, httpx.RequestError) as ex :
            if not args.health_check :
                raise
            metadata_error = f"Meta health lookup failed ({type(ex).__name__})"
            draft = {}
        
        if (
            ( metadata_error is None ) and
            ( ( draft.get("whatsapp_business_account") or {} ).get("id") != waba_id )
        ) :
            parser.error(
                f"In {here()}: Flow {flow_id} does not belong to WABA {waba_id}"
            )
        
        endpoint_uri = (
            registered.get("endpoint_uri")
            if metadata_error else
            draft.get("endpoint_uri")
        )
        flow_name    = draft.get("name") or args.flow_name
        if endpoint_uri :
            result["endpoint_uri"] = endpoint_uri
        
        flow_status = draft.get("status")
        if (
            ( not args.health_check                       ) and
            ( flow_status not in { "DRAFT", "PUBLISHED" } )
        ) :
            parser.error(f"In {here()}: Flow {flow_id} is neither draft nor published")
        
        flow_json_version = draft.get("json_version")      or "7.1"
        data_api_version  = draft.get("data_api_version")  or "3.0"
        validation_errors = draft.get("validation_errors") or []
    
    elif endpoint_base_uri :
        endpoint_uri = f"{endpoint_base_uri}/flows/{waba_id}"
        result["endpoint_uri"] = endpoint_uri
    
    if args.reprovision_keys :
        print(
            "Replacing the shared WABA key pair in the database and uploading it "
            "only to the selected phone number. Other numbers using this WABA's "
            "endpoint must use the same public key. If this fails, the database "
            "or Meta may already have changed; inspect state before retrying.",
            file = sys.stderr,
        )
        result.update(
            provision_flow_waba(
                waba_id          = waba_id,
                phone_number_ids = [ phone_number_id ],
                database_url     = storage.database_url,
            )
        )
        result.update(
            flow_id     = flow_id,
            flow_name   = flow_name,
            flow_status = flow_status,
        )
        
        print(json.dumps( result, indent = 2))
        
        return
    
    if args.download or args.compare :
        response = httpx.get(
            f"{META_GRAPH_API_URL}/{flow_id}/assets",
            headers = write_headers( content_type = False),
            timeout = 30,
        )
        assets = parse_graph_response(response).get( "data", [])
        
        definitions = [
            asset for asset in assets if asset.get("asset_type") == "FLOW_JSON"
        ]
        if len(definitions) != 1 :
            raise RuntimeError(
                f"In {here()}: Expected one FLOW_JSON asset, found {len(definitions)}"
            )
        
        download_url = definitions[0].get("download_url")
        if not download_url :
            raise RuntimeError(
                f"In {here()}: Meta did not return an asset download URL"
            )
        
        # The signed CDN URL does not need the Graph API bearer token.
        try :
            response = httpx.get(
                url              = download_url,
                follow_redirects = True,
                timeout          = 30,
            )
        except httpx.RequestError as ex :
            raise SystemExit(
                f"In {here()}: Flow JSON download failed ({type(ex).__name__})"
            ) from None
        
        if not response.is_success :
            raise RuntimeError(
                f"In {here()}: Flow JSON download returned HTTP {response.status_code}"
            )
        
        try :
            definition = response.json()
        except ValueError as ex :
            raise RuntimeError(
                f"In {here()}: Downloaded asset is not valid JSON"
            ) from ex
        
        if not isinstance( definition, dict) :
            raise RuntimeError(
                f"In {here()}: Downloaded Flow JSON must contain an object"
            )
        
        # Preserve the uploaded layout, including inline objects and arrays.
        content = response.content
        if args.compare :
            if flow_json == content :
                print("Files are identical byte-by-byte.")
            elif (
                canonical_flow_json(json.loads(flow_json)) ==
                canonical_flow_json(definition           )
            ) :
                print(
                    "Files differ byte-by-byte, but their canonical JSON "
                    "representations are identical."
                )
            else :
                print("Files differ: their canonical JSON representations are different.")
                raise SystemExit(1)
            return
        
        if args.output :
            try :
                args.output.write_bytes(content)
            except OSError as ex :
                parser.error(f"In {here()}: Cannot write downloaded Flow JSON: {ex}")
        else :
            sys.stdout.buffer.write(content)
        
        print(
            f"Downloaded Flow '{flow_name}' ({flow_status}) to {args.output or 'stdout'}",
            file = sys.stderr,
        )
        
        return
    
    if endpoint_uri :
        print( f"Flow endpoint URI: {endpoint_uri}", file = sys.stderr)
    
    if args.health_check :
        
        health = draft.get("health_status") or {}
        flow_health = [
            entity for entity in health.get( "entities", [])
            if entity.get("entity_type") == "FLOW"
        ]
        endpoint_errors = [
            error for entity in flow_health for error in entity.get( "errors", [])
            if any(
                term in error.get( "error_description", "").lower()
                for term in ( "endpoint", "health check")
            )
        ]
        meta_endpoint_health = { "status" : "unknown" }
        if metadata_error :
            result["meta_health_error"] = metadata_error
            result["endpoint_uri_source"] = "database"
        elif endpoint_errors or flow_status in { "BLOCKED", "THROTTLED" } :
            meta_endpoint_health = {
                "status" : "unavailable",
                "errors" : endpoint_errors,
            }
        elif not endpoint_uri :
            meta_endpoint_health["status"] = (
                "not_configured" if draft.get("data_api_version") else "not_required"
            )
        elif (
            ( health.get("can_send_message") == "AVAILABLE" ) or
            any( entity.get("can_send_message") == "AVAILABLE" for entity in flow_health )
        ) :
            meta_endpoint_health["status"] = "available"
        
        local_endpoint_health = { "status" : "unknown" }
        if endpoint_uri :
            checking_endpoint = False
            try :
                response = httpx.get(
                    f"{META_GRAPH_API_URL}/{phone_number_id}/whatsapp_business_encryption",
                    headers = write_headers( content_type = False),
                    timeout = 30,
                )
                keys = parse_graph_response(response).get( "data", [])
                if (
                    ( len(keys) != 1                                                 ) or
                    ( keys[0].get("business_public_key_signature_status") != "VALID" ) or
                    ( not keys[0].get("business_public_key")                         )
                ) :
                    raise RuntimeError(
                        f"In {here()}: Expected one uploaded public key "
                        f"with VALID signature"
                    )
                checking_endpoint = True
                check_flow_endpoint(
                    endpoint_uri,
                    keys[0]["business_public_key"],
                    data_api_version = (
                        registered.get("data_api_version") or "3.0"
                        if metadata_error else data_api_version
                    ),
                )
            except httpx.RequestError as ex :
                local_endpoint_health = {
                    "status" : "failed" if checking_endpoint else "unknown",
                    "error"  : f"Connection failed ({type(ex).__name__})",
                }
            except ( RuntimeError, ValueError) as ex :
                local_endpoint_health = {
                    "status" : "failed" if checking_endpoint else "unknown",
                    "error"  : str(ex),
                }
            else :
                local_endpoint_health = {
                    "status" : "active",
                }
        
        elif not metadata_error :
            if draft.get("data_api_version") :
                local_endpoint_health = {
                    "status" : "not_configured",
                    "error"  : "Missing endpoint URI",
                }
            else :
                local_endpoint_health["status"] = "not_required"
        
        healthy = (
            ( health.get("can_send_message") == "AVAILABLE"                     ) and
            ( flow_status in { "DRAFT", "PUBLISHED" }                           ) and
            ( not validation_errors                                             ) and
            ( local_endpoint_health["status"] in { "active", "not_required" }   ) and
            ( meta_endpoint_health["status"] in { "available", "not_required" } )
        )
        result.update(
            flow_id               = flow_id,
            flow_name             = flow_name,
            flow_status           = flow_status,
            health_status         = health,
            validation_errors     = validation_errors,
            local_endpoint_health = local_endpoint_health,
            meta_endpoint_health  = meta_endpoint_health,
            healthy               = healthy,
        )
        
        if meta_endpoint_health["status"] == "unavailable" :
            try :
                latest = storage.get_latest_flow_endpoint_availability( waba_id, flow_id)
            except ( PsycopgError, RuntimeError) as ex :
                result["availability_webhook_error"] = (
                    f"Webhook lookup failed ({type(ex).__name__})"
                )
            else :
                if latest :
                    latest["received_at"] = latest["received_at"].isoformat()
                result["last_availability_webhook"] = latest
                print(
                    "Last availability webhook is historical; it may predate this check."
                    if latest else
                    "No endpoint-availability webhook found for this Flow in the database.",
                    file = sys.stderr,
                )
        
        print(
            f"Local endpoint: {local_endpoint_health['status']}. "
            f"Meta endpoint: {meta_endpoint_health['status']}.",
            file = sys.stderr,
        )
        print(json.dumps( result, indent = 2))
        print(
            "Health check passed." if healthy else
            "Health check failed, is limited, or could not be completed; "
            "inspect both results.",
            file = sys.stderr,
        )
        
        if not healthy :
            raise SystemExit(1)
        
        return
    
    if args.create_draft :
        result.update( provision_flow_waba( waba_id, [ phone_number_id ]) )
    
    if args.update :
        if (
            ( definition.get("data_api_version") ) and
            ( not endpoint_uri                   )
        ) :
            parser.error(
                f"In {here()}: This definition requires a data endpoint; "
                "configure the existing Flow's endpoint in WhatsApp Manager first."
            )
        
        response = httpx.post(
            url     = f"{META_GRAPH_API_URL}/{flow_id}/assets",
            headers = write_headers( content_type = False),
            data    = {
                "name"       : "flow.json",
                "asset_type" : "FLOW_JSON",
            },
            files   = {
                "file" : ( "flow.json", flow_json, "application/json" )
            },
            timeout = 30,
        )
        
        updated = parse_graph_response(response)
        if updated.get("success") is not True :
            raise RuntimeError(
                f"In {here()}: Meta did not confirm the JSON update for "
                f"Flow with ID '{flow_id}': {json.dumps(updated)}"
            )
        
        flow_status       = "DRAFT"
        flow_json_version = definition.get( "version", "7.1")
        data_api_version  = definition.get( "data_api_version", "3.0")
        validation_errors = updated.get("validation_errors") or []
        
        print( f"Updated draft Flow {flow_id}", file = sys.stderr)
    
    elif args.create_draft :
        
        headers = write_headers()
        payload = {
            "name"       : flow_name,
            "categories" : args.flow_category or [ "CUSTOMER_SUPPORT" ],
            "flow_json"  : flow_json,
            "publish"    : False,
        }
        if endpoint_uri :
            payload["endpoint_uri"] = endpoint_uri
        
        response = httpx.post(
            url     = f"{META_GRAPH_API_URL}/{waba_id}/flows",
            headers = headers,
            json    = payload,
            timeout = 30,
        )
        created = parse_graph_response(response)
        flow_id = created.get("id")
        if not flow_id :
            raise RuntimeError(f"In {here()}: Meta did not return a new Flow ID")
        
        print( f"Created draft Flow {flow_id}", file = sys.stderr)
        
        validation_errors = created.get("validation_errors") or []
        if created.get("success") is False :
            validation_errors = validation_errors or [ "Meta rejected the Flow definition" ]
        
    publish_command = shlex.join([
        "python", "-m", "wa_agents.flows", "--publish",
        "--display-phone-number", args.display_phone_number,
        "--flow-name", flow_name,
    ])
    
    if flow_id :
        registration = {
            "waba_id"           : waba_id,
            "flow_key"          : flow_key,
            "flow_id"           : flow_id,
            "flow_name"         : flow_name,
            "handler_key"       : handler_key,
            "flow_status"       : flow_status,
            "flow_json_version" : flow_json_version,
            "data_api_version"  : data_api_version,
            "endpoint_uri"      : endpoint_uri,
        }
        if not storage.upsert_flow(**(registration)) :
            raise RuntimeError(
                f"In {here()}: Flow {flow_id} could not be registered; "
                "provision this WABA's encryption key first."
            )
        
        result.update( flow_id = flow_id, flow_status = flow_status)
        print(
            f"Registered Flow {flow_id} as {flow_key} ({flow_status})",
            file = sys.stderr,
        )
        
        if flow_status == "PUBLISHED" :
            print(json.dumps( result, indent = 2))
            return
        if validation_errors :
            raise RuntimeError(
                f"In {here()}: Flow {flow_id} is registered but has validation errors: "
                f"{json.dumps(validation_errors)}"
            )
        
    if args.create_draft :
        result["publication_pending"] = True
        print(json.dumps( result, indent = 2))
        print(
            f"\nDraft '{flow_name}' is registered. Publication is pending.",
            file = sys.stderr,
        )
        if endpoint_uri :
            print(
                f"Before publishing, exempt this endpoint from incoming payload filters "
                f"so Meta's encrypted POST requests reach the worker:\n  {endpoint_uri}\n"
                "Ensure the worker can decrypt and answer the endpoint health check.",
                file = sys.stderr,
            )
        print( f"Then run:\n  {publish_command}", file = sys.stderr)
        return
    
    # Meta validates endpoint health from its network during publication.
    # Local endpoint DNS or reachability must not prevent the Graph API request.
    endpoint_issue = None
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
            message = (
                f"In {here()}: Could not confirm publication of Flow {flow_id}: {ex}"
            )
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
            
            for entity in health.get( "entities", []) :
                for error in entity.get( "errors", []) :
                    if description := error.get("error_description") :
                        message += f"\n{description}"
            
            if (
                ( isinstance( ex, MetaGraphError) ) and
                ( endpoint_uri                    ) and
                (
                    ( "endpoint" in message.lower()     ) or
                    ( "health check" in message.lower() )
                )
            ) :
                endpoint_issue = message
            else :
                raise SystemExit(
                    f"{message}\nRetry with:\n  {publish_command}"
                ) from ex
        else :
            registration["flow_status"] = "PUBLISHED"
            if not storage.upsert_flow(**(registration)) :
                raise RuntimeError(
                    f"In {here()}: Flow {flow_id} was published but its registration "
                    "could not be updated; use --publish with the same Flow name."
                )
            
            result.update({ "flow_id" : flow_id, "flow_status" : "PUBLISHED" })
    
    if endpoint_issue :
        result.update(
            flow_id             = flow_id,
            flow_status         = "DRAFT",
            publication_pending = True,
        )
        print(json.dumps( result, indent = 2))
        print(
            f"\nFlow '{flow_name}' ({flow_id}) is saved as a DRAFT. "
            f"Publication is waiting for endpoint setup.\n\n"
            f"Implement or configure the Flow endpoint at:\n"
            f"  {endpoint_uri}\n"
            f"Allow public HTTPS POST requests to reach the worker and ensure it can "
            f"decrypt and answer Meta's health check with the provisioned WABA key.\n\n"
            f"Once the endpoint is ready, open:\n"
            f"  WhatsApp Manager → Flows → {flow_name} → Health check (GOOD) → Publish\n\n"
            f"Keep this draft and the existing encryption key; "
            f"neither needs to be created again.\n"
            f"Alternatively, retry publication from the terminal:\n"
            f"  {publish_command}\n\n"
            f"Check details: {endpoint_issue}"
        )
        raise SystemExit(0)
    
    print(json.dumps( result, indent = 2))


if __name__ == "__main__" :
    load_dotenv(find_dotenv(usecwd = True))
    main()
