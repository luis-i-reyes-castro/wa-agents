"""
Contact and encryption key maintenance for authenticated administrators.
"""

import os

from collections.abc import Callable
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Request,
    status,
)
from fastapi.responses import JSONResponse
from pathlib import Path
from psycopg import Error as PsycopgError
from psycopg.errors import ExternalRoutineInvocationException
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
)
from typing import Literal

from sofia_utils.printing import get_qualname as here
from sofia_utils.psycopg import load_sql_script
from sofia_utils.pydantic import NO_WS_str

from . import maintenance
from .supabase import async_pooled_connection


MAINTENANCE_SCRIPTS = {
    "reset_contact"                 : "reset_contact.sql",
    "reset_phone_number"            : "reset_phone_number.sql",
    "close_cases_and_flow_sessions" : "close_cases_and_flow_sessions.sql",
}


async def _require_empty_request( request : Request) -> None :
    """
    Reject client-supplied parameters without parsing or echoing secret material.
    """
    if (
        ( request.query_params ) or
        ( await request.body() )
    ) :
        raise HTTPException(
            status_code = status.HTTP_400_BAD_REQUEST,
            detail      = f"In {here()}: Key operations take no query or body",
        )


def register_key_admin_routes(
    app                 : FastAPI,
    *,
    database_url        : str,
    require_admin_token : Callable[..., None],
    allow_rotation      : bool,
) -> None :
    """
    Register directly so the combined server can check for webhook path collisions.
    Only the standalone maintenance app may use the replacement secret.
    FastAPI runs these synchronous database operations in its thread pool.
    """
    dependencies = [
        Depends(require_admin_token),
        Depends(_require_empty_request),
    ]
    
    @app.get( "/admin/check-key", dependencies = dependencies)
    def check_key() -> JSONResponse :
        
        return _run_key_request( database_url, "check", use_new_key = allow_rotation)
    
    @app.post( "/admin/init-key-check", dependencies = dependencies)
    def init_key_check() -> JSONResponse :
        
        return _run_key_request( database_url, "initialize")
    
    if allow_rotation :
        
        @app.post( "/admin/rotate-key", dependencies = dependencies)
        def rotate_key() -> JSONResponse :
            
            return _run_key_request( database_url, "rotate", use_new_key = True)
    
    return


def _run_key_request(
    database_url : str,
    operation    : Literal[ "check", "initialize", "rotate"],
    *,
    use_new_key  : bool = False,
) -> JSONResponse :
    """
    Use only injected secrets and return no driver diagnostics or key material.
    Serialize marker reads with rotation so an interrupted request can be reconciled.
    """
    key     = os.getenv( "ENCRYPTION_KEY", "")
    new_key = os.getenv( "NEW_ENCRYPTION_KEY", "") if use_new_key else ""
    if not key.strip() :
        raise HTTPException(
            status_code = status.HTTP_503_SERVICE_UNAVAILABLE,
            detail      = f"In {here()}: ENCRYPTION_KEY is missing or blank",
        )
    
    try :
        if operation == "check" :
            with maintenance._maintenance_connection(database_url) as conn :
                conn.execute(
                    load_sql_script( sql_text = maintenance.SQL_LOCK_MAINTENANCE),
                    { "lock_id" : maintenance.MAINTENANCE_LOCK },
                )
                valid  = maintenance.check_key( conn, key)
                result = {
                    "initialized" : valid is not None,
                    "valid"       : valid,
                }
                if new_key.strip() :
                    result["new_key_valid"] = maintenance.check_key( conn, new_key)
        
        elif operation == "initialize" :
            created = maintenance.initialize_key_check( database_url, key)
            result  = {
                "success" : True,
                "created" : created,
            }
        
        else :
            if not new_key.strip() :
                raise HTTPException(
                    status_code = status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail      = f"In {here()}: NEW_ENCRYPTION_KEY is missing or blank",
                )
            if key == new_key :
                raise HTTPException(
                    status_code = status.HTTP_409_CONFLICT,
                    detail      = f"In {here()}: The two keys must differ",
                )
            counts = maintenance.rotate_key( database_url, key, new_key)
            result = {
                "success"    : True,
                "counts"     : counts,
                "message"    : "Key rotation succeeded. Deployment secrets are unchanged.",
                "next_steps" : [
                    "Before shutdown, confirm GET /admin/check-key returns "
                    "valid=false and new_key_valid=true. Otherwise, stop and investigate.",
                    "Stop the worker's maintenance container or service.",
                    "In your secrets manager, retain the old key for backups and copy "
                    "the value of NEW_ENCRYPTION_KEY into ENCRYPTION_KEY.",
                    "Set NEW_ENCRYPTION_KEY to an empty string or unset it.",
                    "Recreate the normal worker and restart other users of the key "
                    "with the updated secret.",
                    "Confirm GET /admin/check-key returns valid=true and the worker "
                    "resumes processing messages.",
                ],
            }
    
    except ( ValueError, ExternalRoutineInvocationException ) :
        raise HTTPException(
            status_code = status.HTTP_409_CONFLICT,
            detail      = f"In {here()}: Check the marker, current key and ciphertext",
        ) from None
    
    except PsycopgError as exc :
        
        if exc.sqlstate in { "55P03", "40P01" } :
            status_code = status.HTTP_409_CONFLICT
            detail = "Database maintenance is busy"
        
        elif exc.sqlstate == "57014" :
            status_code = status.HTTP_504_GATEWAY_TIMEOUT
            detail = "Key maintenance timed out"
        
        else :
            status_code = status.HTTP_503_SERVICE_UNAVAILABLE
            detail = "Database operation failed"
        
        raise HTTPException(
            status_code = status_code,
            detail      = f"In {here()}: {detail}",
        ) from None
    
    return JSONResponse(
        content = result,
        headers = { "Cache-Control" : "no-store" },
    )


class ContactMaintenanceRequest (BaseModel) :
    """
    Match one contact by wa_id or user_id on a business display number, or all numbers.
    """
    
    model_config = ConfigDict( extra = "forbid")
    
    business_display_phone_number : NO_WS_str
    contact_identifier            : NO_WS_str


class CloseCasesRequest (ContactMaintenanceRequest) :
    """
    Close cases and reset burst scores, optionally superseding open Flow sessions.
    """
    
    close_flow_sessions : StrictBool = True


class PhoneResetRequest (BaseModel) :
    """
    Reset all contacts on the active registration of one display number.
    """
    
    model_config = ConfigDict( extra = "forbid")
    
    business_display_phone_number : str = Field(pattern = r"^\+?[0-9]+$")


class AdminRequestResult (BaseModel) :
    """
    A committed script execution and any PostgreSQL notices it emitted.
    """
    
    success : bool = True
    notices : list[str]


async def run_admin_request(
    operation : Literal[
        "close_cases_and_flow_sessions",
        "reset_contact",
        "reset_phone_number",
    ],
    command      : ContactMaintenanceRequest | CloseCasesRequest | PhoneResetRequest,
    database_url : str,
) -> AdminRequestResult :
    """
    Lock the selected registrations, reject active workers, and commit one script.
    Inputs use bound transaction-local settings, never SQL string interpolation.
    """
    
    sql_directory = Path(__file__).parent / "sql"
    
    statement = Path( sql_directory / MAINTENANCE_SCRIPTS[operation] ).read_text(
        encoding = "utf-8",
    ).replace(
        "'<BUSINESS_DISPLAY_PHONE_NUMBER>'",
        "current_setting('wa_agents.admin_business_phone')",
    ).replace(
        "'<WA_ID_OR_USER_ID>'",
        "current_setting('wa_agents.admin_contact')",
    ).replace(
        "v_close_flow_sessions     BOOLEAN := TRUE;",
        "v_close_flow_sessions BOOLEAN := "
        "current_setting('wa_agents.admin_close_flows')::BOOLEAN;",
    )
    parameters = {
        "business_phone" : command.business_display_phone_number,
        "contact"        : getattr( command, "contact_identifier", ""),
        "active_only"    : str(operation == "reset_phone_number").lower(),
        "close_flows"    : str(getattr( command, "close_flow_sessions", True)).lower(),
    }
    notices = []
    notice_handler = lambda notice : notices.append(notice.message_primary)
    
    try :
        async with async_pooled_connection(database_url) as connection :
            connection.add_notice_handler(notice_handler)
            try :
                await connection.execute(
                    "SET LOCAL lock_timeout = '3s'; "
                    "SET LOCAL statement_timeout = '30s'"
                )
                await connection.execute(
                    "SELECT "
                    "set_config('wa_agents.admin_business_phone', "
                    "%(business_phone)s, true), "
                    "set_config('wa_agents.admin_contact', %(contact)s, true), "
                    "set_config('wa_agents.admin_active_only', %(active_only)s, true), "
                    "set_config('wa_agents.admin_close_flows', %(close_flows)s, true)",
                    parameters,
                )
                await connection.execute(load_sql_script(
                    sql_directory / "admin_maintenance_preflight.sql",
                ))
                await connection.execute(statement)
            finally :
                connection.remove_notice_handler(notice_handler)
    
    except PsycopgError as ex :
        if ex.sqlstate == "P0001" :
            status_code = status.HTTP_409_CONFLICT
            detail = ex.diag.message_primary
        elif ex.sqlstate in { "55P03", "40P01" } :
            status_code = status.HTTP_409_CONFLICT
            detail = "Maintenance scope is busy; retry when processing is idle"
        elif ex.sqlstate == "57014" :
            status_code = status.HTTP_504_GATEWAY_TIMEOUT
            detail = "Maintenance timed out; the transaction was rolled back"
        else :
            status_code = status.HTTP_503_SERVICE_UNAVAILABLE
            detail = f"Database maintenance failed ({type(ex).__name__})"
        raise HTTPException(
            status_code = status_code,
            detail      = f"In {here()}: {detail}",
        ) from None
    
    return AdminRequestResult(notices = notices)
