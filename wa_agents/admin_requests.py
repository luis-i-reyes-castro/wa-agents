"""
Transactional execution of the packaged contact-maintenance scripts.
"""

from fastapi import HTTPException
from pathlib import Path
from psycopg import Error as PsycopgError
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

from .supabase import async_pooled_connection


MAINTENANCE_SCRIPTS = {
    "reset_contact"                 : "reset_contact.sql",
    "reset_phone_number"            : "reset_phone_number.sql",
    "close_cases_and_flow_sessions" : "close_cases_and_flow_sessions.sql",
}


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
            status_code = 409
            detail = ex.diag.message_primary
        elif ex.sqlstate in { "55P03", "40P01" } :
            status_code = 409
            detail = "Maintenance scope is busy; retry when processing is idle"
        elif ex.sqlstate == "57014" :
            status_code = 504
            detail = "Maintenance timed out; the transaction was rolled back"
        else :
            status_code = 503
            detail = f"Database maintenance failed ({type(ex).__name__})"
        raise HTTPException(
            status_code = status_code,
            detail      = f"In {here()}: {detail}",
        ) from None
    
    return AdminRequestResult(notices = notices)
