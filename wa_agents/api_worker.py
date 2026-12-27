#!/usr/bin/env python3
"""
FastAPI worker for normalized inbound WhatsApp messages.
"""

import asyncio
import logging
import os
import time

from collections.abc import (
    Callable,
    Mapping,
)
from contextlib import (
    asynccontextmanager,
    suppress,
)
from dataclasses import dataclass
from datetime import (
    UTC,
    datetime,
    timedelta,
)
from fastapi import (
    Depends,
    FastAPI,
    HTTPException,
    Request,
    status,
)
from fastapi.responses import (
    JSONResponse,
    PlainTextResponse,
)
from fastapi.security import (
    HTTPAuthorizationCredentials,
    HTTPBearer,
)
from inspect import iscoroutinefunction
from pydantic import (
    TypeAdapter,
    ValidationError,
)
from secrets import compare_digest
from traceback import format_exc
from typing import (
    Any,
    AsyncIterator,
)
from uuid import UUID

from sofia_utils.printing import get_qualname as here
from sofia_utils.pydantic import NO_WS_str

from .admin_preflight import (
    FLOW_SCRIPTS,
    MaintenanceAdminOperation,
    run_admin_preflight,
)
from .admin_requests import (
    MAINTENANCE_SCRIPTS,
    AdminRequestResult,
    CloseCasesRequest,
    ContactMaintenanceRequest,
    PhoneResetRequest,
    register_key_admin_routes,
    run_admin_request,
)
from .case_handler_base import (
    WhatsAppCaseHandlerClass,
    WhatsAppCaseHandlerObject,
)
from .database_queue import (
    AsyncWhatsAppDatabaseQueue,
    WhatsAppDatabaseQueue,
)
from .flow_admin import (
    FlowAdminCommand,
    FlowAdminOperation,
    FlowAdminResult,
    run_flow_command,
)
from .flows import WhatsAppFlowEndpoint
from .io_functions import async_fetch_media
from .io_models import (
    WhatsApp_IB_Message,
    WhatsApp_IB_MessageEcho,
    WhatsApp_IB_Profile,
)
from .supabase import (
    SyncSupabaseStorage,
    async_pooled_connection,
    get_database_url,
    sync_pooled_conection,
    WhatsAppDatabaseRecord_Business,
    WhatsAppDatabaseRecord_Contact,
)


@dataclass( frozen = True)
class HandlerJob :
    """
    Everything required to reconstruct a contact-bound handler.
    """
    queue_row_id          : int
    route_by_phone_number : int | None
    route_by_contact      : int | None
    handler_key           : str
    
    operator              : WhatsAppDatabaseRecord_Business
    user                  : WhatsAppDatabaseRecord_Contact
    api_inbound_msg_id    : int
    owner_token           : UUID | str
    
    case_stale_hours      : int
    response_delay        : float
    max_response_delay    : float
    burst_decay_period    : timedelta
    silence_timeout       : timedelta | None


@dataclass( frozen = True)
class TimedHandlerJob :
    """
    One contact's delayed response and its trailing-edge deadline.
    """
    job           : HandlerJob
    response_time : float


class JobTimeDict ( dict[ int, TimedHandlerJob] ) :
    """
    Delayed responses keyed by contact row ID.
    """

    def schedule( self, job : HandlerJob, response_time : float) -> None :
        self[job.user.row_id] = TimedHandlerJob( job, response_time)
        return

    def get_all(self) -> list[HandlerJob] :
        return [ timed.job for timed in self.values() ]
    
    def get_due_now(self) -> list[HandlerJob] :
        now = time.time()
        return [
            timed.job
            for timed in self.values()
            if timed.response_time <= now
        ]
    
    def mark_as_done( self, job : HandlerJob) -> None :
        timed = self.get(job.user.row_id)
        if timed and ( timed.job == job ) :
            self.pop( job.user.row_id, None)
        return


def _message_timestamp( value : datetime | str) -> str :
    
    if isinstance( value, datetime) :
        return str(int(value.timestamp()))
    
    return str(value)


def _job_and_message(
    item : dict[str, Any],
) -> tuple[ HandlerJob, WhatsApp_IB_Message] :
    """
    Reconstruct handler inputs from `get_inbound_message.sql` output.
    """
    profile = (
        WhatsApp_IB_Profile(
            name     = item["profile_name"],
            username = item.get("profile_username"),
        )
        if item.get("profile_name") else None
    )
    operator = WhatsAppDatabaseRecord_Business(
        row_id               = item["business"],
        waba_id              = item["waba_id"],
        display_phone_number = item["display_phone_number"],
        phone_number_id      = item["phone_number_id"],
    )
    user = WhatsAppDatabaseRecord_Contact(
        row_id  = item["contact"],
        profile = profile,
        wa_id   = item.get("wa_id"),
        user_id = item.get("user_id"),
    )
    
    msg_data = dict(item["msg_data"])
    msg_data.update(
        {
            "from"         : item.get("wa_id"),
            "from_user_id" : item.get("user_id"),
            "id"           : item["msg_id"],
            "timestamp"    : _message_timestamp(item["msg_ts"]),
            "type"         : item["msg_type"],
        }
    )
    MsgBM   = WhatsApp_IB_MessageEcho if item["is_echo"] else WhatsApp_IB_Message
    message = MsgBM.model_validate(msg_data)
    
    configured_timeout = item.get("silence_timeout_minutes")
    stale_hours        = item["case_stale_hours"]
    delay_seconds      = item["response_delay_seconds"]
    max_delay_seconds  = item["max_response_delay_seconds"]
    decay_minutes      = item["burst_decay_minutes"]
    if (
        ( stale_hours is None )       or
        ( delay_seconds is None )     or
        ( max_delay_seconds is None ) or
        ( decay_minutes is None )
    ) :
        raise ValueError(
            f"In {here()}: Claimed handler configuration is missing timing values"
        )
    silence_timeout = (
        timedelta( minutes = configured_timeout)
        if ( configured_timeout is not None ) else
        None
    )
    
    job = HandlerJob(
        queue_row_id          = item["row_id"],
        route_by_phone_number = item.get("route_by_phone_number"),
        route_by_contact      = item.get("route_by_contact"),
        handler_key           = item["handler_key"],
        operator              = operator,
        user                  = user,
        api_inbound_msg_id    = item["id"],
        owner_token           = item["owner_token"],
        case_stale_hours      = int(stale_hours),
        response_delay        = float(delay_seconds),
        max_response_delay    = float(max_delay_seconds),
        burst_decay_period    = timedelta( minutes = decay_minutes),
        silence_timeout       = silence_timeout,
    )
    
    return job, message


class WhatsAppAPIWorker (FastAPI) :
    """
    Asynchronous message worker and synchronous Flow data endpoint.
    """
    
    LEASE_HEARTBEAT_SECONDS  =  20.0
    SHUTDOWN_TIMEOUT_SECONDS =  30.0
    HANDLER_TIMEOUT_SECONDS  = 300.0
    
    DEFAULT_POLL_INTERVAL_BUSY : float = 1.0
    """ Poll interval in seconds while the worker has pending jobs. """
    
    DEFAULT_POLL_INTERVAL_IDLE : float = 1.0
    """ Poll interval in seconds while the worker is idle. """
    
    def __init__(
        self,
        *,
        configuration       : str | None = None,
        debug               : bool = False,
        enable_admin        : bool = False,
        flow_endpoint_path  : str = "/flows/{waba_id}",
        handler_cls         : WhatsAppCaseHandlerClass | None = None,
        handler_classes     : Mapping[ str, WhatsAppCaseHandlerClass] | None = None,
        poll_interval_busy  : float | None = None,
        poll_interval_idle  : float | None = None,
        queue               : AsyncWhatsAppDatabaseQueue | None = None,
        **kwargs            : Any,
    ) -> None :
        """
        Initialize the WhatsApp database queue worker app. \\
        Args:
            debug               : Whether to emit debug output
            enable_admin        : Register authenticated admin routes; requires ADMIN_TOKEN
            flow_endpoint_path  : Route for synchronous Flow data exchange
            handler_cls         : Case handler class invoked by the worker
            handler_classes     : Case handler classes keyed by their `HANDLER_KEY`
            poll_interval_busy  : Poll interval while the worker has pending jobs
            poll_interval_idle  : Poll interval while the worker is idle
            queue               : Optional async WhatsApp database queue
            server_name         : `api_worker_configurations.server_name`
            kwargs              : Forwarded to FastAPI
        """
        self._init_worker(
            configuration       = configuration,
            debug               = debug,
            flow_endpoint_path  = flow_endpoint_path,
            handler_cls         = handler_cls,
            handler_classes     = handler_classes,
            poll_interval_busy  = poll_interval_busy,
            poll_interval_idle  = poll_interval_idle,
            queue               = queue or AsyncWhatsAppDatabaseQueue(),
        )
        kwargs.setdefault( "debug", debug)
        kwargs.setdefault( "lifespan", self.worker_lifespan)
        FastAPI.__init__( self, **kwargs)
        self.register_worker_routes(
            include_diagnostics = True,
            enable_admin        = enable_admin,
        )
        
        return
    
    def _build_handler_registry(
        self,
        handler_cls     : WhatsAppCaseHandlerClass | None,
        handler_classes : Mapping[ str, WhatsAppCaseHandlerClass] | None,
    ) -> tuple[str, ...] :
        """
        Validate and store handler classes, then return their sorted keys.
        """
        if handler_cls and handler_classes :
            raise ValueError(
                f"In {here()}: Pass handler_cls or handler_classes, not both"
            )
        
        is_shorthand = handler_classes is None
        if handler_classes is not None :
            registry = dict(handler_classes)
            if not registry :
                raise ValueError(f"In {here()}: handler_classes must not be empty")
        else :
            if not handler_cls :
                raise ValueError(
                    f"In {here()}: A case handler class or registry is required"
                )
            handler_key = getattr( handler_cls, "HANDLER_KEY", "default")
            registry    = { handler_key : handler_cls }
        
        for handler_key, Handler in registry.items() :
            try :
                TypeAdapter(NO_WS_str).validate_python(handler_key)
            except ValidationError :
                raise ValueError(
                    f"In {here()}: Invalid handler registry key '{handler_key}'"
                )
            expected_handler_key = getattr(
                Handler,
                "HANDLER_KEY",
                "default" if is_shorthand else None,
            )
            if expected_handler_key != handler_key :
                raise ValueError(
                    f"In {here()}: Handler registry key '{handler_key}' does not "
                    f"match {Handler.__name__}.HANDLER_KEY"
                )
        
        self.handler_classes = registry
        if handler_cls :
            self.queue.fallback_handler_key = getattr(
                handler_cls,
                "HANDLER_KEY",
                "default",
            )
        
        return tuple( sorted(registry) )
    
    def _init_worker(
        self,
        *,
        configuration       : str | None,
        debug               : bool,
        queue               : AsyncWhatsAppDatabaseQueue,
        handler_cls         : WhatsAppCaseHandlerClass | None,
        handler_classes     : Mapping[ str, WhatsAppCaseHandlerClass] | None,
        flow_endpoint_path  : str,
        poll_interval_busy  : float | None,
        poll_interval_idle  : float | None,
    ) -> None :
        """
        Initialize worker state without initializing FastAPI.
        """
        self.debug                = debug
        self.queue                = queue
        self.worker_configuration = configuration
        configured = (
            SyncSupabaseStorage(
                self.queue.storage.database_url
            ).get_api_worker_configuration(configuration)
            if configuration is not None else
            None
        )
        if configured is not None :
            self.queue.max_retries = configured["max_retries"]
        
        configured_busy = (
            None
            if configured is None else
            configured["poll_interval_busy"]
        )
        configured_idle = (
            None
            if configured is None else
            configured["poll_interval_idle"]
        )
        self.poll_interval_busy = float(
            poll_interval_busy
            if ( poll_interval_busy is not None ) else
            configured_busy
            if ( configured_busy    is not None ) else
            self.DEFAULT_POLL_INTERVAL_BUSY
        )
        self.poll_interval_idle = float(
            poll_interval_idle
            if ( poll_interval_idle is not None ) else
            configured_idle
            if ( configured_idle    is not None ) else
            self.DEFAULT_POLL_INTERVAL_IDLE
        )
        self.handler_keys = self._build_handler_registry(
            handler_cls,
            handler_classes,
        )
        self.flow_endpoint_path = flow_endpoint_path
        self.flow_service       = WhatsAppFlowEndpoint(
            self.queue.storage,
            self.handler_classes,
        )
        self.worker_task : asyncio.Task[None] | None = None
        
        self._job_td    = JobTimeDict()
        self._stop_flag = False
        
        self._leases      : dict[ int, UUID | str] = {}
        self._lease_error = False
        
        self.heartbeat_task : asyncio.Task[None] | None = None
        self._heartbeat_at  = time.monotonic()
        
        return
    
    @asynccontextmanager
    async def worker_lifespan( self, _app : FastAPI) -> AsyncIterator[None] :
        """
        Open the database pool and run the queue worker for the app lifetime.
        """
        logging.info(
            "WhatsApp database queue worker lifespan starting, handler keys = %s",
            ", ".join(self.handler_keys),
        )
        
        async with self.queue.connection_pool() :
            
            self._stop_flag  = False
            
            self.worker_task = asyncio.create_task(self.serve_forever())
            self.worker_task.add_done_callback(self._log_worker_task_result)
            
            self._lease_error  = False
            self._heartbeat_at = time.monotonic()
            
            self.heartbeat_task = asyncio.create_task(self._renew_leases())
            self.heartbeat_task.add_done_callback(self._log_worker_task_result)
            
            try :
                yield
            
            finally :
                self.stop()
                try :
                    if self.worker_task :
                        try :
                            await asyncio.wait_for(
                                asyncio.shield(self.worker_task),
                                timeout = self.SHUTDOWN_TIMEOUT_SECONDS,
                            )
                        except ( TimeoutError, asyncio.CancelledError) :
                            self.worker_task.cancel()
                            with suppress(asyncio.CancelledError) :
                                await self.worker_task
                
                finally :
                    
                    if self.heartbeat_task :
                        self.heartbeat_task.cancel()
                        with suppress( asyncio.CancelledError, Exception) :
                            await self.heartbeat_task
                    
                    for contact, owner in list(self._leases.items()) :
                        await self.queue.release_contact_lease( contact, owner)
                    
                    self._leases.clear()
                    self._job_td.clear()
                    self.worker_task    = None
                    self.heartbeat_task = None

        logging.info("WhatsApp database queue worker lifespan stopped")
        
        return
    
    def _log_worker_task_result( self, task : asyncio.Task[None]) -> None :
        """
        Log unexpected background worker termination.
        """
        if task.cancelled() :
            return
        
        exc = task.exception()
        if exc :
            logging.error(
                f"In {here()}: Async queue worker task stopped with an exception",
                exc_info = ( type(exc), exc, exc.__traceback__ ),
            )
        else :
            logging.info("Async queue worker task stopped")
        
        return
    
    def register_worker_routes(
        self,
        *,
        include_diagnostics : bool,
        enable_admin        : bool = False,
    ) -> None :
        """
        Register Flow data, administrative endpoints, and optional standalone diagnostics.
        """
        self.add_api_route(
            path     = self.flow_endpoint_path,
            endpoint = self.flow_endpoint,
            methods  = ["POST"],
        )
        if enable_admin :
            register_key_admin_routes(
                app                 = self,
                database_url        = self.queue.storage.database_url,
                require_admin_token = self.require_admin_token,
                allow_rotation      = False,
            )
            for method, path, endpoint in (
                (
                    "GET", "/admin/health",
                    self.admin_health,
                ),
                (
                    "GET", "/admin/db/health",
                    self.admin_db_health,
                ),
                (
                    "GET", "/admin/flows/preflight",
                    self.admin_flow_preflight,
                ),
                (
                    "GET", "/admin/maintenance/preflight",
                    self.admin_maintenance_preflight,
                ),
                (
                    "POST", "/admin/flows",
                    self.admin_flows,
                ),
                (
                    "POST", "/admin/reset-contact",
                    self.admin_reset_contact,
                ),
                (
                    "POST", "/admin/reset-phone-number",
                    self.admin_reset_phone_number,
                ),
                (
                    "POST", "/admin/close-cases-and-flow-sessions",
                    self.admin_close_cases,
                ),
            ) :
                self.add_api_route(
                    path         = path,
                    endpoint     = endpoint,
                    methods      = [ method ],
                    dependencies = [ Depends(self.require_admin_token) ],
                )
        
        if not include_diagnostics :
            return
        
        self.add_api_route(
            path     = "/",
            endpoint = self.worker_root,
            methods  = ["GET"],
        )
        self.add_api_route(
            path     = "/healthz",
            endpoint = self.worker_healthz,
            methods  = ["GET"],
        )
        self.add_api_route(
            path     = "/debugz",
            endpoint = self.worker_debugz,
            methods  = ["GET"],
        )
        
        return
    
    @staticmethod
    def require_admin_token(
        credentials : HTTPAuthorizationCredentials | None = Depends(
            HTTPBearer( auto_error = False),
        ),
    ) -> None :
        """
        Fail closed when administration is unconfigured or unauthorized.
        """
        
        token = os.environ.get( "ADMIN_TOKEN", "")
        if not token.strip() :
            raise HTTPException(
                status_code = status.HTTP_503_SERVICE_UNAVAILABLE,
                detail      = f"In {here()}: Administration is not configured",
            )
        if (
            ( credentials is None ) or
            ( not compare_digest( credentials.credentials.encode(), token.encode()) )
        ) :
            raise HTTPException(
                status_code = status.HTTP_401_UNAUTHORIZED,
                detail      = f"In {here()}: Invalid admin credentials",
                headers     = { "WWW-Authenticate" : "Bearer" },
            )
        
        return
    
    async def admin_health(self) -> JSONResponse :
        """
        Acknowledge admin authentication and identify the app without external I/O.
        """
        return JSONResponse(
            content = {
                "authenticated"        : True,
                "service"              : self.title,
                "worker_configuration" : self.worker_configuration,
                "handler_keys"         : list(self.handler_keys),
                "flow_endpoint_path"   : self.flow_endpoint_path,
            },
            headers = { "Cache-Control" : "no-store" },
        )
    
    async def admin_db_health(self) -> JSONResponse :
        """
        Verify connectivity using the worker's database credentials.
        """
        return await run_admin_preflight(self.queue.storage.database_url)
    
    async def admin_flow_preflight(
        self,
        operation : FlowAdminOperation,
    ) -> JSONResponse :
        """
        Check SQL-derived grants for one Flow CLI operation without running it.
        """
        return await run_admin_preflight(
            database_url = self.queue.storage.database_url,
            operation    = operation,
            scripts      = FLOW_SCRIPTS[operation],
        )
    
    async def admin_maintenance_preflight(
        self,
        operation : MaintenanceAdminOperation,
    ) -> JSONResponse :
        """
        Check grants for registration locking and every branch of a maintenance script.
        """
        return await run_admin_preflight(
            database_url = self.queue.storage.database_url,
            operation    = operation,
            scripts      = (
                "admin_maintenance_preflight.sql",
                MAINTENANCE_SCRIPTS[operation.replace( "-", "_")],
            ),
        )
    
    async def admin_flows(
        self,
        command : FlowAdminCommand,
    ) -> FlowAdminResult :
        """
        Execute a Flow CLI operation inside the worker service.
        """
        
        try :
            return await run_flow_command( command, self.queue.storage.database_url)
        
        except TimeoutError :
            raise HTTPException(
                status_code = status.HTTP_504_GATEWAY_TIMEOUT,
                detail      = (
                    f"In {here()}: Flow command timed out; changes may have completed. "
                    "Check the Flow state before retrying."
                ),
            ) from None
    
    async def admin_reset_contact(
        self,
        command : ContactMaintenanceRequest,
    ) -> AdminRequestResult :
        """
        Permanently reset matching contacts' conversation state, preserving their routes.
        """
        return await run_admin_request(
            operation    = "reset_contact",
            command      = command,
            database_url = self.queue.storage.database_url,
        )
    
    async def admin_reset_phone_number(
        self,
        command : PhoneResetRequest,
    ) -> AdminRequestResult :
        """
        Permanently reset conversation state on one active phone registration.
        """
        return await run_admin_request(
            operation    = "reset_phone_number",
            command      = command,
            database_url = self.queue.storage.database_url,
        )
    
    async def admin_close_cases(
        self,
        command : CloseCasesRequest,
    ) -> AdminRequestResult :
        """
        Close matching cases and optionally supersede Flow sessions without deleting history.
        """
        return await run_admin_request(
            operation    = "close_cases_and_flow_sessions",
            command      = command,
            database_url = self.queue.storage.database_url,
        )
    
    async def flow_endpoint(
        self,
        waba_id : str,
        request : Request,
    ) -> PlainTextResponse :
        """
        Receive and synchronously process one encrypted Flow request.
        """
        try :
            payload = await request.json()
        
        except Exception :
            return PlainTextResponse(
                "Invalid JSON",
                status_code = status.HTTP_400_BAD_REQUEST,
            )
        
        return await self.flow_service.handle( waba_id, payload)
    
    async def worker_root(self) -> JSONResponse :
        """
        Root diagnostic endpoint.
        """
        return JSONResponse(
            content     = { "root" : "OK" },
            status_code = status.HTTP_200_OK,
        )
    
    async def worker_healthz(self) -> JSONResponse :
        """
        Health endpoint.
        """
        healthy = bool(
            self.worker_task                               and
            ( not self.worker_task.done()                ) and
            self.heartbeat_task                            and
            ( not self.heartbeat_task.done()             ) and
            ( not self._stop_flag                        ) and
            ( not self._lease_error                      ) and
            ( time.monotonic() - self._heartbeat_at < 60 )
        )
        if healthy :
            try :
                await asyncio.wait_for(
                    self.queue._fetch_one( "SELECT 1 AS healthy", {}),
                    timeout = 3,
                )
            except Exception :
                healthy = False
        
        return JSONResponse(
            content     = { "healthy" : healthy },
            status_code = (
                status.HTTP_200_OK
                if healthy else
                status.HTTP_503_SERVICE_UNAVAILABLE
            ),
        )
    
    def _worker_debug_data(self) -> dict[str, Any] :
        """
        Return worker task diagnostics.
        """
        worker_task_exception = None
        if (
            self.worker_task and
            self.worker_task.done() and
            not self.worker_task.cancelled()
        ) :
            exc = self.worker_task.exception()
            worker_task_exception = str(exc) if exc else None
        
        return {
            "worker_handler_keys"   : self.handler_keys,
            "worker_task_created"   : bool(self.worker_task),
            "worker_task_done"      : (
                self.worker_task.done() if self.worker_task else None
            ),
            "worker_task_cancelled" : (
                self.worker_task.cancelled() if self.worker_task else None
            ),
            "worker_task_exception" : worker_task_exception,
            "worker_stop_flag"      : self._stop_flag,
        }
    
    async def worker_debugz(self) -> JSONResponse :
        """
        Return worker diagnostics.
        """
        return JSONResponse(
            content     = self._worker_debug_data(),
            status_code = status.HTTP_200_OK,
        )
    
    def _handler( self, job : HandlerJob) -> WhatsAppCaseHandlerObject :
        
        Handler = self.handler_classes[job.handler_key]
        
        return Handler(
            job.operator,
            job.user,
            api_inbound_msg_id    = job.api_inbound_msg_id,
            case_stale_hours      = job.case_stale_hours,
            database_url          = self.queue.storage.database_url,
            debug                 = self.debug,
            owner_token           = job.owner_token,
            route_by_phone_number = job.route_by_phone_number,
            route_by_contact      = job.route_by_contact,
            silence_timeout       = job.silence_timeout,
        )
    
    def stop( self, *_ : object) -> None :
        
        self._stop_flag = True
        
        return
    
    async def serve_forever(self) -> None :
        
        logging.info(
            "Async queue worker started, poll interval = %ss",
            self.poll_interval_idle,
        )
        
        while not self._stop_flag :
            try :
                active = await self.tick()
            except asyncio.CancelledError :
                raise
            except Exception :
                logging.error(
                    f"In {here()}: Async queue worker tick failed\n"
                    f"Exception trace: {format_exc()}"
                )
                active = False
            
            await asyncio.sleep(
                self.poll_interval_busy if active else self.poll_interval_idle
            )
        
        logging.info("Async queue worker stopped")
        
        return
    
    async def tick(self) -> bool :
        
        refreshed_contacts = await self._process_pending_job_messages()
        received_message   = await self._process_message()
        processed_jobs     = await self._process_jobs(
            self._job_td.get_due_now(),
            refreshed_contacts,
        )
        
        return (
            bool(refreshed_contacts) or
            received_message         or
            processed_jobs           or
            bool(self._job_td)
        )
    
    async def _renew_leases(self) -> None :
        """
        Keep every owned contact alive independently of slow handler calls.
        """
        try :
            while True :
                for contact, owner in list(self._leases.items()) :
                    renewed = await self.queue.storage.renew_contact_lease(
                        contact     = contact,
                        owner_token = owner,
                    )
                    if (
                        ( not renewed                        ) and
                        ( self._leases.get(contact) == owner )
                    ) :
                        raise RuntimeError(f"Contact lease lost for contact {contact}")
                
                self._heartbeat_at = time.monotonic()
                await asyncio.sleep(self.LEASE_HEARTBEAT_SECONDS)
        
        except asyncio.CancelledError :
            raise
        
        except Exception :
            self._lease_error = True
            if self.worker_task :
                self.worker_task.cancel()
            raise
    
    async def _call_handler_method(
        self,
        method : Callable[..., Any],
        *args  : object,
    ) -> object :
        
        if iscoroutinefunction(method) :
            async with asyncio.timeout(self.HANDLER_TIMEOUT_SECONDS) :
                return await method(*args)
        
        task = asyncio.create_task(asyncio.to_thread( method, *args))
        try :
            return await asyncio.wait_for(
                asyncio.shield(task), timeout = self.HANDLER_TIMEOUT_SECONDS,
            )
        except TimeoutError :
            self._lease_error = True
            self.stop()
            # Keep ownership until completion; health checks request replacement.
            try :
                return await asyncio.shield(task)
            except asyncio.CancelledError :
                with suppress(Exception) :
                    await task
                raise
        except asyncio.CancelledError :
            # Python cannot cancel a running thread. Do not release its lease or
            # close its pool while it can still perform external side effects.
            with suppress(Exception) :
                await task
            raise

    async def _ingest_message(
        self,
        handler : WhatsAppCaseHandlerObject,
        job     : HandlerJob,
        message : WhatsApp_IB_Message,
        media   : bytes | None,
        delay   : float,
    ) -> datetime | None :
        """
        Persist handler database changes and the reply deadline in one transaction.
        """
        database_url = self.queue.storage.database_url
        if iscoroutinefunction(handler.process_message) :
            async with async_pooled_connection(database_url) :
                respond = await self._call_handler_method(
                    handler.process_message, message, media,
                )
                due = datetime.fromtimestamp( time.time() + delay, UTC) if respond else None
                await self.queue.mark_done(
                    job.queue_row_id,
                    owner_token = job.owner_token,
                    ingested = True,
                    response_due_at = due,
                )
                return due

        def ingest_sync() -> datetime | None :
            with sync_pooled_conection(database_url) :
                respond = handler.process_message( message, media)
                due = datetime.fromtimestamp( time.time() + delay, UTC) if respond else None
                WhatsAppDatabaseQueue(database_url).mark_done(
                    job.queue_row_id,
                    owner_token = job.owner_token,
                    ingested = True,
                    response_due_at = due,
                )
                return due

        return await self._call_handler_method(ingest_sync)

    async def _process_claimed_message(
        self,
        item         : dict[str, Any],
        previous_job : HandlerJob | None = None,
    ) -> None :
        """
        Ingest one claimed message and update its contact's delayed response.
        """
        row_id     = item["row_id"]
        keep_lease = previous_job is not None
        job        = None
        
        try :
            job, message                  = _job_and_message(item)
            self._leases[job.user.row_id] = job.owner_token
            
            if item.get("ingested_at") is not None :
                due = item["response_due_at"]
                if due is None :
                    raise RuntimeError("Recovered response has no deadline")
                self._job_td.schedule( job, due.timestamp())
                keep_lease = True
                return
            
            handler = await self._call_handler_method( self._handler, job)
            
            burst = await self.queue.storage.update_contact_burst_score(
                queue_row_id       = row_id,
                owner_token        = job.owner_token,
                response_delay     = job.response_delay,
                max_response_delay = job.max_response_delay,
                burst_decay_period = job.burst_decay_period,
            )
            
            media_content = (
                await async_fetch_media(
                    message.media_data,
                    operator_id  = job.operator.api_id,
                    database_url = self.queue.storage.database_url,
                )
                if message.media_data else None
            )
            
            due = await self._ingest_message(
                handler, job, message, media_content,
                burst["response_delay"] if burst else job.response_delay,
            )
            
            if previous_job :
                self._job_td.mark_as_done(previous_job)
            
            keep_lease = due is not None
            
            if due is not None :
                self._job_td.schedule( job, due.timestamp())
        
        except Exception as ex :
            logging.error(
                f"In {here()}: Worker failed for queue row {row_id}: {str(ex)}\n"
                f"Exception trace: {format_exc()}"
            )
            await self.queue.mark_error(
                row_id,
                owner_token = job.owner_token if job else item["owner_token"],
            )
        finally :
            if not keep_lease :
                contact = job.user.row_id if job else item["contact"]
                owner   = job.owner_token if job else item["owner_token"]
                self._leases.pop( contact, None)
                await self.queue.release_contact_lease( contact, owner)
        
        return

    async def _process_message(self) -> bool :
        """
        Claim and ingest one message for a contact without an active job.
        """
        if self._stop_flag :
            return False

        item = await self.queue.claim_next(self.handler_keys)
        if not item :
            return False

        await self._process_claimed_message(item)

        return True

    async def _process_next_message_for_job( self, job : HandlerJob) -> bool :
        """
        Claim and ingest one newer message using a delayed job's contact lease.
        """
        if self._stop_flag :
            return False

        item = await self.queue.claim_next_for_contact(
            job.user.row_id,
            job.owner_token,
            job.queue_row_id,
            self.handler_keys,
        )
        if not item :
            return False

        await self._process_claimed_message( item, previous_job = job)
        return True

    async def _process_pending_job_messages(self) -> set[int] :
        """
        Advance each active contact burst by at most one queued message.
        """
        refreshed_contacts = set()

        for job in self._job_td.get_all() :
            if await self._process_next_message_for_job(job) :
                refreshed_contacts.add(job.user.row_id)

        return refreshed_contacts
    
    async def _process_jobs(
        self,
        jobs_to_process    : list[HandlerJob],
        refreshed_contacts : set[int] | None = None,
    ) -> bool :
        
        processed_jobs = False
        refreshed_contacts = refreshed_contacts or set()
        
        for job in jobs_to_process :

            if self._stop_flag :
                break

            if job.user.row_id in refreshed_contacts :
                continue

            if await self._process_next_message_for_job(job) :
                processed_jobs = True
                continue
            
            try :
                handler = await self._call_handler_method( self._handler, job)
                renewed = await self._call_handler_method(
                    handler.renew_contact_lease
                )
                if not renewed :
                    logging.warning(
                        "Contact lease expired before response for contact %s",
                        job.user.row_id,
                    )
                    continue
                
                run_again = True
                while run_again :
                    run_again = bool(
                        await self._call_handler_method(handler.run_while_in_action)
                    )
                    if run_again :
                        renewed = await self._call_handler_method(
                            handler.renew_contact_lease
                        )
                        if not renewed :
                            raise RuntimeError(
                                f"In {here()}: Contact lease expired during response"
                            )
                
                await self.queue.mark_done(
                    job.queue_row_id,
                    owner_token = job.owner_token,
                )
                processed_jobs = True
            
            except Exception as ex :
                logging.error(
                    f"In {here()}: Response failed for contact "
                    f"{job.user.row_id}: {str(ex)}\n"
                    f"Exception trace: {format_exc()}"
                )
            
                await self.queue.mark_error(
                    job.queue_row_id,
                    owner_token = job.owner_token,
                )
            finally :
                self._leases.pop( job.user.row_id, None)
                await self.queue.release_contact_lease(
                    contact     = job.user.row_id,
                    owner_token = job.owner_token,
                )
                self._job_td.mark_as_done(job)
        
        return processed_jobs


def create_key_maintenance_app() -> FastAPI :
    """
    Serve only health checks and key maintenance using the worker image.
    This entrypoint never starts a queue, listener, Flow endpoint or provisioning CLI.
    """
    database_url = get_database_url()
    admin_deps   = [ Depends(WhatsAppAPIWorker.require_admin_token) ]
    
    app = FastAPI(
        title       = "wa-agents key maintenance",
        docs_url    = None,
        redoc_url   = None,
        openapi_url = None,
    )
    register_key_admin_routes(
        app                 = app,
        database_url        = database_url,
        require_admin_token = WhatsAppAPIWorker.require_admin_token,
        allow_rotation      = True,
    )
    
    @app.get("/healthz")
    async def healthz() -> JSONResponse :
        try :
            await asyncio.wait_for(
                run_admin_preflight(database_url),
                timeout = 3,
            )
        except ( HTTPException, TimeoutError ) :
            return JSONResponse(
                content     = { "healthy" : False },
                status_code = status.HTTP_503_SERVICE_UNAVAILABLE,
            )
        
        return JSONResponse({ "healthy" : True })
    
    @app.get( "/admin/health", dependencies = admin_deps)
    async def admin_health() -> JSONResponse :
        
        return JSONResponse(
            content = {
                "authenticated" : True,
                "service"       : app.title,
            },
            headers = { "Cache-Control" : "no-store" },
        )
    
    @app.get( "/admin/db/health", dependencies = admin_deps)
    async def admin_db_health() -> JSONResponse :
        
        return await run_admin_preflight(database_url)
    
    return app
