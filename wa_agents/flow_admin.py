"""
Validated API inputs and isolated execution of the Flow administration CLI.
"""

import asyncio
import json
import os
import sys

from pathlib import Path
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)
from tempfile import TemporaryDirectory
from typing import (
    Literal,
    Self,
)

from sofia_utils.printing import get_qualname as here


FlowAdminOperation = Literal[
    "create-draft",
    "reprovision-keys",
    "publish",
    "update",
    "health-check",
    "download",
    "compare",
]


class FlowAdminCommand (BaseModel) :
    """
    A CLI operation with UTF-8 JSON content instead of server-side file paths.
    """
    
    model_config = ConfigDict( extra = "forbid")
    
    operation : FlowAdminOperation
    display_phone_number : str = Field(min_length = 1)
    handler_key : str | None = Field(
        default = None,
        pattern = r"^[A-Za-z0-9][A-Za-z0-9_.-]*$",
    )
    flow_name         : str | None = Field( default = None, min_length = 1)
    flow_json         : str | None = None
    flow_category     : list[str] | None = None
    endpoint_base_uri : str | None = None
    
    @model_validator(mode = "after")
    def validate_operation(self) -> Self :
        """
        Reject missing inputs and options that do not apply to this operation.
        """
        
        if self.operation == "create-draft" :
            if not self.handler_key :
                raise ValueError(
                    f"In {here()}: create-draft requires handler_key"
                )
            if self.flow_name is not None :
                raise ValueError(
                    f"In {here()}: create-draft uses handler_key as flow_name"
                )
        
        else :
            if not self.flow_name :
                raise ValueError(
                    f"In {here()}: {self.operation} requires flow_name"
                )
            if any(
                value is not None
                for value in (
                    self.handler_key,
                    self.flow_category,
                    self.endpoint_base_uri,
                )
            ) :
                raise ValueError(
                    f"In {here()}: This operation reuses registered metadata"
                )
        
        if self.operation in { "create-draft", "update", "compare" } :
            
            if self.flow_json is None :
                raise ValueError(
                    f"In {here()}: {self.operation} requires flow_json"
                )
            
            try :
                definition = json.loads(self.flow_json)
                self.flow_json.encode("utf-8")
            
            except ValueError as ex :
                raise ValueError(
                    f"In {here()}: flow_json must be valid UTF-8 JSON"
                ) from ex
            
            if not isinstance( definition, dict) :
                raise ValueError(
                    f"In {here()}: flow_json must contain an object"
                )
        
        elif self.flow_json is not None :
            raise ValueError(
                f"In {here()}: {self.operation} does not accept flow_json"
            )
        
        return self


class FlowAdminResult (BaseModel) :
    """
    CLI exit status and captured output; nonzero statuses retain their CLI meaning.
    """
    
    exit_code : int
    stdout    : str
    stderr    : str


async def run_flow_command(
    command      : FlowAdminCommand,
    database_url : str,
) -> FlowAdminResult :
    """
    Run the existing CLI with service credentials, without loading dotenv files.
    Requests cannot select an executable, arbitrary arguments, or filesystem paths.
    """

    environment = os.environ.copy()
    environment["SUPABASE_DB_CONNECTION_URL_IPv4"] = database_url
    environment.pop( "ADMIN_TOKEN",        None)
    environment.pop( "NEW_ENCRYPTION_KEY", None)

    # Calling main directly skips the CLI's dotenv discovery. A subprocess isolates
    # argparse, SystemExit, and stdout/stderr from concurrent worker requests.
    script = (
        "import sys\n"
        "from wa_agents.flows import main\n"
        "try:\n"
        "    main()\n"
        "except (RuntimeError, ValueError) as exc:\n"
        "    sys.exit(str(exc))\n"
        "except Exception as exc:\n"
        "    sys.exit(f'In wa_agents.flow_admin: Flow command failed "
        "({type(exc).__name__})')\n"
    )
    arguments = [
        sys.executable, "-c", script,
        f"--{command.operation}",
        f"--display-phone-number={command.display_phone_number}",
    ]
    
    for option in ( "handler_key", "flow_name", "endpoint_base_uri" ) :
        value = getattr( command, option)
        if value is not None :
            arguments.append(f"--{option.replace('_', '-')}={value}")
    
    for category in command.flow_category or [] :
        arguments.append(f"--flow-category={category}")

    with TemporaryDirectory( prefix = "wa-flow-admin-") as directory :
        if command.flow_json is not None :
            filename = (
                f"{command.handler_key}.json"
                if command.operation == "create-draft" else
                "flow.json"
            )
            ( Path(directory) / filename ).write_bytes(
                data = command.flow_json.encode("utf-8")
            )
            
            if command.operation != "create-draft" :
                arguments.append(f"--flow-json={filename}")

        process = await asyncio.create_subprocess_exec(
            *(arguments),
            cwd    = directory,
            env    = environment,
            stdout = asyncio.subprocess.PIPE,
            stderr = asyncio.subprocess.PIPE,
        )
        try :
            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout = 300,
            )
        finally :
            if process.returncode is None :
                process.kill()
                await process.communicate()
    
    return FlowAdminResult(
        exit_code = process.returncode,
        stdout    = stdout.decode("utf-8"),
        stderr    = stderr.decode("utf-8"),
    )
