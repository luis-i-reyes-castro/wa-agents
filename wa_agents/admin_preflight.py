"""
Read-only database connectivity and SQL-derived admin privilege checks.
"""

import sqlglot

from fastapi import (
    HTTPException,
    status,
)
from fastapi.responses import JSONResponse
from pathlib import Path
from pglast import (
    Error as PostgreSQLParseError,
    parse_plpgsql,
)
from psycopg import (
    AsyncConnection,
    Error as PsycopgError,
)
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import (
    BaseModel,
    ConfigDict,
)
from sqlglot import exp
from typing import (
    Any,
    Literal,
)

from sofia_utils.printing import get_qualname as here
from sofia_utils.psycopg import load_sql_script

from .admin_requests import MAINTENANCE_SCRIPTS


MaintenanceAdminOperation = Literal[
    "reset-contact",
    "reset-phone-number",
    "close-cases-and-flow-sessions",
]

SQL_DIRECTORY = Path(__file__).parent / "sql"

# Files executed by the CLI, including conditional paths and EXPLAIN preflights.
# Privileges are derived from these files, not declared in this mapping.
FLOW_SCRIPTS = {
    "create-draft"     : (
        "get_wa_operator_by_display.sql",
        "get_active_flow.sql",
        "upsert_flow_waba.sql",
        "upsert_flow.sql",
    ),
    "reprovision-keys" : (
        "get_wa_operator_by_display.sql",
        "get_active_flows_by_name.sql",
        "upsert_flow_waba.sql",
    ),
    "publish"          : (
        "get_wa_operator_by_display.sql",
        "get_active_flows_by_name.sql",
        "upsert_flow.sql",
    ),
    "update"           : (
        "get_wa_operator_by_display.sql",
        "get_active_flows_by_name.sql",
        "upsert_flow.sql",
    ),
    "health-check"     : (
        "get_wa_operator_by_display.sql",
        "get_active_flows_by_name.sql",
        "get_latest_flow_endpoint_availability.sql",
    ),
    "download"         : (
        "get_wa_operator_by_display.sql",
        "get_active_flows_by_name.sql",
    ),
    "compare"          : (
        "get_wa_operator_by_display.sql",
        "get_active_flows_by_name.sql",
    ),
}


class SQLPrivilege (BaseModel) :
    """
    One database privilege requirement, immutable so duplicates collapse in a set.
    """
    
    model_config = ConfigDict(frozen = True)
    
    object_type    : Literal[ "schema", "table", "function"]
    schema_name    : str
    object_name    : str = ""
    privilege      : str
    argument_count : int = 0


def plpgsql_queries( node : Any) -> list[str] :
    """
    Extract static SQL and expressions from PostgreSQL's PL/pgSQL parse tree.
    Unsupported procedural statements fail closed, including dynamic EXECUTE.
    """
    
    queries = []
    
    if isinstance( node, list) :
        for child in node :
            queries.extend(plpgsql_queries(child))
    elif isinstance( node, dict) :
        for key, value in node.items() :
            if (
                ( key.startswith("PLpgSQL_stmt_") ) and
                ( key not in {
                    "PLpgSQL_stmt_block",
                    "PLpgSQL_stmt_execsql",
                    "PLpgSQL_stmt_getdiag",
                    "PLpgSQL_stmt_if",
                    "PLpgSQL_stmt_perform",
                    "PLpgSQL_stmt_raise",
                    "PLpgSQL_stmt_return",
                } )
            ) :
                raise ValueError(f"In {here()}: Unsupported procedural statement: {key}")
            
            if key == "PLpgSQL_expr" :
                mode = value["parseMode"]
                if mode not in { 0, 2 } :
                    raise ValueError(f"In {here()}: Unsupported PL/pgSQL expression mode")
                queries.append(
                    value["query"] if mode == 0 else "SELECT " + value["query"],
                )
            else :
                queries.extend(plpgsql_queries(value))
    
    return queries


def sql_privileges( script : str) -> set[SQLPrivilege] :
    """
    Derive schema, table and schema-qualified function grants for packaged static SQL.
    Require table-level SELECT on referenced relations, including DML targets.
    Analyze every branch; do not accept arbitrary client SQL or execute these statements.
    """
    
    tokens = sqlglot.tokenize( script, read = "postgres")
    if (
        ( tokens                        ) and
        ( tokens[0].text.upper() == "DO" )
    ) :
        if len(tokens) != 3 :
            raise ValueError(f"In {here()}: Expected one standalone DO block")
        queries = plpgsql_queries(parse_plpgsql(script))
    else :
        queries = [ script ]
    
    requirements : set[SQLPrivilege] = set()
    
    for query in queries :
        for tree in sqlglot.parse( query, read = "postgres") :
            if not isinstance( tree, ( exp.Select, exp.Insert, exp.Update, exp.Delete )) :
                raise ValueError(f"In {here()}: Unsupported SQL statement")
            if tree.find( exp.Command, exp.Into, exp.Merge, exp.Create, exp.Drop) :
                raise ValueError(f"In {here()}: Unsupported SQL inside statement")
            
            ctes   = { cte.alias.lower() for cte in tree.find_all(exp.CTE) }
            tables = {}
            
            for table in tree.find_all(exp.Table) :
                if (
                    ( not table.db              ) and
                    ( table.name.lower() in ctes )
                ) :
                    continue
                if (
                    ( table.db != "wa_agents"                     ) or
                    ( not isinstance( table.this, exp.Identifier) ) or
                    ( table.catalog                              )
                ) :
                    raise ValueError(f"In {here()}: Expected a wa_agents table")
                
                tables[id(table)] = table.name
                requirements.add(SQLPrivilege(
                    object_type    = "table",
                    schema_name    = table.db,
                    object_name    = table.name,
                    privilege      = "SELECT",
                ))
                requirements.add(SQLPrivilege(
                    object_type    = "schema",
                    schema_name    = table.db,
                    privilege      = "USAGE",
                ))
            
            for statement in tree.find_all( exp.Insert, exp.Update, exp.Delete) :
                target = statement.this
                if isinstance( target, exp.Schema) :
                    target = target.this
                table_name = tables[id(target)]
                requirements.add(SQLPrivilege(
                    object_type    = "table",
                    schema_name    = "wa_agents",
                    object_name    = table_name,
                    privilege      = statement.key.upper(),
                ))
                if (
                    ( isinstance( statement, exp.Insert)                 ) and
                    ( statement.args.get("conflict")                     ) and
                    ( statement.args["conflict"].args.get("expressions") )
                ) :
                    requirements.add(SQLPrivilege(
                        object_type    = "table",
                        schema_name    = "wa_agents",
                        object_name    = table_name,
                        privilege      = "UPDATE",
                    ))
            
            for select in tree.find_all(exp.Select) :
                if select.args.get("locks") :
                    for table in select.find_all(exp.Table) :
                        if id(table) in tables :
                            requirements.add(SQLPrivilege(
                                object_type    = "table",
                                schema_name    = "wa_agents",
                                object_name    = tables[id(table)],
                                privilege      = "UPDATE",
                            ))
            
            for call in tree.find_all(exp.Dot) :
                if isinstance( call.expression, exp.Anonymous) :
                    schema   = call.this.name
                    function = call.expression
                    
                    if schema != "wa_agents" :
                        raise ValueError(f"In {here()}: Unsupported function schema")
                    
                    requirements.add(SQLPrivilege(
                        object_type    = "schema",
                        schema_name    = schema,
                        privilege      = "USAGE",
                    ))
                    requirements.add(SQLPrivilege(
                        object_type    = "function",
                        schema_name    = schema,
                        object_name    = function.name,
                        privilege      = "EXECUTE",
                        argument_count = len(function.expressions),
                    ))
    
    return requirements


async def run_admin_preflight(
    database_url : str,
    *,
    operation    : str | None       = None,
    scripts      : tuple[ str, ...] = (),
) -> JSONResponse :
    """
    Check connectivity and current-role grants without executing the admin scripts.
    A dedicated read-only connection bounds connection and statement wait times.
    """
    
    requirements : set[SQLPrivilege] = set()
    
    try :
        for filename in scripts :
            requirements.update(sql_privileges(
                ( SQL_DIRECTORY / filename ).read_text(encoding = "utf-8"),
            ))
    except (
        OSError,
        ValueError,
        KeyError,
        PostgreSQLParseError,
        sqlglot.errors.SqlglotError,
    ) :
        raise HTTPException(
            status_code = status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail      = (
                f"In {here()}: Packaged SQL analysis failed; preflight did not pass"
            ),
        ) from None
    
    checks = []
    
    try :
        async with await AsyncConnection.connect(
            conninfo        = database_url,
            connect_timeout = 10,
            row_factory     = dict_row,
        ) as connection :
            await connection.execute("SET TRANSACTION READ ONLY")
            await connection.execute("SET LOCAL statement_timeout = '10s'")
            
            cursor = await connection.execute(
                "SELECT 1 AS connected, current_database() AS database, "
                "current_user AS role",
            )
            identity = await cursor.fetchone()
            
            if scripts :
                cursor = await connection.execute(
                    load_sql_script(SQL_DIRECTORY / "admin_check_privileges.sql"),
                    {
                        "requirements" : Jsonb([
                            requirement.model_dump() for requirement in requirements
                        ]),
                    },
                )
                checks = await cursor.fetchall()
    except PsycopgError as ex :
        raise HTTPException(
            status_code = status.HTTP_503_SERVICE_UNAVAILABLE,
            detail      = f"In {here()}: Database preflight failed ({type(ex).__name__})",
        ) from None
    
    result  = { **(identity), "connected" : True }
    missing = [ check for check in checks if not check["granted"] ]
    
    if scripts :
        result.update(
            operation     = operation,
            scripts       = scripts,
            privileges_ok = not missing,
            checks        = checks,
            missing       = missing,
        )
    if missing :
        result["detail"] = f"In {here()}: Missing required database privileges or objects"
    
    return JSONResponse(
        content     = result,
        status_code = status.HTTP_403_FORBIDDEN if missing else status.HTTP_200_OK,
        headers     = { "Cache-Control" : "no-store" },
    )
