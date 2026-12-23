-- PARAMS:
  -- requirements : JSONB array derived from the packaged SQL ASTs
-- Check each privilege separately: has_table_privilege with a comma-separated
-- privilege list means ANY, not ALL. Catalog joins also report missing objects
-- without requiring USAGE on their schema to resolve a regclass name.

WITH CTE_requirements AS (

  SELECT
    *
  FROM
    jsonb_to_recordset(@requirements::JSONB) AS required (
      object_type    TEXT,
      schema_name    TEXT,
      object_name    TEXT,
      privilege      TEXT,
      argument_count INTEGER
    )
), CTE_checks AS (
  SELECT
    req.object_type                                                 AS object_type,
    req.schema_name                                                 AS object,
    req.privilege                                                   AS privilege,
    ( nsp.oid IS NOT NULL )                                         AS object_exists,
    COALESCE( has_schema_privilege( nsp.oid, req.privilege), FALSE) AS granted,
    FALSE                                                           AS row_security_active
  FROM
    CTE_requirements        AS req
  LEFT JOIN
    pg_catalog.pg_namespace AS nsp ON nsp.nspname = req.schema_name
  WHERE
    ( req.object_type = 'schema' )

  UNION ALL

  SELECT
    req.object_type                                                AS object_type,
    (
      quote_ident(req.schema_name) || '.' || quote_ident(req.object_name)
    )                                                              AS object,
    req.privilege                                                  AS privilege,
    ( cls.oid IS NOT NULL )                                        AS object_exists,
    COALESCE( has_table_privilege( cls.oid, req.privilege), FALSE) AS granted,
    CASE
      WHEN cls.oid IS NOT NULL THEN row_security_active(cls.oid)
      ELSE FALSE
    END                                                            AS row_security_active
  FROM
    CTE_requirements        AS req
  LEFT JOIN
    pg_catalog.pg_namespace AS nsp ON nsp.nspname = req.schema_name
  LEFT JOIN
    pg_catalog.pg_class     AS cls ON
      ( cls.relnamespace = nsp.oid                     ) AND
      ( cls.relname      = req.object_name             ) AND
      ( cls.relkind     IN ( 'r', 'p', 'v', 'm', 'f' ) )
  WHERE
    ( req.object_type = 'table' )

  UNION ALL

  SELECT
    req.object_type          AS object_type,
    (
      quote_ident(req.schema_name) || '.' || quote_ident(req.object_name) || '(' ||
      COALESCE( pg_get_function_identity_arguments(proc.oid), '?') || ')'
    )                        AS object,
    req.privilege            AS privilege,
    ( proc.oid IS NOT NULL ) AS object_exists,
    COALESCE(
      has_function_privilege( proc.oid, req.privilege),
      FALSE
    )                        AS granted,
    FALSE                    AS row_security_active
  FROM
    CTE_requirements        AS req
  LEFT JOIN
    pg_catalog.pg_namespace AS nsp  ON nsp.nspname = req.schema_name
  LEFT JOIN
    pg_catalog.pg_proc      AS proc ON
      ( proc.pronamespace = nsp.oid            ) AND
      ( proc.proname      = req.object_name    ) AND
      ( proc.pronargs     = req.argument_count )
  WHERE
    ( req.object_type = 'function' )

)

SELECT
  *
FROM
  CTE_checks
ORDER BY
  object_type,
  object,
  privilege;
