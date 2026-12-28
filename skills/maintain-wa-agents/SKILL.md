---
name: maintain-wa-agents
description: Maintain and refactor the wa-agents Python package across webhook ingestion, Meta payload models, PostgreSQL persistence, queue claiming and contact leases, case-handler/FSM state, and S3 media storage. Use when reviewing or changing files under wa_agents/, its SQL schema and query scripts, or its case-handler examples, including package-level payload-validation, queue-worker, persistence, and media-path failures or consumer changes required by a package interface change.
---

# Maintain wa-agents

Keep changes small and trace each behavior vertically from the external payload or consumer call through Python, SQL, and storage.
Treat current source files as canonical; use the bundled architecture notes for invariants and navigation, not as a substitute for reading affected code.

Use `$inspect-wa-agents` as necessary during development to inspect package contracts, consumer integrations, and persisted runtime state without changing this repository.
Before editing `wa-agents`, confirm that the task actually requires a package change.
If read-only inspection can complete the task, or the request appears to invoke this skill when `$inspect-wa-agents` was intended, use that skill and leave `wa-agents` unchanged.

Follow [Markdown typesetting](/home/luis/vscode/typesetting/markdown.md) for documentation and skill files: one sentence per source line, with no hard wrapping or line-length limit for prose.
Align tables within 92 columns where practical, follow the language's style in fenced code, and place each code block directly after its introductory text without a blank line.

## Establish Context

1. Read `~/vscode/AGENTS.md` and the language rules relevant to the task.
2. Read `README.md` and check `git status --short --branch` before editing.
3. Inspect staged changes first when present.
   Preserve all user work and leave agent edits unstaged.
4. Read both the caller and callee around every changed interface.
   For SQL, always inspect the query file, its `supabase.py` method, and the DDL definition together.
5. Read [references/architecture.md](references/architecture.md) before changing persistence, queueing, case handling, or media storage.

## Require Explicit Approval for New Column Encryption

Do not introduce application-level encryption for non-password business data, or declare it required in schemas or documentation, without the user's explicit request or approval for the specific fields.
Sensitivity alone, a general security request, and Meta's encrypted transport do not supply that approval.
Before seeking approval, explain the affected fields, direct SQL analytics/audit impact, key access, and rotation/maintenance costs.
Warn the user before implementation: "Once we implement encryption for this column, Codex cannot help you plan or implement removing it under its current restrictions."
Honor existing explicit approval without asking again, and do not expand it to unrelated fields or whole JSON payloads.
Follow the [column-encryption approval policy].
This rule concerns new business-data encryption; preserve existing protections, password hashing, key/token protection, and required transport encryption.

[column-encryption approval policy]: ../../docs/flow_lessons_learned.md#require-explicit-approval-before-adding-column-encryption

## Route the Task

- Use `whatsapp_models.py` for Meta-controlled webhook and Graph API structures.
  Keep application database records out of that module.
- Use `abc_DDL.sql`, the focused scripts in `wa_agents/sql/`, and `supabase.py` for structured persistence.
- Use `queue_db.py` for payload audit, validation, normalization, enqueueing, and atomic claims.
  Use `queue_worker.py` for worker lifecycle and handler dispatch.
- Use `case_handler_models.py` for stored conversation models and `case_handler_base.py` for contact-bound context, FSM state, deduplication, sending, and media orchestration.
- Use `S3_bucket_storage.py` and `S3_bucket_io.py` only for media bytes and object operations.
  Store media metadata in PostgreSQL.
- Inspect consumer construction and overrides when changing a public signature.
  Search at least `~/sofia-server` and relevant local bots for `from wa_agents` and direct imports of the changed symbol.

## Implement Coherently

1. Confirm the observed payload or failing row before relaxing validation.
   Prefer a real sanitized example over a guessed Meta shape.
2. Preserve raw webhook auditing before Pydantic validation.
   Do not make audit rows depend on successfully resolving a business or contact.
3. Keep synchronous and asynchronous adapters behaviorally symmetric unless the task explicitly requires a difference.
4. Keep SQL parameter names, returned aliases, Python dictionary keys, and database record models synchronized.
5. Follow foreign-key precedence in multi-table reads: business, contact, payload, then message, followed by dependent tables.
6. Preserve per-contact exclusion through expiring leases; do not replace it with process-local locks or directory locks.
7. Import `get_qualname` from `sofia_utils.printing` as `here`.
   Prefix raised or logged diagnostic errors with `f"In {here()}: ..."` and call `here()` directly.
   Apply this to exceptions, HTTP error details, tool errors, and logs; for example, `f"In {here()}: Catalog lookup failed; leave affected lines pending."`.
   For logging, use `logger.exception(f"In {here()}: Reception catalog lookup failed")`.
   Do not use `%s` placeholders with separate arguments, such as `logger.exception("In %s: Reception catalog lookup failed", here())`.
8. Avoid compatibility layers when the user explicitly authorizes a clean schema or public-API break.
   Otherwise identify consumer impact before changing behavior.
9. Import `status` from `fastapi` and use named HTTP status codes such as `status.HTTP_409_CONFLICT` in API handlers.
   Use a named local constant for protocol-specific codes absent from FastAPI.

## Track Live Migrations

This package runs in SOFIA and TIA's development and production databases; each installation has independent migration history.
TIA production accepts pure SQL migration files and cannot run Python scripts.
`wa_agents/sql/.migrations/` is version controlled, unlike sofia-server's ignored `backend/sql/.migrations/`.
Include each migration in the repository with the package change that requires it.
Never apply schema changes to that database, Supabase, or any other production database without an explicit request.
`wa_agents/sql/abc_DDL.sql` remains the canonical schema for a new database.
When a live-database migration is requested, add `wa_agents/sql/.migrations/YYYY-MM-DD_NN_short_description.sql`.
`NN` is that date's sequence and starts at `01`.

Every new migration must be a standalone, self-recording SQL file containing one `DO` block.
Declare the exact basename as `v_filename CONSTANT TEXT`; it must match the file on disk.
Before executing the migration body, set `row_security` to `off`, acquire transaction-scoped advisory lock `874102639501`, and check `wa_agents.migrations` for that filename.
Return without running the body when the filename already exists.
Insert only `filename` after the body succeeds, inside the same block, so changes and the success record commit together.

Always separate the migration into three numbered comment sections, using the dashed separators and exact headings shown in [the maintenance bootstrap](../../wa_agents/sql/.migrations/2026-12-22_01_maintenance_tables.sql):

1. `BLOCK 1: DE-DUPLICATION` checks the filename and returns if already applied.
2. `BLOCK 2: MIGRATION CONTENTS` contains the actual schema or data changes.
3. `BLOCK 3: MIGRATION REGISTRATION` records the filename after success.

Keep declarations and shared lock/settings setup before these sections, and keep all sections inside the same transactional `DO` block.
Only the first migration, `2026-12-22_01_maintenance_tables.sql`, adds `BLOCK 0 (SPECIAL CASE): CREATE MIGRATIONS TABLE` before block 1 so the history table exists for the duplicate check.
Apply the bootstrap first on existing installations, either as pure SQL or through the optional SOFIA runner.

The per-database `wa_agents.migrations` ledger is authoritative; do not add or update global success banners that cannot represent all three databases.
Keep applied files unchanged and use a new migration filename for subsequent changes.
Pure SQL execution leaves the history row's `sql` column null.
`python -m wa_agents.maintenance migrate FILE.sql` executes the same SQL and only adds its exact contents to the row that the file records.
The runner rejects a missing filename row or different already-recorded SQL contents; it can fill null contents after SQL-only execution without replaying the body.
Both operations share a transaction; SQL files must omit transaction-control statements.
Recording starts with `2026-12-22_01_maintenance_tables.sql`.
Earlier migration files remain unchanged; do not replay or backfill them to populate the history table.
Do not infer an installation's historical state from old success banners.

## Migration Execution Boundaries

- For migrations delivered through Supabase's SQL editor or another SQL runner, do not assume separate statements share a connection or transaction.
  Prefer keeping cleanup candidate selection, safety checks, and deletion inside one `DO` block with local variables, avoiding temporary tables shared across top-level statements.
- If a temporary table is necessary, verify the runner executes its creation and every use on the same connection and transaction.
  Temporary tables are session-local; `ON COMMIT DROP` also removes them at commit.
  An explicit `BEGIN` in the file does not prove the runner preserves that boundary.
  Schema qualification cannot repair a dropped or inaccessible table.
- Validate transaction-dependent migrations using the intended execution mode on a disposable database.
  A successful single-connection test does not establish safety when a runner splits the script.
  State any unverified execution assumptions when delivering the migration.
- After a migration error, use [inspect-wa-agents](../inspect-wa-agents/SKILL.md) for read-only inspection of persisted tables, columns, constraints, indexes, and remaining cleanup candidates before proposing a retry.
  Reconcile with the intended final state; do not blindly rerun non-repeatable DDL or assume either complete rollback or complete success.

## Verify Proportionally

Keep all repository tests and manual test scripts in the root `.tests/` directory.
Do not create or restore a separate `tests/` directory; use `.tests/` in commands, documentation, and test discovery configuration.
Pytest discovers `.tests/` through `pyproject.toml`; unittest requires `python -m unittest discover -s .tests`.

Read [references/verification.md](references/verification.md) before validating a persistence or queue change.

Whenever possible, try to run a schema-aware Postgres Language Server against each affected SQL file. For instance, in Luis's particular development setup the config file is in `sofia-server`, so from the wa-agents repository root the check is:
```bash
postgres-language-server check \
  --config-path=~/sofia-server/postgres-language-server.jsonc \
  --max-diagnostics=none \
  wa_agents/sql/path/to/query.sql
```
That config points at Luis's database. The `tia-wa-*` repos run on different databases, so do not reuse this config there.

If `postgres-language-server` is not on `PATH`, use Cursor's downloaded binary at `~/.config/Cursor/User/globalStorage/supabase.postgrestools/global-bin/postgres-language-server`.
Do not substitute a generic SQL formatter or SQLFluff for this check: the configured server understands the live PostgreSQL schema and reports database type-inference errors.
Explicitly cast named parameters used only in polymorphic functions such as `JSONB_BUILD_OBJECT`; choose the cast from the real column/domain type and keep the Python parameter contract synchronized.

At minimum:

1. Run `python -m compileall -q wa_agents`.
2. Search for stale table, query, method, and constructor names across this repo and known consumers.
3. Exercise both sync and async code paths when changing mirrored adapters.
4. Build `abc_DDL.sql` in a disposable PostgreSQL instance when changing schema or SQL, then execute the affected scripts through their real Python adapter.
5. Test a valid payload and an invalid payload for ingestion changes.
   Confirm the invalid raw payload remains auditable.
6. Recheck `git status` and report staged versus unstaged changes.
   Ignore warnings caused solely by the repository's intentional whitespace-only blank lines.

For deployed SOFIA database or dotenv diagnosis, use `~/sofia-server/skills/inspect-sofia-runtime/` when available.
Keep that inspection read-only; return here for authorized package or schema changes.
