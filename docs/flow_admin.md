# Flow administration API

With `enable_admin=True`, `WhatsAppAPIWorker` and `WhatsAppAPIServer` expose `GET /admin/health` to verify admin access and `POST /admin/flows` to run the `wa_agents.flows` commands inside the service.
This supports deployments where only the container can reach PostgreSQL.
No schema changes or migration tables are required.

## Authentication and deployment

Set `enable_admin=True` in the worker or combined-server constructor and inject a strong secret as `ADMIN_TOKEN`, then send it as `Authorization: Bearer <ADMIN_TOKEN>` over HTTPS.
The flag defaults to `False`; in that case all `/admin/*` routes are absent (HTTP 404), even if a token is set, and the application does not need `ADMIN_TOKEN`.
This token grants access to all Flow administration operations for the service's database.
The same token also authorizes the [maintenance API](admin_requests.md), including permanent conversation resets, marker initialization and key verification.
Only the dedicated key maintenance application exposes database key rotation.
The worker must also have its existing database credentials, `WA_TOKEN`, and, for provisioning, the shared `ENCRYPTION_KEY`.
Clients need only the admin token; they do not need database access or Meta credentials.

Route `/admin/health` and `/admin/flows` to the worker and allow the Authorization header and JSON request body through the proxy.
Also route the three GET database preflight paths documented below.
The separate Meta data endpoint `/flows/{waba_id}` keeps its existing encrypted protocol and does not require `ADMIN_TOKEN`.
Configure the proxy/client timeout to accommodate the operation; the service limits each command to 300 seconds.

An unset, empty, or whitespace-only `ADMIN_TOKEN` disables execution and returns HTTP 503.
Missing or incorrect bearer credentials return HTTP 401.
Invalid request fields return HTTP 422.
Timed-out commands return HTTP 504; a timeout can occur after partial changes, so inspect the Flow before retrying.

## Verify the server and credentials

Before making changes, call the authenticated verification endpoint:
```bash
curl --silent --show-error --fail-with-body --connect-timeout 10 --max-time 30 \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  "$WORKER_URL/admin/health"
```
HTTP 200 with `authenticated: true` confirms that the service accepted this token.
The response identifies the application using `service` (its FastAPI title), `worker_configuration` (the requested worker configuration name, or null), `handler_keys`, and `flow_endpoint_path`.
Compare these with the intended deployment; names shared by staging and production do not distinguish those environments, so also verify the deployment URL.
The endpoint performs no database or Meta calls and returns `Cache-Control: no-store`.
It verifies reachability, identity, and admin authentication; it does not establish database readiness, Meta credentials, or Flow health.
Use `/healthz` for worker/database readiness and the `health-check` Flow operation for a particular Flow.

## Database preflight

All preflights use the same admin bearer token and the worker's configured database credentials.
They open a bounded, read-only connection; they do not execute the Flow or maintenance scripts, acquire maintenance row locks, generate keys, contact Meta, or grant permissions.
Start with the connectivity check:
```bash
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  "$WORKER_URL/admin/db/health"
```
HTTP 200 returns `connected: true`, `database`, and `role` (PostgreSQL's effective `current_user`) after a trivial SELECT.
Connection or database-query failures return HTTP 503 without exposing the connection string.

Then check the operation you intend to run:
```bash
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  "$WORKER_URL/admin/flows/preflight?operation=reprovision-keys"

curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  "$WORKER_URL/admin/maintenance/preflight?operation=reset-contact"
```
The Flow preflight accepts the same seven operation names as `/admin/flows`.
The maintenance preflight accepts `reset-contact`, `reset-phone-number`, or `close-cases-and-flow-sessions`.
The required `operation` query parameter selects packaged files; clients cannot supply SQL, filenames, connection credentials, or an alternative role.
No contact identifier or Flow definition is needed, because the check covers all branches of that operation.

The response includes `operation`, `scripts`, `checks`, `missing`, and `privileges_ok`, along with database identity.
Each check reports its object, object type, privilege, `object_exists`, `granted`, and whether row security is active.
HTTP 200 with `privileges_ok: true` means the required grants were found.
HTTP 403 with `privileges_ok: false` identifies missing grants or objects in `missing`; this is different from HTTP 401, which rejects the admin token.
For example, SELECT access alone can pass `compare` but fails `create-draft` because its upserts also need INSERT and UPDATE; contact resets require DELETE.

The implementation maps operations to their actual packaged query files, uses `pglast` to extract SQL from PL/pgSQL `DO` blocks, and uses `sqlglot` to analyze those statements.
It includes conditional branches, subqueries, CTE source tables, upsert updates, and the UPDATE grant needed for maintenance's `FOR UPDATE` locks.
It checks schema USAGE, table-level grants, and EXECUTE for schema-qualified functions called by those statements using PostgreSQL's [access privilege inquiry functions](https://www.postgresql.org/docs/current/functions-info.html#FUNCTIONS-INFO-ACCESS).
Each privilege is tested separately; PostgreSQL treats a comma-separated privilege list as an ANY test, not an ALL test.
Unsupported SQL or procedural constructs, including dynamic SQL, fail the analysis with HTTP 500 instead of reporting success.

This is a conservative grant check for the packaged scripts, not a guarantee that an operation will succeed.
It requires table-level SELECT on referenced tables and checks all branches, including Flow-session updates even when a later closure request sets `close_flow_sessions: false`.
Function checks cover every matching overload by schema, name, and argument count; nested function bodies and triggers are not analyzed.
Column-only grants, RLS policies, data constraints, live leases, sequence defaults introduced by schema customizations, encryption configuration, and Meta permissions are outside this check.
Active RLS is reported, but its policies are not evaluated; check the operation's result as usual.
No grants or schema changes are applied automatically, and a successful preflight does not prevent permissions or state changing before the actual operation.

## Request and response

The request is a JSON object containing `operation` and `display_phone_number`, plus the operation's inputs:

- `create-draft`: requires `handler_key` and `flow_json`; accepts `flow_category` (an array of category strings) and `endpoint_base_uri`.
  The handler key also supplies the Flow name and key and must start with an ASCII letter or digit and contain only ASCII letters, digits, underscores, dots, and hyphens.
  Supply `endpoint_base_uri` for a definition that declares `data_api_version`.
- `publish`, `health-check`, and `download`: require `flow_name`.
- `reprovision-keys`: requires `flow_name`; replaces the WABA key pair in the database and uploads the public key to the selected phone, preserving the existing Flow.
- `update` and `compare`: require `flow_name` and `flow_json`.

`flow_json` is a string containing the complete UTF-8 JSON file, rather than a filename or nested JSON object.
This preserves formatting for byte-by-byte comparison.
The service writes it into a private temporary directory and removes that directory after execution.
Requests cannot select a database, executable, arbitrary CLI arguments, or filesystem paths.
The subprocess uses the worker's resolved database URL and injected credentials and does not discover or load dotenv files.

A completed command returns HTTP 200 with `exit_code`, `stdout`, and `stderr`:
```json
{
  "exit_code": 0,
  "stdout": "{\"waba_id\": \"123\", \"flow_id\": \"456\", \"flow_status\": \"PUBLISHED\"}\n",
  "stderr": "Registered Flow 456 as tia-01 (PUBLISHED)\n"
}
```
HTTP 200 means the CLI completed, not that the operation succeeded: always inspect `exit_code` and both output strings.
Exit code 1 includes unhealthy/unknown health, different comparison content, or an operation failure; exit code 2 indicates CLI argument or preflight validation failure.
Other nonzero codes also indicate an unsuccessful command.
Publication can return exit code 0 with `publication_pending = true`, matching the CLI; inspect its reported `flow_status` before treating publication as complete.
Errors can occur after a draft or registration has been saved; use the reported state to decide whether to update or publish instead of creating again.
The route preserves CLI output without assuming stdout always contains JSON: comparison results are text, and publication can include follow-up instructions.

## Examples

Run these examples from the directory containing the local Flow definition, with `ADMIN_TOKEN` available to the shell.
`WORKER_URL`, `DISPLAY_PHONE_NUMBER`, and `FLOW_ENDPOINT_BASE_URI` below are shell variables for the requests, not additional service settings.

To create a new draft and provision keys using `tia-01.json`:
```bash
jq -n \
  --arg number "$DISPLAY_PHONE_NUMBER" \
  --arg endpoint "$FLOW_ENDPOINT_BASE_URI" \
  --rawfile definition tia-01.json \
  '{operation: "create-draft", display_phone_number: $number,
    handler_key: "tia-01", flow_json: $definition,
    flow_category: ["CUSTOMER_SUPPORT"], endpoint_base_uri: $endpoint}' |
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @- "$WORKER_URL/admin/flows"
```
Creation provisions keys and registers a draft, then stops before publication, exactly like the CLI.
For an existing registration, use `publish`, `update`, or `health-check` instead of creating it again.

To publish an existing draft:
```bash
jq -n --arg number "$DISPLAY_PHONE_NUMBER" \
  '{operation: "publish", display_phone_number: $number, flow_name: "tia-01"}' |
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @- "$WORKER_URL/admin/flows"
```
Use `health-check` in place of `publish` to check health from the service's network without publishing.

To replace the keys for an existing draft or published Flow:
```bash
jq -n --arg number "$DISPLAY_PHONE_NUMBER" \
  '{operation: "reprovision-keys", display_phone_number: $number, flow_name: "tia-01"}' |
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @- "$WORKER_URL/admin/flows"
```
This checks the active registration, key-write permissions, and the Flow's WABA and Meta status before replacing keys.
It updates `api_flow_encryption_keys`, including the public key, fingerprint, and encrypted private key, then uploads and verifies the public key for the selected phone.
It preserves the Flow ID, definition, endpoint, and registration; it does not publish or synchronize the saved Flow status.
Successful stdout includes the WABA ID, selected phone ID, Flow ID, observed Meta status, new public-key fingerprint, and provisioning timestamp, without private-key material.

The key pair is shared by all Flows in the WABA, but this operation uploads only to the selected phone number.
If other numbers use this WABA's endpoint, coordinate uploading the same new public key to them; invoking this operation separately for each number generates different keys and does not synchronize them.
Database persistence precedes the Meta upload and cannot be rolled back atomically with Meta; an error or timeout can leave the stored and uploaded keys out of sync.
Inspect state before retrying, and run `health-check` after successful provisioning before publishing the existing draft.
Each invocation generates a new pair; keep the existing service `ENCRYPTION_KEY` unchanged.

To update the registered Flow and attempt publication:
```bash
jq -n --arg number "$DISPLAY_PHONE_NUMBER" --rawfile definition tia-01.json \
  '{operation: "update", display_phone_number: $number,
    flow_name: "tia-01", flow_json: $definition}' |
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @- "$WORKER_URL/admin/flows"
```
Use `compare` in place of `update` to compare the remote definition without changing it.

To download the definition, keep the response separate until the exit code has been checked:
```bash
jq -n --arg number "$DISPLAY_PHONE_NUMBER" \
  '{operation: "download", display_phone_number: $number, flow_name: "tia-01"}' |
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @- "$WORKER_URL/admin/flows" > flow-download-response.json

jq -e '.exit_code == 0' flow-download-response.json >/dev/null &&
jq -j '.stdout' flow-download-response.json > tia-01.remote.json
```
`jq -j` avoids adding a newline to the downloaded UTF-8 content.
