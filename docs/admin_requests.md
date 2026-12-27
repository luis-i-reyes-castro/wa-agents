# Maintenance API

With `enable_admin=True`, the worker and combined server expose contact maintenance, key initialization and key verification using the same `Authorization: Bearer <ADMIN_TOKEN>` authentication as the [Flow administration API](flow_admin.md).
The constructor flag defaults to `False`, which leaves all admin routes unregistered and requires no admin token.
Only the temporary [key maintenance application](#rotate-the-database-key) exposes rotation.
Use HTTPS and verify [GET /admin/health](flow_admin.md#verify-the-server-and-credentials) and `GET /admin/db/health` before making changes.
Missing or incorrect credentials return HTTP 401 and a missing or blank `ADMIN_TOKEN` returns HTTP 503.

## Initialize and check the database key

The key endpoints use the configured database and the injected `ENCRYPTION_KEY`.
Send no request body or query parameters, even for POST.
The API rejects these inputs with HTTP 400 and never returns a key.
For an existing database missing `wa_agents.encryption_key_check`, apply the [maintenance bootstrap](../wa_agents/sql/.migrations/2026-12-22_01_maintenance_tables.sql) first.
Fresh databases built from current DDL already include that table.

- `POST /admin/init-key-check` verifies existing encrypted values before creating the marker and returns `{"success":true,"created":true}` after commit.
  If there is no encrypted data, the configured key establishes the initial marker.
  A valid existing marker returns `created:false` without overwriting it or rescanning application data.
- `GET /admin/check-key` returns `{"initialized":true,"valid":true}` when the marker matches.
  HTTP 200 means the check ran, so inspect `valid`.
  A mismatch or damaged marker returns `valid:false` and an absent row returns `initialized:false` with `valid:null`.
  A check reads only the marker and waits on the same advisory lock as rotation.

The database role needs schema usage and access to the encryption functions and all affected rows without RLS filtering.
For checks it needs SELECT on the marker.
For initialization and rotation, give the maintenance role SELECT and UPDATE on `encryption_key_check`, `api_embedded_signup_data`, `api_flow_encryption_keys` and `api_flow_sessions` in `wa_agents`, plus INSERT on the marker for initialization.
Initialization also takes write locks.
The contact privilege preflight does not cover these operations.

## Rotate the database key

Use this procedure only when the [wa-agents encrypted columns](../README.md#database-maintenance) cover all data protected by this key.
If other schemas or application fields share it, use the application's coordinated rotator instead.

1. Save both secrets securely and stop all other workers, listeners, provisioning jobs and applications using the key.
   Database locks end at commit and cannot prevent a running instance from writing with the previous key afterward.
2. Start one temporary instance from the worker image with its database URL, `ADMIN_TOKEN`, current `ENCRYPTION_KEY` and distinct `NEW_ENCRYPTION_KEY` injected by the deployment.
   Use the dedicated entrypoint below.
   It starts no queue or listener and exposes only `/healthz`, authenticated service and database health, and the three key endpoints.
   ```bash
   python -m uvicorn wa_agents.api_worker:create_key_maintenance_app --factory \
     --host 0.0.0.0 --port 8000 --workers 1 --no-access-log
   ```
3. Verify that `GET /admin/health` identifies `wa-agents key maintenance` and that the database identity matches the target.
   Initialize if needed, then verify `valid:true` and `new_key_valid:false`.
4. Send `POST /admin/rotate-key` once.
   HTTP 200 returns `success:true` and `counts` by table after [the existing rotator](../wa_agents/maintenance.py) commits all three encrypted columns and the marker together.
   The response also includes a confirmation `message` and an ordered `next_steps` list for the operator.
   The operation leaves deployment secrets and WABA RSA keys unchanged.
5. Confirm `valid:false` and `new_key_valid:true` on the temporary instance.
   Stop that instance, retain the old key for backups and copy the value of `NEW_ENCRYPTION_KEY` into `ENCRYPTION_KEY` in your secrets manager.
   Clear or unset `NEW_ENCRYPTION_KEY` and restart the normal worker and all other key users with the updated secret.
   Verify `valid:true` on the normal worker and confirm queue processing resumes.

If a response is lost, keep normal services stopped and check both keys on the same maintenance instance before retrying.
Wait for any pending request to finish.
Only `valid:true` and `new_key_valid:false` indicate the original key is still active.
If neither key validates, investigate the configuration and marker before proceeding.
The temporary app includes `new_key_valid` only when a replacement is configured.
HTTP 409 indicates a busy database, identical keys, a missing marker for rotation, or failed validation.
Missing configuration or database access failures return HTTP 503 and a canceled database statement returns HTTP 504.

## Contact maintenance

Call `GET /admin/maintenance/preflight?operation=reset-contact` (or the other contact operation name) to check SQL-derived grants.
The [database preflight](flow_admin.md#database-preflight) includes the registration-lock query as well as the selected script, reports missing privileges with HTTP 403, and does not perform cleanup or grant access.

## Reset a contact

`POST /admin/reset-contact` executes [reset_contact.sql](../wa_agents/sql/reset_contact.sql).
Supply both fields explicitly:
```json
{
  "business_display_phone_number": "593000000000",
  "contact_identifier": "593999999999"
}
```
The identifier matches either `wa_id` or `user_id`.
Use `"all"` as the business display number to reset matching contacts across all registrations.
For a specific display number, the script requires exactly one matching contact; multiple matches, including across retired registrations, return HTTP 409 without changes.

This permanently deletes the matching contacts' conversation state, including profiles, messages, queue rows, cases, contexts, burst scores, and Flow sessions and their exchanges.
It preserves contact records, businesses, phone registrations, both route tables, Flow definitions, and provisioning keys.
It does not remove media bytes from object storage or messages from WhatsApp clients.

## Reset a phone number

`POST /admin/reset-phone-number` executes [reset_phone_number.sql](../wa_agents/sql/reset_phone_number.sql):
```json
{
  "business_display_phone_number": "593000000000"
}
```
This applies the same permanent cleanup to every contact on that display number's active registration.
Retired registrations remain untouched.
The endpoint does not accept `"all"`; a missing active registration or a registration with no contacts returns HTTP 409.

## Close cases and Flow sessions

`POST /admin/close-cases-and-flow-sessions` executes [close_cases_and_flow_sessions.sql](../wa_agents/sql/close_cases_and_flow_sessions.sql):
```json
{
  "business_display_phone_number": "all",
  "contact_identifier": "593999999999",
  "close_flow_sessions": true
}
```
This closes open cases, resolves their pending notifications, and resets existing burst scores to zero without deleting history.
`close_flow_sessions` defaults to `true`, superseding created, sent, and active Flow sessions, including those belonging to already closed cases.
Set it to the JSON boolean `false` to leave Flow sessions unchanged.
Contact matching and `"all"` scope work like contact reset.

## Contact maintenance execution and responses

Each call locks the selected phone registrations, checks for active worker leases on matching contacts, and executes one script in the same database transaction.
An active lease returns HTTP 409; retry when processing is idle.
The registration locks prevent new queue claims on those registrations until the transaction completes, including claims from other worker instances.
For `"all"`, the preflight locks all current phone registrations for the duration of the call.
The database role needs SELECT and row-lock privileges on the scope/lease tables, UPDATE permissions for closure, and the existing scripts' DELETE permissions for resets.

Success is HTTP 200 after commit:
```json
{
  "success": true,
  "notices": []
}
```
The closure script supplies a notice containing the number of closed cases, resolved notifications, superseded sessions, reset burst scores, and matching contacts.
Reset scripts do not currently emit notices.
Unlike `/admin/flows`, these endpoints return committed success directly, without a CLI exit code.

Missing or incorrect credentials return HTTP 401; an unset or blank `ADMIN_TOKEN` returns HTTP 503.
Invalid or extra request fields return HTTP 422.
Scope-check failures, active leases, and lock contention return HTTP 409.
Lock acquisition is limited to 3 seconds and each SQL statement to 30 seconds; statement timeouts roll back and return HTTP 504.
Database access or permission failures return HTTP 503.
The transaction rolls back on a script error, including errors after earlier statements have modified rows.

For example, close a developer contact's cases across all registrations:
```bash
curl --silent --show-error --fail-with-body \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"business_display_phone_number":"all","contact_identifier":"593999999999"}' \
  "$WORKER_URL/admin/close-cases-and-flow-sessions"
```
`WORKER_URL` is a client-side shell variable, not an application setting.
Deploy a package revision containing these routes and expose their paths through the worker's HTTPS proxy.
The scripts live in `wa_agents/sql/` and ship in built distributions, so execution does not depend on a repository checkout.
