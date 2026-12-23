# Contact maintenance API

With `enable_admin=True`, the worker and combined server expose three POST endpoints using the same `Authorization: Bearer <ADMIN_TOKEN>` authentication as the [Flow administration API](flow_admin.md).
The constructor flag defaults to `False`, which leaves all admin routes unregistered and requires no admin token.
Requests execute the existing maintenance scripts against the worker's configured database.
No schema migration, new database objects, or additional environment variables are required.
Before maintenance, use [GET /admin/health](flow_admin.md#verify-the-server-and-credentials) with that token to verify the service identity and admin authentication without changing data.
Then call `GET /admin/db/health` and `GET /admin/maintenance/preflight?operation=reset-contact` (or the other maintenance operation name) to check connectivity and SQL-derived grants.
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

## Execution and responses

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
