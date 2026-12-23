# WhatsApp Flow Setup Guide

Use this guide to provision encryption keys, create and register a Flow, publish it for chatbot use, and update its definition later.
The commands use the `wa_agents.flows` CLI and assume an endpoint-backed Flow.
Replace the example display number, filename, and hostname with your deployment's values.
The project has one database shared by the listener and worker, whether they run separately or as a combined server.
The provisioning CLI uses the same database connection URL, credentials, and `ENCRYPTION_KEY` as those services.

For the request/response sequence, see [Flow mechanics](flow_mechanics.md).
For troubleshooting and recovery, see [Flow lessons learned](flow_lessons_learned.md).

Before adding application-level encryption to non-password business fields, follow the [column-encryption approval policy and assistant-limit warning](flow_lessons_learned.md#require-explicit-approval-before-adding-column-encryption).
Provisioning the required Flow transport keys does not imply approval to encrypt stored business data.

## 1. Prepare the Application and Credentials

- Use a Python environment with `wa-agents` installed.
- Apply the database schema in [`abc_DDL.sql`](../wa_agents/sql/abc_DDL.sql) and any required migrations for an existing installation.
- Configure the WABA and activate the target phone registration in `wa_agents.api_businesses` and `wa_agents.api_phone_numbers`.
- Set `WA_TOKEN` to a token for the connected Meta app with access to the WABA.
- Supply the same existing `ENCRYPTION_KEY` to the worker and provisioning CLI; this is the shared database-encryption secret for credentials and launch tokens, not the Flow RSA key pair.
- Set `SUPABASE_DB_CONNECTION_URL_IPv4` or `SUPABASE_DB_CONNECTION_URL_IPv6` to the project's shared connection URL in every process.
- Give the database role the SELECT/INSERT/UPDATE permissions required by the key and Flow upserts.
- Implement the Flow handler and configure the worker's `flow_endpoint_path` and handler registration.
- Expose the Flow endpoint as a public HTTPS POST route through the gateway or reverse proxy.
- Subscribe the Meta app to the `messages` and `flows` webhook fields.

The default endpoint path is `/flows/{waba_id}`.
It is separate from the application's normal WhatsApp webhook path.
The endpoint can be configured after draft creation, but it must pass Meta's health check before publication.
The listener stores completion JSON without `ENCRYPTION_KEY`.
It needs that variable only when the same process also reads or writes encrypted business tokens, WABA private keys, or Flow launch tokens.
Completion webhooks themselves are ordinary JSON over HTTPS; RSA decryption applies to the worker's separate Flow data endpoint.

The CLI loads dotenv from its working directory or an ancestor without overriding existing environment values.
Use the target application's configuration, not a library checkout's development `.env` or another application's key.
When relying on a consumer repository's `.env`, verify that file exists, run from that repository, and prefix the CLI command with `env -u ENCRYPTION_KEY -u WA_TOKEN` to avoid stale exported credentials.
Keep an explicitly selected database URL exported so dotenv does not replace it.

## 2. Provision Keys and Create the Draft

The CLI resolves one active business registration by display phone number and looks up its WABA and Meta phone ID.
Before generating keys or making any Meta request, it checks `ENCRYPTION_KEY`, database connectivity, and the key upsert's permissions using `EXPLAIN`.
Provisioning generates a new RSA key pair, stores its encrypted private key, uploads the public key for the selected number, and verifies Meta's `VALID` signature status.
Use this mode for initial setup; use `--publish` after endpoint setup to preserve the key and draft.
If the WABA already has an active registration with the same `flow_key`, creation stops before key provisioning or Meta requests.

Save the Flow definition as `support-handler.json` in the working directory and run:
```bash
python -m wa_agents.flows \
  --create-draft \
  --display-phone-number 593000000000 \
  --handler-key support-handler \
  --flow-category CUSTOMER_SUPPORT \
  --endpoint-base-uri https://whatsapp.example.com
```

`--handler-key` is required for `--create-draft` and supplies the Flow key, Meta Flow name, and JSON filename stem.
The CLI reads `<handler-key>.json` from the working directory; separate `--flow-key`, `--flow-name`, and `--flow-json` options are not accepted for draft creation.
The category defaults to `CUSTOMER_SUPPORT`.
`--publish` and `--update` use `--flow-name` and preserve the saved registration keys, including existing keys that differ from the handler key.
Repeat `--flow-category` if multiple categories are needed.
For a Flow without a data endpoint, omit `--endpoint-base-uri`.
The option is required when the JSON declares `data_api_version`.

Supply only the public hostname or HTTPS origin, without a path.
A bare hostname is treated as HTTPS, and a trailing slash is accepted.
The command appends `/flows/<WABA_ID>` and prints the complete URI before creating the draft.
For the example above, the URI is `https://whatsapp.example.com/flows/123456789`.
The WABA suffix is this application's routing convention; Meta does not require that URL structure.

The CLI creates a draft, prints its Meta Flow ID, registers it in `api_flows`, checks validation errors, and stops.
It does not probe endpoint reachability or request publication in this mode.
Stdout contains JSON with `flow_id`, `flow_status: "DRAFT"`, `publication_pending: true`, and the endpoint URI.
Stderr explains the endpoint configuration step and prints the next command.
Keep the Flow name for publication and subsequent retries.

### Replace keys for an existing Flow

When keys need replacement, use the existing Flow registration instead of recreating the draft:
```bash
python -m wa_agents.flows \
  --reprovision-keys \
  --display-phone-number 593000000000 \
  --flow-name support-handler
```
This accepts a draft or published Flow, checks its WABA, replaces the stored WABA key pair, and uploads and verifies the public key for the selected phone.
It leaves the Flow ID, definition, endpoint, and registration unchanged and does not publish.
All Flows in the WABA share the stored key pair; other numbers using that endpoint must receive the same public key through coordinated provisioning.
Do not invoke this command separately for each number, because each invocation generates a different pair.
Database and Meta updates are not atomic; inspect partial completion before retrying after failure, and run `--health-check` after success.
The same operation is available through the [admin API](flow_admin.md) when only the service can reach the database.
Keep the existing `ENCRYPTION_KEY`; this replaces the Flow RSA keys, not the database-encryption secret.

## 3. Clear Endpoint Filters and Publish

Exempt the printed Flow endpoint from incoming payload filters so Meta's encrypted HTTPS POST requests reach the worker.
Ensure the worker can read and decrypt the stored WABA private key using the same `ENCRYPTION_KEY` used during provisioning, and answer the endpoint health check.
Then run:
```bash
python -m wa_agents.flows \
  --publish \
  --display-phone-number 593000000000 \
  --flow-name support-handler
```

`--publish` looks up the active Flow registration by name within the selected phone's WABA, then checks its current Meta status and endpoint URI.
It reuses the saved `flow_key` and `handler_key`; do not supply creation-only options.
No match or multiple matches stop before any Meta request; Flow names are not unique in the database.
A Flow created outside this CLI must first be registered through the existing storage API using its verified setup metadata.
It neither creates another draft nor generates keys; it uses the shared database to upsert the registration.
If the Flow is already published, it saves that status, reports `PUBLISHED`, and returns without republishing.

This mode requests publication directly through Meta and updates the saved status to `PUBLISHED` on success.
Meta checks endpoint availability from its own network; `--publish` and `--update` do not make a direct request to the Flow endpoint.
A local DNS or connectivity failure reaching that endpoint therefore cannot prevent a publication attempt, provided the CLI can reach the database and Graph API.
An endpoint failure reported by Meta during publication preserves the draft and prints `publication_pending: true` with setup instructions, exiting with status 0.
Other publication failures report the available Meta error details.
Fix the reported issue and rerun `--publish`; do not recreate the draft or provision another key pair.

## 4. Verify Registration and Chatbot Launch

The CLI performs application registration before requesting publication in Meta.
Verify the active `wa_agents.api_flows` row has the expected WABA, Meta Flow ID, application `flow_key`, `handler_key`, versions, endpoint URI, and current Flow status.
If publication was completed in WhatsApp Manager, rerun the `--publish` command above to synchronize the registered status without rotating keys.
For programmatic setup, the existing `AsyncSupabaseStorage.upsert_flow()` and `SyncSupabaseStorage.upsert_flow()` methods remain available.

Confirm that the business or contact route selects the intended case handler.
Send a normal WhatsApp message and verify that the chatbot launches the Flow, handles its data exchanges, and receives completion.
Finish the Flow and confirm that its session becomes `completed`, the completion message reaches the worker, and the expected follow-up action runs.
A successful encrypted endpoint health check does not verify the application's launch configuration or the listener's ability to persist completion data.
The listener's `/healthz` checks database access only and can pass even when its `ENCRYPTION_KEY` is missing.

Flow lifecycle webhooks are audit events and do not create or update that registration automatically.
For repeatable testing without deleting keys or definitions, use the [contact reset guidance](flow_lessons_learned.md#preserve-configuration-when-resetting-test-state).

### Check Health Without Publishing

Run the following after configuring the endpoint, or when diagnosing an existing Flow:
```bash
python -m wa_agents.flows \
  --health-check \
  --display-phone-number 593000000000 \
  --flow-name support-handler
```

The command first resolves the selected phone and Flow through the shared database using the existing storage wrappers.
It requests Meta's `health_status.phone_number(PHONE_NUMBER_ID)` and validation errors, including when the Flow is blocked, throttled, or deprecated.
For an endpoint-backed Flow, it retrieves the selected phone's public key from Meta, checks its signature status, sends an RSA/AES-encrypted `ping`, and requires a decryptable response with `data.status = "active"`.
These checks follow Meta's [Flows API](https://developers.facebook.com/documentation/business-messaging/whatsapp/flows/guides/flowsapi) and [endpoint protocol](https://developers.facebook.com/documentation/business-messaging/whatsapp/flows/guides/implementingyourflowendpoint).
The CLI needs database read access and `WA_TOKEN`; it does not read the private key or require a local `ENCRYPTION_KEY` for this operation.
The endpoint still needs its shared database credentials and `ENCRYPTION_KEY` to process the ping.
The CLI does not publish, change the definition or registration, or rotate keys; the endpoint may record the ping in its exchange audit.
The direct ping is unsigned, so an endpoint enforcing Meta's `X-Hub-Signature-256` header will reject it; use WhatsApp Manager's health check for that configuration.

JSON on stdout separates `local_endpoint_health` and `meta_endpoint_health`, retains Meta's full `health_status` and `validation_errors`, and includes an overall `healthy` flag.
The terminal summary labels both results separately.
The local result comes from the encrypted ping; the Meta result is derived from the health response and Flow status, not from a new on-demand ping initiated by Meta.
Local success does not override Meta's endpoint failure, and a local DNS or connection failure does not override Meta's available status.
When the Meta health query fails, its result is `unknown`; the CLI still attempts a local ping using the endpoint URI saved in the database, provided it can retrieve the phone's public key.
If the public key cannot be retrieved or verified, the local result is also `unknown` because the endpoint could not be tested.
Exit status is 0 only when Meta reports `AVAILABLE`, the Flow has no validation errors and is draft or published, and any required endpoint responds correctly.
Limited, blocked, failed, and unknown results exit with status 1.
A failed direct ping describes connectivity from the CLI machine; it does not establish that Meta cannot reach the endpoint and does not gate `--publish` or `--update`.
For a static Flow without `data_api_version` or an endpoint URI, both endpoint results are `not_required`.
A Flow that declares a data API but has no endpoint URI reports `not_configured`; explicit endpoint errors from Meta are reported as `unavailable`.

Only when Meta reports endpoint unavailability does `last_availability_webhook` report the latest matching `ENDPOINT_AVAILABILITY` notification from `api_inbound_payloads`, with its payload ID, receipt timestamp, and event fields such as `message`, `availability`, `threshold`, and `alert_state`.
This includes endpoint-related Flow health errors and the endpoint-monitoring states `BLOCKED` or `THROTTLED`.
A local-only failure, failed Meta API request, or unrelated account/app restriction does not trigger the webhook lookup.
This is a notification delivered to the listener's webhook, not a request received by the Flow endpoint.
The lookup is scoped to the selected WABA and Flow and reads the raw webhook audit even if normalization failed or normalized Flow-event rows were deleted.
The latest notification may describe recovery (`DEACTIVATED`); it is historical evidence and may predate the current failure.
If none exists, the field is `null`; a database lookup failure is reported separately without hiding the failed health check.

## 5. Update an Existing Flow

To replace the JSON definition of a registered draft or published Flow, run:
```bash
python -m wa_agents.flows \
  --update \
  --display-phone-number 593000000000 \
  --flow-name support-handler \
  --flow-json path/to/updated_flow.json
```

The command checks the local JSON, resolves the active Flow by name within the selected phone's WABA, and checks database connectivity and the Flow upsert's SELECT/INSERT/UPDATE permissions before any Meta request.
The permission check uses `EXPLAIN` without writing data; runtime constraints, row-level policies, or a later connection failure can still prevent persistence.
It verifies the Flow's WABA and current status with Meta, uploads the JSON to the existing Flow's `/assets` endpoint, saves the updated registration as `DRAFT`, and requests publication through Meta in the same way as `--publish`.
The Flow ID, application `flow_key`, handler, endpoint URI, and encryption keys are reused; do not supply creation-only options.
If the new definition declares `data_api_version`, the existing Meta Flow must already have an endpoint URI configured.

Meta supports editing newer published Flows under the same ID, and editing returns the Flow to `DRAFT` until it is published again; see the [Flows API](https://developers.facebook.com/documentation/business-messaging/whatsapp/flows/guides/flowsapi) and [Meta changelog](https://developers.facebook.com/documentation/business-messaging/whatsapp/flows/changelog/).
An upload rejected by Meta stops the command without creating a replacement Flow.
Validation errors stop publication; correct the JSON and rerun `--update`.
If upload succeeds but publication fails, fix the reported issue and use `--publish` with the same name to resume without uploading the file again.
An endpoint failure retains the existing convention of `publication_pending: true` and exit status 0; check the reported Flow status.

## 6. Download and Compare the Current Definition

Download the JSON currently attached to a registered draft or published Flow:
```bash
python -m wa_agents.flows \
  --download \
  --display-phone-number 593000000000 \
  --flow-name support-handler \
  --output support-handler.remote.json
```

The command checks database connectivity and resolves the Flow by name using the existing storage lookups, then verifies its WABA and status with Meta.
It calls `GET /<FLOW_ID>/assets` and fetches the `FLOW_JSON` asset's `download_url`, as described in the [Flows API](https://developers.facebook.com/documentation/business-messaging/whatsapp/flows/guides/flowsapi).
The download does not change the Flow, keys, or database registration and does not require database write permissions.
It works even when the draft has validation errors.
The command validates the downloaded JSON, then saves the asset bytes unchanged, preserving the uploaded indentation, inline objects and arrays, Unicode encoding, and line endings.
`--output` replaces the named file, so use a separate filename to preserve your local definition.
Omit `--output` to print only the JSON to stdout; the Flow name and current status are reported on stderr.

To compare the remote definition directly with your repository file:
```bash
python -m wa_agents.flows \
  --compare \
  --display-phone-number 593000000000 \
  --flow-name support-handler \
  --flow-json support-handler.json
```

`--compare` validates the local file before database or network access, then uses the same database lookup and download path as `--download`.
It first checks the original bytes, including whitespace and line endings, and reports `Files are identical byte-by-byte.` when they match.
Otherwise it compares the canonical representations using the existing `canonical_flow_json()` serializer: compact UTF-8 JSON with sorted object keys and unescaped Unicode.
This ignores whitespace, object-key ordering, and equivalent Unicode escapes while preserving array order and value types.
It reports either that the canonical JSON representations are identical or that they differ.
Both matching outcomes return exit status 0; different canonical representations return 1.
Invalid input and database or download failures stop with an error instead of reporting a comparison result.
The command does not write a download, change the local file, update the database, publish the Flow, or rotate keys; `--output` is accepted only with `--download`.

For a line-by-line diff of two files already on disk, ignoring indentation and object-key ordering:
```bash
diff -u \
  <(python -m json.tool --sort-keys support-handler.json) \
  <(python -m json.tool --sort-keys support-handler.remote.json)
```

This comparison command uses Bash process substitution and preserves array ordering.
It prints no differences and exits with status 0 when the normalized definitions match.
