# WhatsApp Flow Setup Guide

Use this guide to provision encryption keys, create and register a Flow, publish it for chatbot use, and update its definition later.
The commands use the `wa_agents.flows` CLI and assume an endpoint-backed Flow.
Replace the example display number, filename, and hostname with your deployment's values.
The project has one database shared by the listener and worker, whether they run separately or as a combined server.
The provisioning CLI uses the same database connection URL, credentials, and `ENCRYPTION_KEY` as those services.

For the request/response sequence, see [Flow mechanics](flow_mechanics.md).
For troubleshooting and recovery, see [Flow lessons learned](flow_lessons_learned.md).

## 1. Prepare the Application and Credentials

- Use a Python environment with `wa-agents` installed.
- Apply the database schema in [`abc_DDL.sql`](../wa_agents/sql/abc_DDL.sql) and any required migrations for an existing installation.
- Configure the WABA and activate the target phone registration in `wa_agents.api_businesses` and `wa_agents.api_phone_numbers`.
- Set `WA_TOKEN` to a token for the connected Meta app with access to the WABA.
- Supply the same existing `ENCRYPTION_KEY` to the listener, worker, and provisioning CLI; this is the shared database-encryption secret, not the Flow RSA key pair.
- Set `SUPABASE_DB_CONNECTION_URL_IPv4` or `SUPABASE_DB_CONNECTION_URL_IPv6` to the project's shared connection URL in every process.
- Give the database role the SELECT/INSERT/UPDATE permissions required by the key and Flow upserts.
- Implement the Flow handler and configure the worker's `flow_endpoint_path` and handler registration.
- Expose the Flow endpoint as a public HTTPS POST route through the gateway or reverse proxy.
- Subscribe the Meta app to the `messages` and `flows` webhook fields.

The default endpoint path is `/flows/{waba_id}`.
It is separate from the application's normal WhatsApp webhook path.
The endpoint can be configured after draft creation, but it must pass Meta's health check before publication.
The listener needs `ENCRYPTION_KEY` even though the worker serves that endpoint: the listener encrypts completion data before enqueueing the final Flow reply.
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

This mode probes endpoint reachability, requests publication, and updates the saved status to `PUBLISHED` on success.
An unavailable endpoint or failed endpoint health check preserves the draft and prints `publication_pending: true` with setup instructions, exiting with status 0.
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
It verifies the Flow's WABA and current status with Meta, uploads the JSON to the existing Flow's `/assets` endpoint, saves the updated registration as `DRAFT`, and attempts publication using the same endpoint checks as `--publish`.
The Flow ID, application `flow_key`, handler, endpoint URI, and encryption keys are reused; do not supply creation-only options.
If the new definition declares `data_api_version`, the existing Meta Flow must already have an endpoint URI configured.

Meta supports editing newer published Flows under the same ID, and editing returns the Flow to `DRAFT` until it is published again; see the [Flows API](https://developers.facebook.com/documentation/business-messaging/whatsapp/flows/guides/flowsapi) and [Meta changelog](https://developers.facebook.com/documentation/business-messaging/whatsapp/flows/changelog/).
An upload rejected by Meta stops the command without creating a replacement Flow.
Validation errors stop publication; correct the JSON and rerun `--update`.
If upload succeeds but endpoint checks or publication fail, fix the reported issue and use `--publish` with the same name to resume without uploading the file again.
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
The asset is saved as UTF-8 JSON with indentation; `--output` replaces the named file, so use a separate filename to preserve your local definition.
Omit `--output` to print only the JSON to stdout; the Flow name and current status are reported on stderr.

Compare the downloaded definition with your repository file, ignoring indentation and object-key ordering:
```bash
diff -u \
  <(python -m json.tool --sort-keys support-handler.json) \
  <(python -m json.tool --sort-keys support-handler.remote.json)
```

This comparison command uses Bash process substitution and preserves array ordering.
It prints no differences and exits with status 0 when the normalized definitions match.
