# WhatsApp Flow Setup Guide

Use this guide to provision encryption keys, create a Flow from JSON, publish it, and register it for chatbot use.
The commands use the `wa_agents.flows` CLI and assume an endpoint-backed Flow.
Replace the example IDs, filename, and hostname with your deployment's values.
The project has one database shared by the listener and worker, whether they run separately or as a combined server.
The provisioning CLI uses the same database connection URL, credentials, and `ENCRYPTION_KEY` as those services.

For the request/response sequence, see [Flow mechanics](flow_mechanics.md).
For troubleshooting and recovery, see [Flow lessons learned](flow_lessons_learned.md).

## 1. Prepare the Application and Credentials

- Use a Python environment with `wa-agents` installed.
- Apply the database schema in [`abc_DDL.sql`](../wa_agents/sql/abc_DDL.sql) and any required migrations for an existing installation.
- Configure the WABA and its phone numbers in `wa_agents.api_businesses` and `wa_agents.api_phone_numbers`.
- Set `WA_TOKEN` to a token for the connected Meta app with access to the WABA.
- Supply the same existing `ENCRYPTION_KEY` to the listener, worker, and provisioning CLI; this is the shared database-encryption secret, not the Flow RSA key pair.
- Set `SUPABASE_DB_CONNECTION_URL_IPv4` or `SUPABASE_DB_CONNECTION_URL_IPv6` to the project's shared connection URL in every process.
- Give the database role the SELECT/INSERT/UPDATE permissions required by the key upsert.
- Implement the Flow handler and configure the worker's `flow_endpoint_path` and handler registration.
- Expose the Flow endpoint as a public HTTPS POST route through the gateway or reverse proxy.
- Subscribe the Meta app to the `messages` and `flows` webhook fields.

The default endpoint path is `/flows/{waba_id}`.
It is separate from the application's normal WhatsApp webhook path.
The endpoint can be configured after draft creation, but it must pass Meta's health check before publication.
The listener needs `ENCRYPTION_KEY` even though the worker serves that endpoint: the listener encrypts completion data before enqueueing the final Flow reply.

## 2. Provision the WABA Encryption Key

Skip this step if the WABA already has a working key pair.
To provision a new pair, repeat `--phone-number-id` for each registered number sharing the WABA key:
```bash
python -m wa_agents.flows \
  --waba-id 123456789 \
  --phone-number-id 111111111 \
  --phone-number-id 222222222
```

Before generating keys or making any Meta request, the CLI checks that `ENCRYPTION_KEY` is set and opens a database connection with a 10-second timeout.
It uses `EXPLAIN` on the existing key upsert to check statement permissions without writing data.
If the preflight fails, correct the credentials or permissions and rerun the command.

Provisioning then generates a new RSA key pair, stores its private key encrypted in `wa_agents.api_flow_encryption_keys`, uploads the public key to Meta for each phone number, and verifies a `VALID` signature status.
Save the reported WABA ID and public-key fingerprint with the deployment configuration.

Each provisioning invocation generates a new key pair.
Do not repeat this step merely to create another Flow or retry publication under the same WABA.

## 3. Create the Draft and Request Publication

Prepare the Flow definition JSON and run:
```bash
python -m wa_agents.flows \
  --waba-id 123456789 \
  --flow-json path/to/flow.json \
  --flow-name customer_support_v2 \
  --flow-category CUSTOMER_SUPPORT \
  --endpoint-base-uri https://whatsapp.example.com/flows
```

The name defaults to the JSON filename stem; the category defaults to `OTHER`.
Repeat `--flow-category` if multiple categories are needed.
For a Flow without a data endpoint, omit `--endpoint-base-uri`.
The option is required when the JSON declares `data_api_version`.

Supply the endpoint base URL without the WABA ID.
The command removes trailing slashes, appends `/<WABA_ID>`, and prints the complete URI before creating the draft.
For the example above, the URI is `https://whatsapp.example.com/flows/123456789`.
Use the deployed route's prefix if it differs from `/flows`.
The WABA suffix is this application's routing convention; Meta does not require that URL structure.

To combine key provisioning and draft creation, add the `--phone-number-id` options from step 2 to this command **instead of running step 2 separately**.
Without those options, the command preserves the existing keys and does not require a database connection.

The CLI creates a draft, prints its Meta Flow ID, checks validation errors, probes endpoint reachability, and requests publication.
Meta checks encrypted endpoint health during publication.
On success, stdout contains JSON with `flow_id`, `flow_status: "PUBLISHED"`, and the endpoint URI.
Keep the Flow ID for registration and any later publication retry.

## 4. Finish Endpoint Setup and Publish

If the public route is unavailable or Meta rejects endpoint health, the CLI keeps the draft and any provisioned keys.
It prints JSON with `flow_status: "DRAFT"` and `publication_pending: true`, followed by setup instructions on stdout, and exits with status 0.
That exit status does not mean the Flow was published; check `flow_status`.

Configure the printed HTTPS POST route so that requests reach the worker.
Ensure the worker can read and decrypt the stored WABA private key using the same `ENCRYPTION_KEY` used during provisioning.
Then open **WhatsApp Manager → Flows → Your flow → Health check (GOOD) → Publish**.

Alternatively, retry publication of the existing draft from the terminal:
```bash
python -m wa_agents.flows --waba-id 123456789 --flow-id 333333333
```

Use the draft ID printed during creation.
This command checks that the Flow belongs to the WABA and reuses its endpoint URI.
It neither creates another draft nor generates keys, and it does not require a database connection.
If the Flow is already published, it reports `PUBLISHED` and returns.

Other publication failures report the available Meta error details.
Resolve those errors before retrying the same draft.

## 5. Register the Published Flow and Verify Chatbot Launch

Publication in Meta and application registration are separate operations.
Register the published definition with `AsyncSupabaseStorage.upsert_flow()` or `SyncSupabaseStorage.upsert_flow()` in `wa_agents.api_flows`.
Set the WABA ID, published Meta Flow ID, application `flow_key`, Flow name, `handler_key`, versions, endpoint URI, `flow_status = "PUBLISHED"`, and `is_active = true`.
Use the application's actual Flow key and registered handler key.

Confirm that the business or contact route selects the intended case handler.
Send a normal WhatsApp message and verify that the chatbot launches the Flow, handles its data exchanges, and receives completion.
Finish the Flow and confirm that its session becomes `completed`, the completion message reaches the worker, and the expected follow-up action runs.
A successful encrypted endpoint health check does not verify the application's launch configuration or the listener's ability to persist completion data.
The listener's `/healthz` checks database access only and can pass even when its `ENCRYPTION_KEY` is missing.

The CLI does not register drafts or published definitions in `api_flows`.
Flow lifecycle webhooks are audit events and do not create or update that registration automatically.
For repeatable testing without deleting keys or definitions, use the [contact reset guidance](flow_lessons_learned.md#preserve-configuration-when-resetting-test-state).
