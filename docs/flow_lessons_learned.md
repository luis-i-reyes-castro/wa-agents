# WhatsApp Flow Lessons Learned

These lessons cover validation, deployment, and recovery when bringing an endpoint-backed Flow into service.
For the normal creation, key provisioning, and publication procedure, use the [Flow setup guide](flow_setup.md).
For the request/response sequence, see [Flow mechanics](flow_mechanics.md).

## Require Explicit Approval Before Adding Column Encryption

Treat new application-level encryption of non-password business data as an opt-in design decision.
Do not assume that customer identifiers, medical or financial fields, Flow state, completion data, or request/response bodies should be encrypted merely because they may contain sensitive information.
Do not declare those fields encrypted in a schema, implementation, or documentation until the user explicitly requests or approves encryption for that scope.
A general request to build a secure feature does not supply that approval.
Existing explicit approval remains valid; do not ask again for the same scope.

Before seeking approval, identify the exact fields, the reason for encryption, the effect on direct SQL analytics and audits, who would need the key, and the key-rotation and maintenance costs.
Keep the approved scope narrow; approval for one field does not authorize encrypting an entire JSON payload or unrelated columns.
Give the user this warning before implementation:

> **Before you approve:** Once we implement encryption for this column, this assistant cannot help you plan or implement removing that encryption under its current restrictions.
> These restrictions prohibit assistance that removes or weakens existing cryptographic protections, even when you own the system, possess the key, and explicitly authorize the change.
> Do not assume that you can ask this assistant to undo it later.

This warning describes the assistant's current capability restriction, not a technical claim that encryption is irreversible or a promise about other tools or future policies.
This policy governs introducing new business-data encryption; it does not authorize removing existing protections or changing password hashing, key/token protection, HTTPS, or Meta's required Flow transport encryption.
Password storage requires appropriate password hashing, not reversible encryption by default.

## Check Database Access Before Provisioning

Outdated database credentials can prevent key persistence even when the Meta credentials are valid.
Use the same project database connection URL and credentials for the listener, worker, and provisioning CLI.
The CLI now checks connectivity and the key upsert's SELECT/INSERT/UPDATE permissions before generating keys or making Meta requests with `--create-draft`.
The check plans the upsert without executing it.
It does not guarantee that runtime constraints, row-level policies, or a later connection failure will allow the eventual write.

Correct the database credentials or permissions before retrying provisioning.
The manual INSERT-printing fallback and its `--stored-public-key` recovery option have been removed.
The CLI no longer requires PGPy or standard-imghdr.

## Keep Application Encryption Keys Separate

Use the target deployment's existing `ENCRYPTION_KEY` for inspection and setup.
A library checkout's `.env` may belong to another application; database connectivity does not establish that its encryption key is appropriate.
The CLI preserves exported values when loading dotenv, so a stale shell key can also override the correct file.
Follow the [credential-loading guidance](flow_setup.md#1-prepare-the-application-and-credentials) before provisioning.

A failed read-only decryption does not alter ciphertext.
Successfully writing new completion JSON proves that the database accepted the row, not that `ENCRYPTION_KEY` matches the WABA private key or older launch tokens.
Verify credential compatibility by decrypting an existing private key or launch token without printing plaintext or changing records.

## Keep the Draft When Endpoint Setup Is Incomplete

`--create-draft` deliberately stops after key provisioning, draft creation, and database registration.
It prints the full `/flows/{waba_id}` endpoint and asks you to exempt that route from incoming payload filters before running `--publish`.
Supply only the hostname or HTTPS origin through `--endpoint-base-uri`; the CLI appends the path.
A blocked gateway route or failed encrypted health check should lead to endpoint configuration and publication of the existing draft.
It does not require another draft or another key pair.

Use the endpoint URI and draft ID printed by the CLI.
After configuring the endpoint, use **WhatsApp Manager → Flows → Your flow → Health check (GOOD) → Publish**, or retry with `--publish`, `--display-phone-number`, and `--flow-name`.
`--publish` preserves the key pair and reuses the active registration's Flow ID and routing metadata.
The name lookup is scoped to the selected phone's WABA and rejects missing or ambiguous matches.

Draft creation exits with status 0 and prints `flow_status: "DRAFT"` plus `publication_pending: true` on stdout, with next-step instructions on stderr.
If Meta rejects `--publish` because of endpoint availability or health, it also exits with status 0 and reports the pending status followed by setup instructions on stdout.
Check the reported status rather than treating exit status 0 as proof of publication.
The CLI registers drafts in `api_flows` before requesting publication, then updates their status after confirmed publication.
If publication happens in WhatsApp Manager, rerun the `--publish` command to synchronize the application's registration.

## Flow Screens Can Work While Completion Fails

Screen exchanges and Meta's encrypted endpoint health check reach the worker.
The final `interactive.nfm_reply` reaches the listener through the normal messages webhook.
It contains JSON over HTTPS, not the RSA-encrypted envelope used by the worker's Flow endpoint.
Before enqueueing it, the listener calls `complete_flow_session()` to mark the session completed and store its completion JSON.

A missing `ENCRYPTION_KEY` does not by itself reject that completion.
Database errors, an unmatched launch-token hash, or a session that is not `sent` or `active` still stop the enqueue.
The worker then cannot execute completion-dependent actions such as statement-PDF delivery.
Normal messages, Flow screens, and the listener's database-only `/healthz` check can still work.
The raw audit row is saved before normalization; a later transaction failure can leave it with `contact = NULL`, `validated = FALSE`, and no validation errors.
Search the bounded raw audit window for `nfm_reply` as well as querying by contact, and use listener logs to establish the exception.

Give the listener `ENCRYPTION_KEY` only when that process reads or writes encrypted credentials or launch tokens.
Use the worker's existing value; do not generate a listener-specific key or substitute the Flow RSA private key.
Verify the full path by finishing a Flow and checking its completed session, queued message, and worker follow-up.

## Flow Builder Validation

### Text Inputs Do Not Have a `sensitive` Property

`TextInput` accepts supported properties such as `input-type`.
Use `"input-type": "password"` or `"passcode"` when the client should mask an entry.
The data exchanged with the endpoint is encrypted independently of the input's display type.

### The Routing Model Contains Forward Edges Only

Declare the screens that may follow each screen.
Do not add reverse edges for the client's Back behavior.
Returning the same screen with an error after a `data_exchange` is an endpoint response and does not require a self-edge.

For example, a service-selection screen can lead to either rewards identification or credit identification.
The credit path can then advance through an OTP screen to its result screen.
Declare those forward transitions without adding reverse or self-edges for navigation or validation errors.

## Diagnose Endpoint Failures by HTTP Response

The response format helps identify which layer rejected the request:

- nginx HTML `403`: check the host nginx `location` rules and the installed/enabled configuration; the request may have been rejected before FastAPI.
- nginx HTML `502`: check container status, the published port, and the nginx upstream; nginx could not obtain a valid backend response.
- Plain-text `404 Unknown WABA`: the request reached the Flow service, but the WABA key record was not available; check `api_flow_encryption_keys` in the shared project database and confirm that all processes use the same connection URL and credentials.
- Plain-text decryption error: check that Meta's public key matches the stored private key and that the request envelope is valid; if the key pair is mismatched, reprovision it and retry the health check.
- Encrypted HTTP `200`: the endpoint decrypted and processed the request; confirm the recorded result in `api_flow_data_exchanges`.

A wrong or missing FastAPI route normally produces FastAPI's JSON `404`, rather than nginx's HTML `403`.
`--health-check` sends an encrypted ping from the CLI machine; its result depends on that machine's DNS, routing, and HTTPS connectivity.
Meta may reach the endpoint successfully even when local DNS cannot resolve it.
The former malformed-JSON probe incorrectly prevented publication when local access failed, before Meta received a publish request.
`--publish` and `--update` now request publication directly through Meta and rely on Meta's endpoint checks; local endpoint reachability is not a prerequisite.

## Deploy the Flow Route Separately from the Webhook Route

An exact nginx location such as `location = /my-bot` accepts only that app's webhook path.
It does not match `/flows/<WABA_ID>`.
The Flow endpoint needs its own narrowly scoped proxy rule and stays independent of the per-app callbacks.
The same routing requirement applies when an API gateway fronts the worker.

The checked-in nginx file is not necessarily the active file.
Verify the file installed under `/etc/nginx/sites-available`, its symlink under `/etc/nginx/sites-enabled`, and the output of `nginx -t`.

When a deployment changes the deployment script itself, update the local script before starting it or run the deployment again.
A process that began from the old script cannot be relied upon to execute newly added deployment steps.

## A Published Flow Can Still Fall Back to Buttons

The case handler launches a Flow only when `get_active_flow()` finds an active definition for the WABA and application `flow_key`.
A Flow can be published in Meta while that database row is absent.
In that case, Flow launch returns false and a chatbot configured with a button-message fallback uses that fallback.

Confirm all of the following:

- the WABA ID matches the receiving business;
- the Flow ID is the published Meta ID;
- the application `flow_key` matches the handler constant;
- `handler_key` resolves to the intended case handler;
- `flow_status` is `PUBLISHED`;
- `is_active` is true.

## Preserve Configuration When Resetting Test State

Persistent configuration includes businesses, phone numbers, case-handler routes, WABA encryption keys, and Flow definitions.
Contact test state includes contact profiles, messaging and queue records, case-handler state and leases, Flow sessions, and session-bound exchanges.

Routine testing should reset only contact test state.
Do not use the [clean-slate SQL](cleanup_and_decommissioning.md#clean-slate) for that purpose: it intentionally truncates both categories, including WABA keys and Flow definitions.
Use [`reset_contact.sql`](../wa_agents/sql/reset_contact.sql) for one contact, or [`reset_phone_number.sql`](../wa_agents/sql/reset_phone_number.sql) for every contact under one WhatsApp phone number.

Both reset scripts preserve businesses, phone numbers, contacts, synchronized WhatsApp Business app contact metadata, routes, WABA keys, Flow definitions, WABA-level health exchanges, and Flow webhook events.
They delete the matching contacts' transient messaging and case-handler state.
The reset affects database state only; it does not delete messages from the user's WhatsApp client or media bytes from external object storage.

## Recover After a Full Clean Slate

The [clean-slate SQL](cleanup_and_decommissioning.md#clean-slate) removes the WABA's private key and Flow definitions.
Seeding businesses and handler routes does not recreate either one.
Recovery requires:

1. Seed the WhatsApp businesses and business-wide routes.
2. Re-run WABA provisioning to generate, store, upload, and verify a new key pair.
3. Re-register every published Flow definition.
4. Run Flow Builder's health check again.
5. Confirm that a `ping` exchange completed with HTTP 200 and no error.
6. Send a normal message and confirm that the case handler launches the Flow rather than its fallback.

The public-key indicator in Flow Builder may remain green after the database private key has been deleted because Meta still has the old public key.
Only a successful encrypted health check proves that Meta's current public key matches the private key available to the endpoint.

## Lifecycle Webhooks Are Audit Events

Webhook changes with `field: "flows"` are accepted as `WhatsApp_IB_FlowEvent`.
Known examples include `FLOW_STATUS_CHANGE` and `ENDPOINT_AVAILABILITY`.
Event-specific fields are preserved and the event is stored in `api_flow_events`.

These events currently do not provision keys, register definitions, update Flow status, or repair endpoint availability.
