# Embedded Signup and Coexistence Integration

This guide describes the reusable Embedded Signup interfaces in `wa-agents` and the application responsibilities around them.
It covers WhatsApp Business App Coexistence, not the standalone number-registration procedure in [Cloud API setup](cloud_api_setup.md).
The package provides Graph API helpers, persistence, webhook validation, and ingestion; the application supplies the onboarding UI and authenticated backend orchestration.

## Project Model and Ownership

One project has one database, one listener, and one worker, which may run separately or as a combined server.
Use the same database connection URL, credentials, and `ENCRYPTION_KEY` for the application, listener, worker, and provisioning commands.
Embedded Signup administration functions receive the application's database connection and an explicit encryption key where required.

`wa-agents` owns:

- Graph calls for code exchange, WABA app subscriptions, phone discovery, and contact/history synchronization requests;
- signup-session audit, encrypted business tokens, WABA/phone inventory, and synchronization state in `wa_agents.api_*`;
- signed-webhook handling, contact reconciliation, history import, and the live-message queue.

The application owns:

- authenticated users, business permissions, browser UI, and Meta SDK launch configuration;
- state generation, expiry and ownership checks, and correlation of the browser's code and finish event;
- choosing the authorized phone, local business-to-phone assignments, and activation;
- calling the package helpers in order, committing transactions, and presenting separate connection and synchronization statuses.

The application can keep its own assignment table with foreign keys into the shared provider schema.
It should not duplicate WhatsApp tokens, phone inventory, contacts, or message history in application-owned tables.

## Integration Sequence

Keep the browser handshake, backend finalization, and asynchronous webhook delivery distinct:
```mermaid
flowchart TD
    A["Create an authenticated signup session"] --> B["Collect authorization code and finish event"]
    B --> C["Validate session and exchange code on the backend"]
    C --> D["Subscribe the app and discover authorized phones"]
    D --> E["Resolve one phone and persist its local assignment"]
    E --> F["Reserve and request contact and history imports"]
    F --> G["Process webhooks and expose import status"]
```

This is the integration outline, not a single database transaction or a package-provided HTTP workflow.
Request acceptance and later import completion are separate events.

## External Configuration and Browser Handoff

Configure the Meta app and Embedded Signup configuration for WhatsApp Business App onboarding.
Configure the allowed browser origin, any redirect URI, and the public webhook callback with matching verification-token and app-secret settings.
Enable the relevant webhook fields: `messages`, `smb_message_echoes`, `smb_app_state_sync`, and `history`.
A successful WABA `/subscribed_apps` call does not configure those app-level field subscriptions.

The browser must collect both the OAuth authorization code and the `WA_EMBEDDED_SIGNUP` finish event.
They arrive through independent browser channels; neither result alone completes backend onboarding.
Validate the message origin and event shape, preserve the returned `phone_number_id` when present, and send both results with the local session state to the authenticated backend.
Exchange the code only on the backend using the configured app ID and secret.

The package does not provide a JavaScript SDK wrapper, an authentication system, or signup HTTP routes.
Choose those in the application and keep the correlation and authorization checks there.

## Graph API Helpers

These functions live in [`wa_agents.io_functions`](../wa_agents/io_functions.py).
Each listed asynchronous helper has a synchronous equivalent without the `async_` prefix.

- `async_exchange_code_for_business_token(code, app_id, app_secret, redirect_uri=None)` calls `GET /oauth/access_token` and returns the business token.
- `async_subscribe_to_waba(waba_id, business_token)` calls `POST /<WABA_ID>/subscribed_apps` and requires Meta to confirm success.
- `async_is_app_subscribed_to_waba(waba_id, business_token, app_id)` checks `GET /<WABA_ID>/subscribed_apps` for that app.
- `async_unsubscribe_from_waba(waba_id, business_token)` calls `DELETE /<WABA_ID>/subscribed_apps`.
- `async_list_phone_numbers_for_waba(waba_id, business_token)` calls `GET /<WABA_ID>/phone_numbers` and requests the fields in `WABA_PHONE_NUMBER_FIELDS`, including `platform_type` and `is_on_biz_app`.
- `async_request_app_data_sync(phone_number_id, business_token, sync_type)` calls `POST /<PHONE_NUMBER_ID>/smb_app_data` and returns a `request_id`.

For app-data synchronization, `sync_type` is `smb_app_state_sync` or `history`.
The helper supplies `messaging_product = "whatsapp"`.
Graph-level failures raise `MetaGraphError`; applications must also handle transport failures.
The installed package's `META_GRAPH_API_URL` determines the Graph API version.

These helpers do not call `POST /<PHONE_NUMBER_ID>/register`.
WABA app subscription and phone-number registration are different operations; do not substitute one for the other in the standalone Cloud API setup.
This statement describes package behavior, not operations Meta may perform internally during Embedded Signup.

## Persist Signup and Resolve the Phone

The connection-taking functions in [`wa_agents.supabase`](../wa_agents/supabase.py) execute packaged SQL on the caller's connection.
They do not open a separate connection or commit or roll back the caller's transaction.
This allows provider writes and application-owned assignments to share a transaction in the project's one database.

Use the following groups:

- `async_create_signup_session()` and `async_get_signup_session()` create and retrieve the local session.
- `async_update_signup_session_success()` and `async_update_signup_session_failure()` record its result.
- `async_upsert_waba()` persists the WABA and encrypted business token; `async_get_waba_token()` reads the token using the supplied `secret_key`.
- `async_upsert_phone_number()` persists discovered phone metadata and returns `None` for an existing registration with a conflicting WABA or display number.
- `async_list_wabas()` reads WABAs associated with completed signup sessions for an application business identifier.

The `id_biz` and `id_user` parameters are application identifiers stored in the session's generic `application_data`.
They do not introduce foreign keys to a particular application's business/user tables.
The caller must verify authenticated ownership, exact state, pending status, and expiry before exchanging a code or assigning a phone.
Pass sanitized audit payloads: the persistence helpers do not automatically remove authorization codes from caller-supplied JSON.

Discovering a WABA does not authorize every sibling phone for a local assignment or an import.
Prefer the exact finish-event phone ID and verify that the discovered record has `is_on_biz_app = true` and `platform_type = "CLOUD_API"`.
If the phone ID is absent, resolve it automatically only when there is one eligible candidate; otherwise obtain an explicit selection.
Activate the verified provider registration using the existing phone-activation mechanism described in the [README](../README.md), and persist the application's assignment according to its own authorization rules.
Local assignment, provider activation, WABA subscription, and initial imports are separate pieces of state.

## Request Initial Imports Once

Treat each phone's contact import and history import as separate initial operations.
Request them promptly during onboarding within Meta's applicable eligibility window, and consult the current Meta documentation before changing request timing or retry policy.

For each selected phone and sync type:

1. Call `async_reserve_app_data_sync(conn, phone_number, sync_type)` with the internal `api_phone_numbers.id`.
2. If it returns no row, a reservation already exists; do not make another Graph request automatically.
3. Commit the reservation before the external request so concurrent onboarding attempts see it.
4. Call `async_request_app_data_sync()` with the Meta phone-number ID and business token.
5. Record acceptance with `async_accept_app_data_sync()` or a Graph failure with `async_fail_app_data_sync()`, then commit.

The database enforces uniqueness on `(phone_number, sync_type)` in `api_embedded_signup_syncs`.
The reservation is stored as `requesting`, acceptance as `accepted`, and a recorded request failure as `failed`.
A crash or unhandled transport error can leave a reservation at `requesting`; investigate before retrying because the external request may already have been accepted.

The normal lifecycle is:
```mermaid
stateDiagram-v2
    [*] --> requesting: Reserve import
    requesting --> accepted: Graph returns request_id
    requesting --> failed: Record request failure
    accepted --> receiving: History chunk arrives
    accepted --> completed: Completion rule fires
    receiving --> completed: Completion rule fires
    accepted --> declined: History error arrives
    receiving --> declined: History error arrives
```

This diagram summarizes the usual request-first path.
Webhook processing is idempotent and can continue after the displayed status becomes `completed`.

## Ingest Webhooks Without Replaying Old Conversations

The listener checks the request signature against the addressed app's secret, persists the raw JSON payload, and validates its typed shape before normalization.
A typed-payload validation failure is audited and returns HTTP 200 with an error body; monitor validation failures rather than treating every HTTP 200 as successful ingestion.
Other processing failures can return HTTP 500.

The queue distinguishes four paths:

- `messages`: persist current messages/statuses and enqueue eligible messages for active phone registrations.
- `smb_message_echoes`: persist Business App messages as echoes and enqueue eligible messages; handlers must recognize echoes and avoid replying to their own human operator.
- `smb_app_state_sync`: reconcile app contacts by event timestamp without enqueueing a chatbot message.
- `history`: persist chunks and historical messages idempotently without putting them on the live reply queue.

The app-contact relation is separate from the remote contact identity and message history.
A contact-removal event updates address-book membership rather than deleting the conversation identity.
History imports deduplicate Meta message IDs, preserve chunk metadata and snapshot delivery state, and accept later media-detail updates.
Empty history chunks are valid inputs.
`account_update` is accepted by the model but currently skipped by queue normalization; `flows` events have their own audit path.

## Interpret Completion Carefully

Keep these milestones separate in the application UI:

- Signup session completed: the application has processed the browser handoff.
- WABA subscribed: Meta confirmed app subscription, not every required webhook field.
- Phone assigned and active: local authorization and provider activation succeeded.
- Import accepted: Graph returned a request ID, not the imported data.
- Import completed: the package's current webhook-based completion rule fired.

Contact synchronization is marked `completed` after a successfully persisted contact batch.
There is no aggregate snapshot-progress field in the supported contact payload, so this does not prove that no more batches will arrive.
History synchronization is marked `completed` when any processed chunk reports `progress = 100`; later phases remain valid and continue to be persisted.
History error payloads are recorded as `declined`.
Neither a short contact batch nor a completed history phase establishes a total record limit or the end of all webhook delivery.

## Verify the Integration

Verify the browser handoff, subscription, exact phone assignment, and both sync request IDs separately.
Then confirm that signed contact/history webhooks update storage without adding old messages to the live chatbot queue.
Finally, send a new message and check the listener-to-worker path and echo handling.
A successful Meta dialog or a `request_id` alone does not establish that the integration is healthy.

If the project uses WhatsApp Flows, the listener also needs the shared `ENCRYPTION_KEY` to persist final Flow replies before enqueueing them.
See the [Flow setup guide](flow_setup.md) for that additional completion check.

## Source Map

- [Graph helpers](../wa_agents/io_functions.py): code exchange, subscriptions, phone discovery, and import requests.
- [Persistence functions](../wa_agents/supabase.py): caller-owned transactions and encrypted token access.
- [Listener](../wa_agents/api_listener.py): signature verification, audit entry, and HTTP responses.
- [Payload models](../wa_agents/io_models.py): typed contact, history, and live-message shapes.
- [Database queue](../wa_agents/database_queue.py): normalization and live-versus-history routing.
- [Schema](../wa_agents/sql/abc_DDL.sql): shared provider records and synchronization state.

For external configuration and current platform limits, consult Meta's [Coexistence onboarding documentation](https://developers.facebook.com/docs/whatsapp/embedded-signup/custom-flows/onboarding-business-app-users/).
