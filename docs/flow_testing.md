# WhatsApp Flow Testing and Recovery

This document records the practical lessons from bringing an endpoint-backed
WhatsApp Flow from local code to a live, published Flow. For the request and
response sequence itself, see
[`whatsapp_flows_sequence.md`](whatsapp_flows_sequence.md).

## Persistent Configuration and Test State

Flow testing uses two categories of database records.

Persistent configuration:

- `wa_agents.api_businesses` and `wa_agents.api_phone_numbers`: configured
  WhatsApp businesses and phone numbers.
- `wa_agents.case_handler_routes`: phone-wide and contact-specific handler routing.
- `wa_agents.api_flow_encryption_keys`: the public key and encrypted private key used by
  a WABA.
- `wa_agents.api_flows`: Meta Flow IDs, handler keys, versions, endpoint URIs,
  and status.

Contact test state:

- contact profiles;
- inbound and outbound messages, statuses, media metadata, and queue rows;
- case-handler manifests, messages, state histories, contexts, and leases;
- Flow sessions and their session-bound data exchanges.

Routine testing should reset only the contact test state. Do not use
`.scripts/danger_zone/clean_slate.sql` for this: that script intentionally
truncates both categories, including the WABA key pair and Flow definitions.
Use [`reset_contact.sql`](../.scripts/danger_zone/reset_contact.sql) for one
contact, or
[`reset_phone_number.sql`](../.scripts/danger_zone/reset_phone_number.sql) for
every contact under one WhatsApp phone number.

Both scripts preserve businesses, phone numbers, contacts, synchronized
WhatsApp Business app contact metadata, routes, WABA keys, Flow definitions,
WABA-level health exchanges, and Flow webhook events. They delete only the
matching contacts' transient messaging and case-handler state.

The reset affects database state only. It does not delete messages from the
user's WhatsApp client or media bytes from external object storage.

## First-Time Setup Order

Use this order for a new endpoint-backed Flow:

1. Deploy the application and expose the Flow endpoint through the reverse
   proxy.
2. Provision the WABA key pair and phone number:

   ```bash
   python3 -m wa_agents.flows \
     --waba-id <WABA_ID> \
     --phone-number-id <PHONE_NUMBER_ID>
   ```

   Provisioning generates a key pair, stores the private key encrypted in
   `api_flow_encryption_keys`, uploads the public key to Meta, and verifies its
   signature status.
3. Create a new draft from the Flow JSON and publish it through the CLI:
    ```bash
    python3 -m wa_agents.flows \
      --waba-id <WABA_ID> \
      --flow-json path/to/flow.json \
      --flow-name customer_support_v2 \
      --flow-category CUSTOMER_SUPPORT \
      --endpoint-base-uri https://<WHATSAPP_HOST>/flows
    ```
    Supply the base URL without the WABA ID; the command appends the value of `--waba-id` and prints the complete URI before creating the draft.
    Use the deployed route's prefix if it differs from `/flows`; the resulting URL must match `flow_endpoint_path` (default `/flows/{waba_id}`).
    The WABA suffix is an application routing convention, not a Meta requirement.
    The name defaults to the filename stem and the category defaults to `OTHER`.
    This command uses `WA_TOKEN`; omitting `--phone-number-id` preserves the provisioned key pair.
    It creates a draft containing the JSON, checks Meta's validation errors, then requests publication.
    If publication fails, the CLI reports Meta's available health blockers and the draft ID.
    Run Flow Builder's endpoint health check, then retry the same draft with `python -m wa_agents.flows --waba-id <WABA_ID> --flow-id <DRAFT_ID>`.
    To provision keys in the same invocation as draft creation or a publication retry, repeat `--phone-number-id` for each registered number sharing the WABA key.
    Alternatively, create, configure, test, and publish the Flow manually in Flow Builder.
4. Record the published Meta Flow ID returned in the command's JSON output.
5. Register the published Flow in `api_flows`, including its stable
   application `flow_key`, `handler_key`, versions, endpoint URI, and
   `PUBLISHED` status.
6. Confirm that the business or contact route selects the registered handler.
7. Send a normal message to exercise Flow launch through the case handler.

Provisioning and Flow registration are separate operations. A successful
health check proves that Meta and the endpoint share a working key pair; it does
not register the Flow for application launch. Likewise, a
`FLOW_STATUS_CHANGE` webhook is currently an audit event and does not create or
update `api_flows` automatically.

## Flow Builder Validation Lessons

### Text inputs do not have a `sensitive` property

`TextInput` accepts supported properties such as `input-type`. Use
`"input-type": "password"` or `"passcode"` when the client should mask an
entry. The data exchanged with the endpoint is encrypted independently of the
input's display type.

### The routing model contains forward edges only

Declare the screens that may follow each screen. Do not add reverse edges for
the client's Back behavior. Returning the same screen with an error after a
`data_exchange` is also an endpoint response and does not require a self-edge.

For example:

```text
SERVICE_SELECTION
├── REWARDS_IDENTIFICATION → REWARDS_RESULT
└── CREDIT_IDENTIFICATION → CREDIT_OTP → CREDIT_RESULT
```

## Diagnosing Endpoint Failures by HTTP Response

The response format identifies which layer rejected the request:

- nginx HTML `403`: The request never reached FastAPI. Check the host nginx
  `location` rules and the installed/enabled configuration.
- nginx HTML `502`: nginx matched the route but could not reach the backend.
  Check container status, the published port, and the nginx upstream.
- Plain-text `404 Unknown WABA`: nginx and FastAPI routing work, but the WABA
  provisioning row is absent. Check `api_flow_encryption_keys` and reprovision
  it.
- Plain-text decryption error: A WABA row exists, but Meta's public key and the
  stored private key do not match, or the envelope is invalid. Reprovision the
  key pair and retry the health check.
- Encrypted HTTP `200`: The endpoint decrypted and processed the request.
  Confirm the recorded result in `api_flow_data_exchanges`.

A wrong or missing FastAPI route normally produces FastAPI's JSON `404`; it
does not produce nginx's HTML `403`.

## Reverse-Proxy Deployment Lesson

An exact nginx location such as `location = /my-bot` accepts only that app's webhook path.
It does not match `/flows/<WABA_ID>`.
The Flow endpoint needs its own narrowly scoped proxy rule and stays independent of the per-app callbacks.

The checked-in nginx file is not necessarily the active file. Verify the file
installed under `/etc/nginx/sites-available`, its symlink under
`/etc/nginx/sites-enabled`, and the output of `nginx -t`.

When a deployment changes the deployment script itself, pull that change before
starting the script or run the deployment again. A process that began from the
old script cannot be relied upon to execute newly added deployment steps.

## Why a Published Flow Can Still Fall Back to Buttons

The case handler launches a Flow only when `get_active_flow()` finds an active
definition for the WABA and application `flow_key`. A Flow can exist and be
published in Meta while that database row is absent. In that case, Flow launch
returns false and the chatbot deliberately uses its existing button-message
fallback.

Confirm all of the following:

- the WABA ID matches the receiving business;
- the Flow ID is the published Meta ID;
- the application `flow_key` matches the handler constant;
- `handler_key` resolves to the intended case handler;
- `flow_status` is `PUBLISHED`;
- `is_active` is true.

## Recovery After a Full Clean Slate

`clean_slate.sql` removes the WABA's private key and Flow definitions. Seeding
businesses and handler routes does not recreate either one. Recovery is:

1. Seed the WhatsApp businesses and business-wide routes.
2. Re-run WABA provisioning to generate, store, upload, and verify a new key
   pair.
3. Re-register every published Flow definition.
4. Run Flow Builder's health check again.
5. Confirm a `ping` exchange completed with HTTP 200 and no error.
6. Send a normal message and confirm that the case handler launches the Flow
   rather than its fallback.

The public-key indicator in Flow Builder may remain green after the database
private key has been deleted because Meta still has the old public key. Only a
successful health check proves that Meta's current public key matches the
private key available to the endpoint.

## Flow Lifecycle Webhooks

Webhook changes with `field: "flows"` are accepted as
`WhatsApp_IB_FlowEvent`. Known examples include `FLOW_STATUS_CHANGE` and
`ENDPOINT_AVAILABILITY`. Event-specific fields are preserved and the event is
stored in `api_flow_events`.

These events are operational audit data. They currently do not provision keys,
register definitions, update Flow status, or repair endpoint availability.
