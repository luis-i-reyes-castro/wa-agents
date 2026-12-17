-- PARAMS:
  -- waba_id : Meta WhatsApp Business Account ID
  -- flow_id : Meta Flow ID

-- Read the webhook audit even if normalization failed or Flow event rows were deleted.
SELECT
  pay.id          AS payload_id,
  pay.received_at AS received_at,
  event.data      AS event_data
FROM
  wa_agents.api_inbound_payloads AS pay
CROSS JOIN LATERAL
  jsonb_path_query(
    pay.data_raw,
    '$.entry[*] ? (@.id == $waba)
      .changes[*] ? (@.field == "flows")
      .value ? (@.event == "ENDPOINT_AVAILABILITY" && @.flow_id == $flow)',
    jsonb_build_object( 'waba', @waba_id::TEXT, 'flow', @flow_id::TEXT)
  ) WITH ORDINALITY AS event( data, position)
ORDER BY
  pay.received_at DESC,
  pay.id          DESC,
  event.position  DESC
LIMIT 1;
