-- PARAMS:
  -- flow                 : api_flows.id
  -- business             : api_phone_numbers.id
  -- contact              : api_contacts.id
  -- case_handler_message : case_handler_messages.id | null
  -- flow_token           : opaque session token
  -- flow_token_hash      : SHA-256 hex digest
  -- session_state        : JSON string | null
  -- secret_key           : ENCRYPTION_KEY

WITH CTE_superseded AS (
  UPDATE
    wa_agents.api_flow_sessions AS session
  SET
    updated_at     = now(),
    session_status = 'superseded'
  WHERE
    ( session.flow           = @flow                            ) AND
    ( session.contact        = @contact                         ) AND
    ( session.session_status IN ( 'created', 'sent', 'active' ) )
)
INSERT INTO wa_agents.api_flow_sessions (
  flow,
  phone_number,
  contact,
  case_handler_message,
  expires_at,
  flow_token_encrypted,
  flow_token_hash,
  session_state
)
VALUES (
  @flow,
  @business,
  @contact,
  @case_handler_message,
  now() + COALESCE(
    (
      SELECT
        cfg.flow_expiration
      FROM
        wa_agents.case_handler_configurations AS cfg
      JOIN
        wa_agents.api_flows                   AS flow
      ON
        cfg.handler_key = flow.handler_key
      WHERE
        ( flow.id = @flow )
    ),
    INTERVAL '24 hours'
  ),
  wa_agents.encrypt_text( @flow_token, @secret_key),
  @flow_token_hash,
  @session_state::JSONB
)
RETURNING *;
