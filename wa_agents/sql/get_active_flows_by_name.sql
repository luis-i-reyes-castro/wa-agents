-- PARAMS:
  -- waba_id   : NumericID
  -- flow_name : Meta Flow name

SELECT
  flow.*
FROM
  wa_agents.api_businesses           AS bus
JOIN
  wa_agents.api_flow_encryption_keys AS fw   ON bus.id = fw.business
JOIN
  wa_agents.api_flows                AS flow ON fw.id = flow.flow_waba
WHERE
  ( bus.waba_id    = @waba_id   ) AND
  ( flow.flow_name = @flow_name ) AND
  ( flow.is_active              );
