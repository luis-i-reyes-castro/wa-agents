-- PARAMS:
  -- display_phone_number : NumericID

SELECT
  bus.waba_id,
  num.phone_number_id
FROM
  wa_agents.api_businesses    AS bus
JOIN
  wa_agents.api_phone_numbers AS num ON bus.id = num.business
WHERE
  ( num.display_phone_number = @display_phone_number ) AND
  ( num.registration_status  = 'active'              );
