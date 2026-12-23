-- PARAMS: Bound transaction-local settings populated by run_maintenance_script:
--   wa_agents.admin_business_phone : NO_WS_str, display number or 'all'
--   wa_agents.admin_contact        : NO_WS_str, or '' for a whole-phone reset
--   wa_agents.admin_active_only    : boolean text, TRUE for a whole-phone reset
-- Run in the same transaction as the maintenance script.

DO $$
DECLARE
  v_business_phone_number TEXT := current_setting('wa_agents.admin_business_phone');
  v_contact_identifier    TEXT := current_setting('wa_agents.admin_contact');
  v_active_only        BOOLEAN := current_setting('wa_agents.admin_active_only')::BOOLEAN;
BEGIN
  -- Queue claims lock these same registration rows with SKIP LOCKED. Hold them
  -- until commit so no new worker can start between the lease check and cleanup.
  PERFORM phone.id
  FROM
    wa_agents.api_phone_numbers AS phone
  WHERE
    (
      ( v_business_phone_number    = 'all'                   ) OR
      ( phone.display_phone_number = v_business_phone_number )
    ) AND
    (
      ( NOT v_active_only                    ) OR
      ( phone.registration_status = 'active' )
    )
  ORDER BY
    phone.id
  FOR UPDATE;

  IF EXISTS (
    SELECT
      1
    FROM
      wa_agents.api_phone_numbers           AS phone
    JOIN
      wa_agents.api_contacts                AS contact ON phone.id   = contact.phone_number
    JOIN
      wa_agents.case_handler_contact_leases AS lease   ON contact.id = lease.contact
    WHERE
      (
        ( v_business_phone_number    = 'all'                   ) OR
        ( phone.display_phone_number = v_business_phone_number )
      ) AND
      (
        ( NOT v_active_only                    ) OR
        ( phone.registration_status = 'active' )
      ) AND
      (
        ( v_contact_identifier = ''             ) OR
        ( contact.wa_id   = v_contact_identifier ) OR
        ( contact.user_id = v_contact_identifier )
      ) AND
      ( lease.expires_at > now() )
  ) THEN
    RAISE EXCEPTION 'A matching contact has an active worker lease; retry when idle';
  END IF;
END;
$$;
