-- Close open cases, reset burst scores, and optionally close Flow sessions.
--
-- Replace the contact placeholder and set BUSINESS_DISPLAY_PHONE_NUMBER to one
-- business display phone number or `all` before running this script manually in
-- the Supabase SQL editor. The contact identifier matches wa_id or user_id.
--
-- Only open case manifests are changed: is_open becomes FALSE and updated_at
-- is refreshed. Open case-handler notifications for those cases are marked
-- resolved, with no inbound reply attached. Case history, messages, contexts,
-- profiles, routes, and leases are preserved. Already closed
-- cases and their resolved notifications are left unchanged.
-- v_close_flow_sessions defaults to TRUE: all created, sent, and active Flow
-- sessions for matching contacts become superseded, including sessions belonging
-- to already closed cases. This unblocks new messages without recording a false
-- completion. Set FALSE to preserve Flow sessions. No data is deleted.
-- Existing burst scores are set to zero even if no case is open. Burst-score
-- history and last-message references are preserved. Requires UPDATE, not DELETE.
-- Run while case-handler processing for the contact is idle so an in-flight
-- handler cannot overwrite the manual closure.

DO $$
DECLARE
  v_business_display_phone_number wa_agents.T_NO_WS_STR := '<BUSINESS_DISPLAY_PHONE_NUMBER>';
  v_contact_identifier            wa_agents.T_NO_WS_STR := '<WA_ID_OR_USER_ID>';
  v_close_flow_sessions           BOOLEAN := TRUE;
  v_contacts                      BIGINT[];
  v_matching_contacts             BIGINT;
  v_closed_cases                  BIGINT;
  v_resolved_notifications        BIGINT;
  v_closed_flow_sessions          BIGINT := 0;
  v_reset_burst_scores            BIGINT;
BEGIN
  
  SELECT
    array_agg(contact.id ORDER BY contact.id),
    count(*)
  INTO
    v_contacts,
    v_matching_contacts
  FROM
    wa_agents.api_businesses    AS business
  JOIN
    wa_agents.api_phone_numbers AS phone_number ON business.id = phone_number.business
  JOIN
    wa_agents.api_contacts      AS contact      ON phone_number.id = contact.phone_number
  WHERE
    (
      ( v_business_display_phone_number   = 'all'                           ) OR
      ( phone_number.display_phone_number = v_business_display_phone_number )
    )
    AND
    (
      ( contact.wa_id   = v_contact_identifier ) OR
      ( contact.user_id = v_contact_identifier )
    );
  
  IF v_matching_contacts = 0 THEN
    RAISE EXCEPTION 'Expected to find at least one contact, found none';
  END IF;
  
  IF
    ( v_business_display_phone_number <> 'all' ) AND
    ( v_matching_contacts             <> 1     )
  THEN
    RAISE EXCEPTION
      'Expected to find one contact, found %',
      v_matching_contacts;
  END IF;

  UPDATE wa_agents.case_handler_notifications AS ntf
  SET
    resolved_at = now()
  WHERE
    ( ntf.resolved_at IS NULL ) AND
    EXISTS (
      SELECT 1
      FROM wa_agents.case_handler_case_manifests AS manifest
      WHERE
        ( manifest.id      = ntf.case_manifest ) AND
        ( manifest.contact = ANY(v_contacts)   ) AND
        manifest.is_open
    );

  GET DIAGNOSTICS v_resolved_notifications = ROW_COUNT;

  UPDATE wa_agents.case_handler_case_manifests
  SET
    is_open    = FALSE,
    updated_at = now()
  WHERE
    ( contact = ANY(v_contacts) ) AND is_open;

  GET DIAGNOSTICS v_closed_cases = ROW_COUNT;

  IF v_close_flow_sessions THEN
    UPDATE wa_agents.api_flow_sessions
    SET
      updated_at     = now(),
      session_status = 'superseded'
    WHERE
      ( contact        = ANY(v_contacts)                       ) AND
      ( session_status IN ( 'created', 'sent', 'active' ) );

    GET DIAGNOSTICS v_closed_flow_sessions = ROW_COUNT;
  END IF;

  UPDATE wa_agents.case_handler_contact_burst_scores
  SET
    score      = 0,
    updated_at = now()
  WHERE
    ( contact = ANY(v_contacts) );

  GET DIAGNOSTICS v_reset_burst_scores = ROW_COUNT;

  RAISE NOTICE
    'Closed % case(s), resolved % notification(s), superseded % Flow session(s), '
    'reset % burst score(s) for % contact(s)',
    v_closed_cases, v_resolved_notifications, v_closed_flow_sessions,
    v_reset_burst_scores, v_matching_contacts;

END;
$$;
