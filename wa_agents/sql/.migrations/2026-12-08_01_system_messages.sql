-- MIGRATION EXECUTED SUCCESSFULLY: YES

-- Apply and commit before deploying code that persists system notifications.
ALTER TYPE wa_agents.T_WHATSAPP_MESSAGE
  ADD VALUE IF NOT EXISTS 'system';
