-- V084 copied these names into app.account_names, which every account surface reads.
-- Undo handles audit rows from before that: see AccountSettingsRepo.undo_event.
ALTER TABLE app.account_settings DROP COLUMN IF EXISTS display_name;
