-- Advice for a human on an escalated or unknown failure (remediator/advice.py). Run
-- after 11-ops-migrate-judge-queue.sql; safe to run again.
--
-- {"model": ..., "text": ..., "sent": {what was sent}}. A suggestion only: nothing
-- reads it to decide. NULL when advice is off or the endpoint gave none.
ALTER TABLE decision ADD COLUMN IF NOT EXISTS advice jsonb;
