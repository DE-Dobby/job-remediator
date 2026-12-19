-- The wrapper reserves an attempt before starting the client driver.
ALTER TABLE attempt ADD COLUMN IF NOT EXISTS verification jsonb;
-- Two scheduled inputs must never reserve the same table, even before either writes.
CREATE UNIQUE INDEX IF NOT EXISTS one_verified_input_per_table
    ON attempt ((verification->'contract'->>'table_uuid'))
    WHERE try_number = 1 AND verification IS NOT NULL;
