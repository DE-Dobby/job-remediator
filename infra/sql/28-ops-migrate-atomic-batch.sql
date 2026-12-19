-- Optional bounded example sink. One immutable result per logical business key.
CREATE TABLE IF NOT EXISTS jr_atomic_batch (
    business_key text PRIMARY KEY,
    input_version text NOT NULL,
    request_id text UNIQUE NOT NULL,
    records jsonb NOT NULL CHECK (jsonb_array_length(records) > 0)
);
