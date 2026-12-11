ALTER TABLE accounts ADD COLUMN IF NOT EXISTS oauth_expires_at TIMESTAMPTZ;
UPDATE accounts
SET oauth_expires_at = to_timestamp((credentials->>'expires_at')::double precision)
WHERE type = 'oauth' AND oauth_expires_at IS NULL
  AND (credentials->>'expires_at') ~ '^[0-9]+(\.[0-9]+)?$';
