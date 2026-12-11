CREATE TABLE IF NOT EXISTS account_model_cooldowns (
  account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  bucket_key VARCHAR(128) NOT NULL,
  cooldown_until TIMESTAMPTZ NOT NULL,
  reason VARCHAR(64) NOT NULL DEFAULT '',
  is_hard BOOLEAN NOT NULL DEFAULT FALSE,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (account_id, bucket_key)
);
CREATE INDEX IF NOT EXISTS idx_account_model_cooldowns_until ON account_model_cooldowns (cooldown_until);

CREATE TABLE IF NOT EXISTS account_quota_windows (
  account_id BIGINT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
  bucket_key VARCHAR(128) NOT NULL,
  window_type VARCHAR(16) NOT NULL, -- '5h' | 'weekly'
  remaining_fraction DOUBLE PRECISION,
  reset_at TIMESTAMPTZ,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  PRIMARY KEY (account_id, bucket_key, window_type)
);
CREATE INDEX IF NOT EXISTS idx_account_quota_windows_reset ON account_quota_windows (bucket_key, window_type, reset_at);
