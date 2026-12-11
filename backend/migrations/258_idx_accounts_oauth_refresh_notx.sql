CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_oauth_refresh_due
  ON accounts (platform, oauth_expires_at)
  WHERE deleted_at IS NULL AND status = 'active' AND type = 'oauth';
