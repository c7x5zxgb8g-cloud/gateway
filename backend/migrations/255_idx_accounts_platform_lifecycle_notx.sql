CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_platform_lifecycle
  ON accounts (platform, lifecycle_state, schedulable)
  WHERE deleted_at IS NULL;
