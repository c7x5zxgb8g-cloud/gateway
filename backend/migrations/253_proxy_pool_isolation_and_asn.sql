ALTER TABLE proxies
  ADD COLUMN IF NOT EXISTS asn VARCHAR(32),
  ADD COLUMN IF NOT EXISTS subnet_cidr VARCHAR(64),
  ADD COLUMN IF NOT EXISTS pool_role VARCHAR(20) NOT NULL DEFAULT 'active',
  ADD COLUMN IF NOT EXISTS max_accounts INT NOT NULL DEFAULT 1,
  ADD COLUMN IF NOT EXISTS quarantined_until TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS quarantine_reason TEXT;

CREATE INDEX IF NOT EXISTS idx_proxies_asn_subnet ON proxies (asn, subnet_cidr) WHERE deleted_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_proxies_pool_role ON proxies (pool_role, status) WHERE deleted_at IS NULL;
