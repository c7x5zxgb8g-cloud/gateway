//go:build unit

package repository

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
	"testing"
	"time"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func standbyProxyRowColumns() []string {
	return []string{
		"id", "created_at", "updated_at", "name", "protocol", "host", "port",
		"username", "password", "status",
		"expires_at", "fallback_mode", "backup_proxy_id", "expiry_warn_days",
		"asn", "subnet_cidr", "pool_role",
		"max_accounts", "quarantined_until", "quarantine_reason",
	}
}

func TestProxyPoolIsolationMigration(t *testing.T) {
	const filename = "253_proxy_pool_isolation_and_asn.sql"
	raw, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	content := string(raw)
	nonTx, err := validateMigrationExecutionMode(filename, content)
	require.NoError(t, err)
	require.False(t, nonTx, "normal *.sql migration must run transactionally without CONCURRENTLY")
	require.NotContains(t, strings.ToUpper(content), "CONCURRENTLY")

	normalized := strings.Join(strings.Fields(content), " ")
	for _, want := range []string{
		"ADD COLUMN IF NOT EXISTS asn VARCHAR(32)",
		"ADD COLUMN IF NOT EXISTS subnet_cidr VARCHAR(64)",
		"ADD COLUMN IF NOT EXISTS pool_role VARCHAR(20) NOT NULL DEFAULT 'active'",
		"ADD COLUMN IF NOT EXISTS max_accounts INT NOT NULL DEFAULT 1",
		"ADD COLUMN IF NOT EXISTS quarantined_until TIMESTAMPTZ",
		"ADD COLUMN IF NOT EXISTS quarantine_reason TEXT",
		"CREATE INDEX IF NOT EXISTS idx_proxies_asn_subnet ON proxies (asn, subnet_cidr) WHERE deleted_at IS NULL",
		"CREATE INDEX IF NOT EXISTS idx_proxies_pool_role ON proxies (pool_role, status) WHERE deleted_at IS NULL",
	} {
		require.Contains(t, normalized, want)
	}
}

func TestProxyEntityMappingDefaultsAndNewColumns(t *testing.T) {
	now := time.Now().UTC()
	asn := "AS15169"
	subnet := "203.0.113.0/24"
	reason := "flagged-by-upstream"
	until := now.Add(24 * time.Hour)

	mapped := proxyEntityToService(&dbent.Proxy{
		ID:               10,
		Name:             "static-res-01",
		Protocol:         "socks5",
		Host:             "203.0.113.10",
		Port:             1080,
		Status:           service.StatusActive,
		Asn:              &asn,
		SubnetCidr:       &subnet,
		PoolRole:         service.ProxyPoolRoleQuarantined,
		MaxAccounts:      2,
		QuarantinedUntil: &until,
		QuarantineReason: &reason,
	})
	require.NotNil(t, mapped)
	require.Equal(t, asn, mapped.ASN)
	require.Equal(t, subnet, mapped.SubnetCIDR)
	require.Equal(t, service.ProxyPoolRoleQuarantined, mapped.PoolRole)
	require.Equal(t, 2, mapped.MaxAccounts)
	require.NotNil(t, mapped.QuarantinedUntil)
	require.Equal(t, until, *mapped.QuarantinedUntil)
	require.Equal(t, reason, mapped.QuarantineReason)
	require.True(t, mapped.IsQuarantined(now))

	defaulted := proxyEntityToService(&dbent.Proxy{
		ID:          11,
		Status:      service.StatusActive,
		PoolRole:    "",
		MaxAccounts: 0,
	})
	require.Equal(t, service.ProxyPoolRoleActive, defaulted.PoolRole)
	require.Equal(t, 1, defaulted.MaxAccounts)
	require.False(t, defaulted.IsQuarantined(now))
}

func TestProxyEnsureCapacity(t *testing.T) {
	t.Run("allows binding when bound count is below max_accounts", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		mock.ExpectQuery(`(?s)SELECT status, pool_role, max_accounts, expires_at, quarantined_until.*FROM proxies.*FOR UPDATE`).
			WithArgs(int64(7)).
			WillReturnRows(sqlmock.NewRows([]string{"status", "pool_role", "max_accounts", "expires_at", "quarantined_until"}).
				AddRow(service.StatusActive, service.ProxyPoolRoleActive, 1, nil, nil))
		mock.ExpectQuery(`(?s)SELECT COUNT\(\*\).*FROM accounts.*WHERE proxy_id = \$1.*AND deleted_at IS NULL`).
			WithArgs(int64(7), int64(0)).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(0)))

		repo := newProxyRepositoryWithSQL(client, db)
		require.NoError(t, repo.EnsureProxyCapacity(context.Background(), 7, 0))
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects binding when 1:1 capacity is already full", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		mock.ExpectQuery(`(?s)SELECT status, pool_role, max_accounts, expires_at, quarantined_until.*FROM proxies.*FOR UPDATE`).
			WithArgs(int64(7)).
			WillReturnRows(sqlmock.NewRows([]string{"status", "pool_role", "max_accounts", "expires_at", "quarantined_until"}).
				AddRow(service.StatusActive, service.ProxyPoolRoleActive, 1, nil, nil))
		mock.ExpectQuery(`(?s)SELECT COUNT\(\*\).*FROM accounts.*WHERE proxy_id = \$1.*AND deleted_at IS NULL`).
			WithArgs(int64(7), int64(99)).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(int64(1)))

		repo := newProxyRepositoryWithSQL(client, db)
		err = repo.EnsureProxyCapacity(context.Background(), 7, 99)
		require.ErrorIs(t, err, service.ErrProxyAccountCapacityExceeded)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("rejects quarantined proxy as unavailable", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		mock.ExpectQuery(`(?s)SELECT status, pool_role, max_accounts, expires_at, quarantined_until.*FROM proxies.*FOR UPDATE`).
			WithArgs(int64(8)).
			WillReturnRows(sqlmock.NewRows([]string{"status", "pool_role", "max_accounts", "expires_at", "quarantined_until"}).
				AddRow(service.StatusActive, service.ProxyPoolRoleQuarantined, 1, nil, nil))

		repo := newProxyRepositoryWithSQL(client, db)
		err = repo.EnsureProxyCapacity(context.Background(), 8, 0)
		require.ErrorIs(t, err, service.ErrProxyRequiredOrUnavailable)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("returns ErrProxyNotFound when proxy does not exist", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		mock.ExpectQuery(`(?s)SELECT status, pool_role, max_accounts, expires_at, quarantined_until.*FROM proxies.*FOR UPDATE`).
			WithArgs(int64(404)).
			WillReturnError(sql.ErrNoRows)

		repo := newProxyRepositoryWithSQL(client, db)
		err = repo.EnsureProxyCapacity(context.Background(), 404, 0)
		require.ErrorIs(t, err, service.ErrProxyNotFound)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestProxyClaimStandbyClean(t *testing.T) {
	t.Run("atomically claims standby_clean proxy with FOR UPDATE SKIP LOCKED and transitions to active", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		now := time.Now().UTC()
		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT .* FROM proxies.*WHERE pool_role = \$1.*AND status = \$2.*AND deleted_at IS NULL.*AND id NOT IN \(SELECT DISTINCT proxy_id FROM accounts WHERE proxy_id IS NOT NULL\).*FOR UPDATE SKIP LOCKED`).
			WithArgs(service.ProxyPoolRoleStandbyClean, service.StatusActive, sqlmock.AnyArg(), "us-west", "%us-west%").
			WillReturnRows(sqlmock.NewRows(standbyProxyRowColumns()).AddRow(
				int64(55), now, now, "us-west-clean-01", "socks5", "198.51.100.55", 1080,
				"", "", service.StatusActive,
				nil, service.FallbackModeNone, nil, 7,
				"AS7018", "198.51.100.0/24", service.ProxyPoolRoleStandbyClean,
				1, nil, "",
			))
		mock.ExpectExec(`(?s)UPDATE proxies\s+SET pool_role = \$1, updated_at = NOW\(\)\s+WHERE id = \$2 AND pool_role = \$3 AND deleted_at IS NULL`).
			WithArgs(service.ProxyPoolRoleActive, int64(55), service.ProxyPoolRoleStandbyClean).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		repo := newProxyRepositoryWithSQL(client, db)
		claimed, err := repo.ClaimStandbyCleanProxy(context.Background(), "us-west", 101)
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, int64(55), claimed.ID)
		require.Equal(t, service.ProxyPoolRoleActive, claimed.PoolRole)
		require.Equal(t, "AS7018", claimed.ASN)
		require.Equal(t, "198.51.100.0/24", claimed.SubnetCIDR)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("returns ErrProxyRequiredOrUnavailable and rolls back when standby pool is empty", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT .* FROM proxies.*WHERE pool_role = \$1.*FOR UPDATE SKIP LOCKED`).
			WithArgs(service.ProxyPoolRoleStandbyClean, service.StatusActive, sqlmock.AnyArg(), "", "").
			WillReturnRows(sqlmock.NewRows(standbyProxyRowColumns()))
		mock.ExpectRollback()

		repo := newProxyRepositoryWithSQL(client, db)
		claimed, err := repo.ClaimStandbyCleanProxy(context.Background(), "", 101)
		require.ErrorIs(t, err, service.ErrProxyRequiredOrUnavailable)
		require.Nil(t, claimed)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestProxySweepExpiredStrictPlatformIsolation(t *testing.T) {
	t.Run("antigravity account on direct-fallback expired proxy claims standby_clean instead of direct", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		now := time.Now().UTC()
		expiredAt := now.Add(-time.Hour)

		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."deleted_at" IS NULL`).
			WillReturnRows(sqlmock.NewRows(proxyColumns()).AddRow(
				int64(10), now, now, nil, "ag-old", "socks5", "203.0.113.10", 1080,
				nil, nil, service.StatusActive, expiredAt, service.FallbackModeDirect, nil, 7,
				nil, nil, service.ProxyPoolRoleActive, 1, nil, nil,
			))

		mock.ExpectBegin()
		mock.ExpectExec(`(?s)UPDATE proxies SET status=\$1, updated_at=NOW\(\).*WHERE id=\$2`).
			WithArgs(service.StatusExpired, int64(10), service.StatusActive, now, &expiredAt, service.FallbackModeDirect, (*int64)(nil)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`(?s)SELECT id, platform, type.*FROM accounts.*WHERE proxy_id = \$1 AND deleted_at IS NULL.*FOR UPDATE`).
			WithArgs(int64(10)).
			WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "type"}).
				AddRow(int64(301), service.PlatformAntigravity, service.AccountTypeOAuth))
		mock.ExpectQuery(`(?s)SELECT .* FROM proxies.*WHERE pool_role = \$1.*FOR UPDATE SKIP LOCKED`).
			WithArgs(service.ProxyPoolRoleStandbyClean, service.StatusActive, now, "", "").
			WillReturnRows(sqlmock.NewRows(standbyProxyRowColumns()).AddRow(
				int64(77), now, now, "clean-standby-77", "socks5", "198.51.100.77", 1080,
				"", "", service.StatusActive,
				nil, service.FallbackModeNone, nil, 7,
				"AS7018", "198.51.100.0/24", service.ProxyPoolRoleStandbyClean,
				1, nil, "",
			))
		mock.ExpectExec(`(?s)UPDATE proxies\s+SET pool_role = \$1, updated_at = NOW\(\)\s+WHERE id = \$2 AND pool_role = \$3 AND deleted_at IS NULL`).
			WithArgs(service.ProxyPoolRoleActive, int64(77), service.ProxyPoolRoleStandbyClean).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`(?s)UPDATE accounts\s+SET proxy_id = \$1,\s+proxy_fallback_origin_id = COALESCE\(proxy_fallback_origin_id, \$2\).*WHERE id = \$3 AND proxy_id = \$2 AND deleted_at IS NULL\s+RETURNING id`).
			WithArgs(int64(77), int64(10), int64(301)).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(301)))
		mock.ExpectCommit()
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox (event_type, account_id, group_id, payload)")).
			WithArgs(service.SchedulerOutboxEventAccountBulkChanged, nil, nil, accountIDsPayloadMatcher{want: []int64{301}}).
			WillReturnResult(sqlmock.NewResult(1, 1))

		repo := newProxyRepositoryWithSQL(client, db)
		changed, err := repo.SweepExpiredProxies(context.Background(), now)
		require.NoError(t, err)
		require.Equal(t, int64(1), changed)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("gemini oauth account marks proxy_down when shared backup ineligible and no standby_clean available", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		now := time.Now().UTC()
		expiredAt := now.Add(-time.Hour)
		futureAt := now.Add(24 * time.Hour)
		backupID := int64(20)

		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."deleted_at" IS NULL`).
			WillReturnRows(sqlmock.NewRows(proxyColumns()).
				AddRow(
					int64(10), now, now, nil, "gemini-old", "socks5", "203.0.113.10", 1080,
					nil, nil, service.StatusActive, expiredAt, service.FallbackModeProxy, backupID, 7,
					nil, nil, service.ProxyPoolRoleActive, 1, nil, nil,
				).
				AddRow(
					int64(20), now, now, nil, "shared-backup", "socks5", "203.0.113.20", 1080,
					nil, nil, service.StatusActive, futureAt, service.FallbackModeNone, nil, 7,
					nil, nil, service.ProxyPoolRoleActive, 1, nil, nil,
				))

		mock.ExpectBegin()
		mock.ExpectExec(`(?s)UPDATE proxies SET status=\$1, updated_at=NOW\(\).*WHERE id=\$2`).
			WithArgs(service.StatusExpired, int64(10), service.StatusActive, now, &expiredAt, service.FallbackModeProxy, &backupID).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`(?s)SELECT id, platform, type.*FROM accounts.*WHERE proxy_id = \$1 AND deleted_at IS NULL.*FOR UPDATE`).
			WithArgs(int64(10)).
			WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "type"}).
				AddRow(int64(401), service.PlatformGemini, service.AccountTypeOAuth))
		// Configured backup 20 is active (not unused standby_clean) -> rejected
		mock.ExpectQuery(`(?s)SELECT .* FROM proxies.*WHERE id = \$1.*AND pool_role = \$2.*FOR UPDATE SKIP LOCKED`).
			WithArgs(int64(20), service.ProxyPoolRoleStandbyClean, service.StatusActive, now).
			WillReturnRows(sqlmock.NewRows(standbyProxyRowColumns()))
		// Pool also has no standby_clean proxy -> rejected
		mock.ExpectQuery(`(?s)SELECT .* FROM proxies.*WHERE pool_role = \$1.*FOR UPDATE SKIP LOCKED`).
			WithArgs(service.ProxyPoolRoleStandbyClean, service.StatusActive, now, "", "").
			WillReturnRows(sqlmock.NewRows(standbyProxyRowColumns()))
		// Account is marked unschedulable (proxy_down) without setting proxy_id=NULL or borrowing backup 20
		mock.ExpectQuery(`(?s)UPDATE accounts\s+SET schedulable = FALSE,\s+temp_unschedulable_reason = \$1,\s+error_message = \$2,\s+updated_at = NOW\(\)\s+WHERE id = \$3 AND proxy_id = \$4 AND deleted_at IS NULL\s+RETURNING id`).
			WithArgs(service.ProxyDownUnschedulableReason, sqlmock.AnyArg(), int64(401), int64(10)).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(401)))
		mock.ExpectCommit()
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox (event_type, account_id, group_id, payload)")).
			WithArgs(service.SchedulerOutboxEventAccountBulkChanged, nil, nil, accountIDsPayloadMatcher{want: []int64{401}}).
			WillReturnResult(sqlmock.NewResult(1, 1))

		repo := newProxyRepositoryWithSQL(client, db)
		changed, err := repo.SweepExpiredProxies(context.Background(), now)
		require.NoError(t, err)
		require.Equal(t, int64(1), changed)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("mixed expired proxy isolates antigravity while allowing standard account direct fallback", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
		t.Cleanup(func() { _ = client.Close() })

		now := time.Now().UTC()
		expiredAt := now.Add(-time.Hour)

		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."deleted_at" IS NULL`).
			WillReturnRows(sqlmock.NewRows(proxyColumns()).AddRow(
				int64(10), now, now, nil, "mixed-old", "http", "203.0.113.10", 8080,
				nil, nil, service.StatusActive, expiredAt, service.FallbackModeDirect, nil, 7,
				nil, nil, service.ProxyPoolRoleActive, 2, nil, nil,
			))

		mock.ExpectBegin()
		mock.ExpectExec(`(?s)UPDATE proxies SET status=\$1, updated_at=NOW\(\).*WHERE id=\$2`).
			WithArgs(service.StatusExpired, int64(10), service.StatusActive, now, &expiredAt, service.FallbackModeDirect, (*int64)(nil)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectQuery(`(?s)SELECT id, platform, type.*FROM accounts.*WHERE proxy_id = \$1 AND deleted_at IS NULL.*FOR UPDATE`).
			WithArgs(int64(10)).
			WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "type"}).
				AddRow(int64(101), service.PlatformAnthropic, service.AccountTypeAPIKey).
				AddRow(int64(202), service.PlatformAntigravity, service.AccountTypeOAuth))
		// Standard account 101 falls back to direct
		mock.ExpectQuery(`(?s)UPDATE accounts SET proxy_id=NULL.*WHERE proxy_id=\$1 AND id = ANY\(\$2\) AND deleted_at IS NULL\s+RETURNING id`).
			WithArgs(int64(10), pq.Array([]int64{101})).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(101)))
		// Antigravity account 202 gets standby_clean proxy or proxy_down (here no standby -> proxy_down)
		mock.ExpectQuery(`(?s)SELECT .* FROM proxies.*WHERE pool_role = \$1.*FOR UPDATE SKIP LOCKED`).
			WithArgs(service.ProxyPoolRoleStandbyClean, service.StatusActive, now, "", "").
			WillReturnRows(sqlmock.NewRows(standbyProxyRowColumns()))
		mock.ExpectQuery(`(?s)UPDATE accounts\s+SET schedulable = FALSE,\s+temp_unschedulable_reason = \$1.*WHERE id = \$3 AND proxy_id = \$4 AND deleted_at IS NULL\s+RETURNING id`).
			WithArgs(service.ProxyDownUnschedulableReason, sqlmock.AnyArg(), int64(202), int64(10)).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(202)))
		mock.ExpectCommit()
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox (event_type, account_id, group_id, payload)")).
			WithArgs(service.SchedulerOutboxEventAccountBulkChanged, nil, nil, accountIDsPayloadMatcher{want: []int64{101, 202}}).
			WillReturnResult(sqlmock.NewResult(1, 1))

		repo := newProxyRepositoryWithSQL(client, db)
		changed, err := repo.SweepExpiredProxies(context.Background(), now)
		require.NoError(t, err)
		require.Equal(t, int64(2), changed)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
