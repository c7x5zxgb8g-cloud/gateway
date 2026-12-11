//go:build unit

package repository

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"testing/fstest"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/stretchr/testify/require"
)

func TestAccountFSMAndHealthMigration254(t *testing.T) {
	const filename = "254_account_fsm_and_health.sql"

	content, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	sqlText := string(content)
	nonTx, err := validateMigrationExecutionMode(filename, sqlText)
	require.NoError(t, err)
	require.False(t, nonTx, "254 must be transactional")

	normalized := strings.Join(strings.Fields(sqlText), " ")
	require.NotContains(t, strings.ToUpper(normalized), "CONCURRENTLY")
	require.Contains(t, normalized, "ALTER TABLE accounts")
	for _, colClause := range []string{
		"ADD COLUMN IF NOT EXISTS lifecycle_state VARCHAR(20) NOT NULL DEFAULT 'active'",
		"ADD COLUMN IF NOT EXISTS health_score SMALLINT NOT NULL DEFAULT 100",
		"ADD COLUMN IF NOT EXISTS consecutive_failures SMALLINT NOT NULL DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS state_changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()",
		"ADD COLUMN IF NOT EXISTS warmup_until TIMESTAMPTZ",
		"ADD COLUMN IF NOT EXISTS quarantine_reason TEXT",
	} {
		require.Contains(t, normalized, colClause)
	}
}

func TestAccountPlatformLifecycleIndexMigration255NoTx(t *testing.T) {
	const filename = "255_idx_accounts_platform_lifecycle_notx.sql"

	content, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	sqlText := string(content)
	nonTx, err := validateMigrationExecutionMode(filename, sqlText)
	require.NoError(t, err)
	require.True(t, nonTx, "255_notx must run in non-transactional mode")

	normalized := strings.Join(strings.Fields(sqlText), " ")
	require.Contains(t, normalized, "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_platform_lifecycle")
	require.Contains(t, normalized, "ON accounts (platform, lifecycle_state, schedulable)")
	require.Contains(t, normalized, "WHERE deleted_at IS NULL")
	require.NotContains(t, strings.ToUpper(normalized), "ALTER TABLE")
	require.NotContains(t, strings.ToUpper(normalized), "BEGIN")
	require.NotContains(t, strings.ToUpper(normalized), "COMMIT")

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	prepareMigrationsBootstrapExpectations(mock)
	mock.ExpectQuery("SELECT checksum FROM schema_migrations WHERE filename = \\$1").
		WithArgs(filename).
		WillReturnError(sql.ErrNoRows)
	mock.ExpectExec("CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_platform_lifecycle").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("INSERT INTO schema_migrations \\(filename, checksum\\) VALUES \\(\\$1, \\$2\\)").
		WithArgs(filename, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec("SELECT pg_advisory_unlock\\(\\$1\\)").
		WithArgs(migrationsAdvisoryLockID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	fsys := fstest.MapFS{
		filename: &fstest.MapFile{Data: content},
	}

	err = applyMigrationsFS(context.Background(), db, fsys)
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}
