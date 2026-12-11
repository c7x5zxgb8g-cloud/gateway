//go:build unit

package repository

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/alicebob/miniredis/v2"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	_ "github.com/Wei-Shaw/sub2api/ent/runtime"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
)

func TestAccountOAuthExpiresAtMigration257(t *testing.T) {
	const filename = "257_accounts_oauth_expires_at.sql"

	content, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	sqlText := string(content)
	nonTx, err := validateMigrationExecutionMode(filename, sqlText)
	require.NoError(t, err)
	require.False(t, nonTx, "257 must be transactional")

	normalized := strings.Join(strings.Fields(sqlText), " ")
	require.NotContains(t, strings.ToUpper(normalized), "CONCURRENTLY")
	require.Contains(t, normalized, "ALTER TABLE accounts ADD COLUMN IF NOT EXISTS oauth_expires_at TIMESTAMPTZ")
	require.Contains(t, normalized, "SET oauth_expires_at = to_timestamp((credentials->>'expires_at')::double precision)")
	require.Contains(t, normalized, "WHERE type = 'oauth' AND oauth_expires_at IS NULL")
}

func TestAccountOAuthRefreshDueIndexMigration258NoTx(t *testing.T) {
	const filename = "258_idx_accounts_oauth_refresh_notx.sql"

	content, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	sqlText := string(content)
	nonTx, err := validateMigrationExecutionMode(filename, sqlText)
	require.NoError(t, err)
	require.True(t, nonTx, "258_notx must run in non-transactional mode")

	normalized := strings.Join(strings.Fields(sqlText), " ")
	require.Contains(t, normalized, "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_oauth_refresh_due")
	require.Contains(t, normalized, "ON accounts (platform, oauth_expires_at)")
	require.Contains(t, normalized, "WHERE deleted_at IS NULL AND status = 'active' AND type = 'oauth'")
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
	mock.ExpectExec("CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_accounts_oauth_refresh_due").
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

func TestAccountEntityToService_MapsOAuthExpiresAt(t *testing.T) {
	exp := time.Date(2026, 12, 12, 5, 30, 0, 0, time.UTC)
	entAcc := &dbent.Account{
		ID:             88,
		Name:           "ag-88",
		Platform:       service.PlatformAntigravity,
		Type:           service.AccountTypeOAuth,
		Status:         service.StatusActive,
		Schedulable:    true,
		OauthExpiresAt: &exp,
	}

	got := accountEntityToService(entAcc)
	require.NotNil(t, got)
	require.NotNil(t, got.OAuthExpiresAt)
	require.Equal(t, exp, *got.OAuthExpiresAt)
}

func TestAccountRepository_ListOAuthRefreshCandidatePageDue_SQLFilter(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherRegexp))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	var capturedSQL string
	var capturedArgs []any
	mock.ExpectQuery("SELECT id").
		WillReturnRows(sqlmock.NewRows([]string{"id"}))

	repo := newAccountRepositoryWithSQL(nil, captureQuerySQL{db: db, captured: &capturedSQL, args: &capturedArgs}, nil)
	deadline := time.Date(2026, 12, 12, 6, 0, 0, 0, time.UTC)

	page, err := repo.ListOAuthRefreshCandidatePageDue(context.Background(), service.PlatformAntigravity, deadline, 50, 200)
	require.NoError(t, err)
	require.Empty(t, page.Accounts)

	normalized := normalizeSQLWhitespace(capturedSQL)
	require.Contains(t, normalized, "deleted_at IS NULL")
	require.Contains(t, normalized, "status = 'active'")
	require.Contains(t, normalized, "type = 'oauth'")
	require.Contains(t, normalized, "platform = $1")
	require.Contains(t, normalized, "oauth_expires_at IS NOT NULL")
	require.Contains(t, normalized, "oauth_expires_at <= $2")
	require.Contains(t, normalized, "id > $3")
	require.Contains(t, normalized, "credentials ? 'refresh_token'")
	require.Contains(t, normalized, "invalid_grant_first:%")
	require.Contains(t, normalized, "IS NOT TRUE")
	require.Contains(t, normalized, "ORDER BY id ASC")
	require.Contains(t, normalized, "LIMIT $4")
	require.Len(t, capturedArgs, 4)
	require.Equal(t, service.PlatformAntigravity, capturedArgs[0])
	require.Equal(t, deadline, capturedArgs[1])
	require.Equal(t, int64(50), capturedArgs[2])
	require.Equal(t, 200, capturedArgs[3])
	require.NoError(t, mock.ExpectationsWereMet())

	// Validation guards.
	_, err = repo.ListOAuthRefreshCandidatePageDue(context.Background(), "", deadline, 0, 10)
	require.Error(t, err)
	_, err = repo.ListOAuthRefreshCandidatePageDue(context.Background(), service.PlatformAntigravity, deadline, 0, 0)
	require.Error(t, err)
	_, err = repo.ListOAuthRefreshCandidatePageDue(context.Background(), service.PlatformAntigravity, deadline, 0, 1001)
	require.Error(t, err)
}

func TestAccountRepository_UpdateCredentials_SyncsOAuthExpiresAt(t *testing.T) {
	expectedTime := time.Unix(1797050000, 0).UTC()
	tests := []struct {
		name      string
		expiresAt any
		wantTime  time.Time
	}{
		{name: "unix string", expiresAt: "1797050000", wantTime: expectedTime},
		{name: "unix int64", expiresAt: int64(1797050000), wantTime: expectedTime},
		{name: "unix float64", expiresAt: float64(1797050000.5), wantTime: time.Unix(1797050000, 500_000_000).UTC()},
		{name: "rfc3339", expiresAt: expectedTime.Format(time.RFC3339), wantTime: expectedTime},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
			t.Cleanup(func() { _ = client.Close() })

			mock.ExpectBegin()
			mock.ExpectExec(`(?s)UPDATE accounts.*oauth_expires_at = CASE WHEN type = 'oauth' THEN \$3::timestamptz ELSE oauth_expires_at END`).
				WithArgs(sqlmock.AnyArg(), int64(42), tt.wantTime).
				WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
				WithArgs(service.SchedulerOutboxEventAccountChanged, int64(42), nil, nil, sqlmock.AnyArg()).
				WillReturnResult(sqlmock.NewResult(1, 1))
			mock.ExpectCommit()

			repo := newAccountRepositoryWithSQL(client, db, nil)
			err = repo.UpdateCredentials(context.Background(), 42, map[string]any{
				"access_token": "tok-1",
				"expires_at":   tt.expiresAt,
			})
			require.NoError(t, err)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestAccountOAuthRedisStores_Miniredis(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	ctx := context.Background()

	t.Run("401 cooldown store uses SET NX EX on ag:401_cool:{id}", func(t *testing.T) {
		store := NewForceRefreshCooldownStore(rdb)
		acquired, err := store.TryAcquire401Cooldown(ctx, 101, 30*time.Second)
		require.NoError(t, err)
		require.True(t, acquired)

		// Key exists with 30s TTL.
		key := service.Antigravity401CooldownRedisKey(101)
		require.Equal(t, "ag:401_cool:101", key)
		require.True(t, mr.Exists(key))
		require.Equal(t, 30*time.Second, mr.TTL(key))

		// Second acquire within TTL fails.
		acquired2, err := store.TryAcquire401Cooldown(ctx, 101, 30*time.Second)
		require.NoError(t, err)
		require.False(t, acquired2)

		// After TTL expires, acquire succeeds again.
		mr.FastForward(31 * time.Second)
		acquired3, err := store.TryAcquire401Cooldown(ctx, 101, 30*time.Second)
		require.NoError(t, err)
		require.True(t, acquired3)
	})

	t.Run("invalid_grant counter uses INCR + EXPIRE 3600 and DEL on Reset", func(t *testing.T) {
		counter := NewInvalidGrantCounter(rdb)
		key := service.AntigravityInvalidGrantRedisKey(202)
		require.Equal(t, "ag:invalid_grant:202", key)

		c1, err := counter.Increment(ctx, 202, 3600*time.Second)
		require.NoError(t, err)
		require.Equal(t, int64(1), c1)
		require.True(t, mr.Exists(key))
		require.Equal(t, 3600*time.Second, mr.TTL(key))

		c2, err := counter.Increment(ctx, 202, 3600*time.Second)
		require.NoError(t, err)
		require.Equal(t, int64(2), c2)

		require.NoError(t, counter.Reset(ctx, 202))
		require.False(t, mr.Exists(key))

		c3, err := counter.Increment(ctx, 202, 3600*time.Second)
		require.NoError(t, err)
		require.Equal(t, int64(1), c3)
	})

	t.Run("nil redis client falls back to in-memory stores", func(t *testing.T) {
		store := NewForceRefreshCooldownStore(nil)
		ok, err := store.TryAcquire401Cooldown(ctx, 303, 5*time.Second)
		require.NoError(t, err)
		require.True(t, ok)
		ok2, err := store.TryAcquire401Cooldown(ctx, 303, 5*time.Second)
		require.NoError(t, err)
		require.False(t, ok2)

		counter := NewInvalidGrantCounter(nil)
		n1, err := counter.Increment(ctx, 303, time.Hour)
		require.NoError(t, err)
		require.Equal(t, int64(1), n1)
		n2, err := counter.Increment(ctx, 303, time.Hour)
		require.NoError(t, err)
		require.Equal(t, int64(2), n2)
		require.NoError(t, counter.Reset(ctx, 303))
		n3, err := counter.Increment(ctx, 303, time.Hour)
		require.NoError(t, err)
		require.Equal(t, int64(1), n3)
	})
}
