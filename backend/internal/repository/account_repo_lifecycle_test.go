//go:build unit

package repository

import (
	"context"
	"regexp"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	_ "github.com/Wei-Shaw/sub2api/ent/runtime"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
)

func TestAccountEntityToService_MapsLifecycleAndHealthFields(t *testing.T) {
	stateChanged := time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC)
	warmupUntil := stateChanged.Add(24 * time.Hour)
	reason := "asn_blast_radius"

	entAcc := &dbent.Account{
		ID:                  42,
		Name:                "acct-42",
		Platform:            service.PlatformAntigravity,
		Type:                service.AccountTypeOAuth,
		Status:              service.StatusActive,
		Schedulable:         true,
		Concurrency:         3,
		LifecycleState:      service.AccountLifecycleWarmup,
		HealthScore:         85,
		ConsecutiveFailures: 2,
		StateChangedAt:      stateChanged,
		WarmupUntil:         &warmupUntil,
		QuarantineReason:    &reason,
	}

	got := accountEntityToService(entAcc)
	require.NotNil(t, got)
	require.Equal(t, service.AccountLifecycleWarmup, got.LifecycleState)
	require.Equal(t, 85, got.HealthScore)
	require.Equal(t, 2, got.ConsecutiveFailures)
	require.Equal(t, stateChanged, got.StateChangedAt)
	require.NotNil(t, got.WarmupUntil)
	require.Equal(t, warmupUntil, *got.WarmupUntil)
	require.Equal(t, reason, got.QuarantineReason)
}

func TestAccountRepository_UpdateLifecycleState(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })
	repo := newAccountRepositoryWithSQL(client, db, nil)

	score := 60
	failures := 3
	schedulable := false
	reason := "repeated_403"
	changedAt := time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC)

	mock.ExpectExec(`(?s)UPDATE "accounts" SET "warmup_until" = NULL,.*"schedulable".*"lifecycle_state".*"health_score".*"consecutive_failures".*"state_changed_at".*"quarantine_reason".*WHERE "accounts"\."id" =`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
		WithArgs(service.SchedulerOutboxEventAccountChanged, int64(77), nil, nil, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))

	err = repo.UpdateLifecycleState(context.Background(), 77, service.AccountLifecycleUpdate{
		LifecycleState:      service.AccountLifecycleQuarantined,
		HealthScore:         &score,
		ConsecutiveFailures: &failures,
		StateChangedAt:      &changedAt,
		ClearWarmupUntil:    true,
		QuarantineReason:    &reason,
		Schedulable:         &schedulable,
	})
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_UpdateLifecycleState_NotFoundAndNoop(t *testing.T) {
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })
	repo := newAccountRepositoryWithSQL(client, db, nil)

	// No-op update executes no SQL.
	require.NoError(t, repo.UpdateLifecycleState(context.Background(), 77, service.AccountLifecycleUpdate{}))

	mock.ExpectExec(`(?s)UPDATE "accounts" SET.*"lifecycle_state".*"state_changed_at".*WHERE "accounts"\."id" =`).
		WillReturnResult(sqlmock.NewResult(0, 0))

	err = repo.UpdateLifecycleState(context.Background(), 999, service.AccountLifecycleUpdate{
		LifecycleState: service.AccountLifecycleSuspect,
	})
	require.ErrorIs(t, err, service.ErrAccountNotFound)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepository_BulkQuarantineByProxyIDs(t *testing.T) {
	t.Run("quarantines non-dead accounts and enqueues bulk outbox", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &accountRepository{sql: db}

		mock.ExpectQuery(`(?s)UPDATE accounts\s+SET lifecycle_state = \$1,\s+schedulable = FALSE,\s+quarantine_reason = \$2,\s+state_changed_at = NOW\(\),\s+updated_at = NOW\(\)\s+WHERE deleted_at IS NULL\s+AND proxy_id = ANY\(\$3\)\s+AND lifecycle_state <> \$4\s+RETURNING id`).
			WithArgs(service.AccountLifecycleQuarantined, "subnet_blast_quarantine", "{10,20}", service.AccountLifecycleDead).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(101)).AddRow(int64(202)))
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
			WithArgs(service.SchedulerOutboxEventAccountBulkChanged, nil, nil, []byte(`{"account_ids":[101,202]}`)).
			WillReturnResult(sqlmock.NewResult(1, 1))

		ids, err := repo.BulkQuarantineByProxyIDs(context.Background(), []int64{10, 20, 10, 0, -5}, " subnet_blast_quarantine ")
		require.NoError(t, err)
		require.Equal(t, []int64{101, 202}, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("empty or non-positive proxyIDs short-circuits", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &accountRepository{sql: db}
		ids, err := repo.BulkQuarantineByProxyIDs(context.Background(), []int64{0, -1}, "reason")
		require.NoError(t, err)
		require.Empty(t, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("zero affected accounts skips outbox", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &accountRepository{sql: db}
		mock.ExpectQuery(`(?s)UPDATE accounts.*RETURNING id`).
			WithArgs(service.AccountLifecycleQuarantined, "asn_quarantine", "{30}", service.AccountLifecycleDead).
			WillReturnRows(sqlmock.NewRows([]string{"id"}))

		ids, err := repo.BulkQuarantineByProxyIDs(context.Background(), []int64{30}, "asn_quarantine")
		require.NoError(t, err)
		require.Empty(t, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}
