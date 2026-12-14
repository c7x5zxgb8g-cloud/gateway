//go:build unit

package repository

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	dbgroup "github.com/Wei-Shaw/sub2api/ent/group"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type stubMigrationSchedulerCache struct {
	service.SchedulerCache
	synced []*service.Account
}

func (s *stubMigrationSchedulerCache) SetAccount(_ context.Context, account *service.Account) error {
	s.synced = append(s.synced, account)
	return nil
}

func addAccountRowWithExtra(rows *sqlmock.Rows, id int64, credsJSON, extraJSON string, proxyID any) *sqlmock.Rows {
	now := time.Now().UTC()
	return rows.AddRow(
		id, now, now, nil,
		"acc-openai-oauth", nil, service.PlatformOpenAI, service.AccountTypeOAuth, []byte(credsJSON), []byte(extraJSON),
		1, 1, 1.0, nil,
		service.StatusActive, "", nil, nil, false,
		true, nil, nil, nil,
		nil, nil,
		nil, nil, nil,
		nil, "primary",
		"active", 100, 0,
		now, nil, nil, nil,
		proxyID, nil,
	)
}

func TestAccountGroupMigration_MigrateAtomic_FullFlowAndSchedulerSync(t *testing.T) {
	ctx := context.Background()
	repo, mock := newMockAccountRepo(t)
	cacheStub := &stubMigrationSchedulerCache{}
	repo.schedulerCache = cacheStub

	now := time.Now().UTC().Truncate(time.Second)
	rec := &service.GPTDegradationRecord{
		State:                 service.GPTDegradationStateDegraded,
		OriginGroupIDs:        []int64{10, 11},
		TargetDegradedGroupID: 99,
		DegradedAt:            &now,
		Reason:                "reasoning_truncated",
		ConsecutiveFailures:   2,
	}
	extraPatch := rec.ToExtraPatch()
	// Attempt to inject immutable codex_fingerprint_seed; must be stripped.
	extraPatch["codex_fingerprint_seed"] = "00000000-0000-0000-0000-000000000001"

	patchMatcher := &captureJSONArgMatcher{}
	outboxPayloadMatcher := &captureJSONArgMatcher{}

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, extra FROM accounts WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "extra"}).AddRow(int64(42), `{"existing":"keep"}`))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT group_id FROM account_groups WHERE account_id = $1 ORDER BY priority ASC, group_id ASC`)).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"group_id"}).AddRow(int64(10)).AddRow(int64(11)))
	mock.ExpectQuery(`(?s)SELECT id FROM groups\s+WHERE id = ANY\(\$1\) AND deleted_at IS NULL\s+ORDER BY id\s+FOR SHARE`).
		WithArgs("{99}").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(99)))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM account_groups WHERE account_id = $1 AND group_id = ANY($2)`)).
		WithArgs(int64(42), "{10,11}").
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO account_groups (account_id, group_id, priority, created_at) VALUES ($1, $2, $3, NOW()) ON CONFLICT (account_id, group_id) DO NOTHING`)).
		WithArgs(int64(42), int64(99), accountGroupMigrationDefaultPriority).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE accounts SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb, updated_at = NOW() WHERE id = $2 AND deleted_at IS NULL`)).
		WithArgs(patchMatcher, int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO scheduler_outbox`)).
		WithArgs(service.SchedulerOutboxEventAccountChanged, int64(42), nil, outboxPayloadMatcher, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	// Post-commit local scheduler snapshot sync reads the migrated account via GetByID.
	mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE "accounts"\."id" = \$1`).
		WithArgs(int64(42)).
		WillReturnRows(addAccountRowWithExtra(sqlmock.NewRows(accountRowColumns()), 42, `{}`, `{"gpt_degradation":{"state":"degraded"}}`, nil))
	mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups"`).
		WithArgs(int64(42)).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}).
			AddRow(int64(42), int64(99), 50, now))
	mock.ExpectQuery(`(?s)SELECT .* FROM "groups"`).
		WithArgs(int64(99)).
		WillReturnRows(sqlmock.NewRows(dbgroup.Columns))

	originGroupIDs, err := repo.MigrateAccountGroupsAtomic(ctx, 42, []int64{10, 11, 10, 0}, []int64{99, 99, -1}, extraPatch)
	require.NoError(t, err)
	require.Equal(t, []int64{10, 11}, originGroupIDs)

	require.Contains(t, patchMatcher.captured, service.AccountExtraGPTDegradationKey)
	require.NotContains(t, patchMatcher.captured, "codex_fingerprint_seed")
	require.Equal(t, []any{float64(10), float64(11), float64(99)}, outboxPayloadMatcher.captured["group_ids"])

	require.Len(t, cacheStub.synced, 1)
	require.Equal(t, int64(42), cacheStub.synced[0].ID)
	require.Equal(t, []int64{99}, cacheStub.synced[0].GroupIDs)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountGroupMigration_MigrateAtomic_AccountNotFoundRollsBack(t *testing.T) {
	ctx := context.Background()
	repo, mock := newMockAccountRepo(t)

	// Non-positive account ID short-circuits before opening a transaction.
	origin, err := repo.MigrateAccountGroupsAtomic(ctx, 0, []int64{10}, []int64{99}, nil)
	require.ErrorIs(t, err, service.ErrAccountNotFound)
	require.Nil(t, origin)

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, extra FROM accounts WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`)).
		WithArgs(int64(404)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "extra"}))
	mock.ExpectRollback()

	origin, err = repo.MigrateAccountGroupsAtomic(ctx, 404, []int64{10}, []int64{99}, map[string]any{"k": "v"})
	require.ErrorIs(t, err, service.ErrAccountNotFound)
	require.Nil(t, origin)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountGroupMigration_MigrateAtomic_SoftDeletedTargetGroupRollsBack(t *testing.T) {
	ctx := context.Background()
	repo, mock := newMockAccountRepo(t)

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, extra FROM accounts WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "extra"}).AddRow(int64(55), `{}`))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT group_id FROM account_groups WHERE account_id = $1 ORDER BY priority ASC, group_id ASC`)).
		WithArgs(int64(55)).
		WillReturnRows(sqlmock.NewRows([]string{"group_id"}).AddRow(int64(10)))
	mock.ExpectQuery(`(?s)SELECT id FROM groups\s+WHERE id = ANY\(\$1\) AND deleted_at IS NULL\s+ORDER BY id\s+FOR SHARE`).
		WithArgs("{999}").
		WillReturnRows(sqlmock.NewRows([]string{"id"})) // soft-deleted / missing
	mock.ExpectRollback()

	origin, err := repo.MigrateAccountGroupsAtomic(ctx, 55, []int64{10}, []int64{999}, map[string]any{"k": "v"})
	require.ErrorIs(t, err, service.ErrGroupNotFound)
	require.Nil(t, origin)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountGroupMigration_MigrateAtomic_OutboxFailureRollsBack(t *testing.T) {
	ctx := context.Background()
	repo, mock := newMockAccountRepo(t)
	outboxErr := errors.New("scheduler_outbox write failed")

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, extra FROM accounts WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`)).
		WithArgs(int64(77)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "extra"}).AddRow(int64(77), `{}`))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT group_id FROM account_groups WHERE account_id = $1 ORDER BY priority ASC, group_id ASC`)).
		WithArgs(int64(77)).
		WillReturnRows(sqlmock.NewRows([]string{"group_id"}).AddRow(int64(10)))
	mock.ExpectQuery(`(?s)SELECT id FROM groups\s+WHERE id = ANY\(\$1\) AND deleted_at IS NULL\s+ORDER BY id\s+FOR SHARE`).
		WithArgs("{88}").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(88)))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM account_groups WHERE account_id = $1 AND group_id = ANY($2)`)).
		WithArgs(int64(77), "{10}").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO account_groups (account_id, group_id, priority, created_at) VALUES ($1, $2, $3, NOW()) ON CONFLICT (account_id, group_id) DO NOTHING`)).
		WithArgs(int64(77), int64(88), accountGroupMigrationDefaultPriority).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE accounts SET updated_at = NOW() WHERE id = $1 AND deleted_at IS NULL`)).
		WithArgs(int64(77)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO scheduler_outbox`)).
		WillReturnError(outboxErr)
	mock.ExpectRollback()

	origin, err := repo.MigrateAccountGroupsAtomic(ctx, 77, []int64{10}, []int64{88}, nil)
	require.ErrorIs(t, err, outboxErr)
	require.Nil(t, origin)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountGroupMigration_MigrateAtomic_RawSQLDBAndMultipleAddGroups(t *testing.T) {
	ctx := context.Background()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	// Construct repo with raw *sql.DB only (client == nil) to verify BeginTx path.
	repo := &accountRepository{sql: db}

	mock.ExpectBegin()
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT id, extra FROM accounts WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`)).
		WithArgs(int64(12)).
		WillReturnRows(sqlmock.NewRows([]string{"id", "extra"}).AddRow(int64(12), nil))
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT group_id FROM account_groups WHERE account_id = $1 ORDER BY priority ASC, group_id ASC`)).
		WithArgs(int64(12)).
		WillReturnRows(sqlmock.NewRows([]string{"group_id"}).AddRow(int64(99)))
	mock.ExpectQuery(`(?s)SELECT id FROM groups\s+WHERE id = ANY\(\$1\) AND deleted_at IS NULL\s+ORDER BY id\s+FOR SHARE`).
		WithArgs("{10,20}").
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(10)).AddRow(int64(20)))
	mock.ExpectExec(regexp.QuoteMeta(`DELETE FROM account_groups WHERE account_id = $1 AND group_id = ANY($2)`)).
		WithArgs(int64(12), "{99}").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO account_groups (account_id, group_id, priority, created_at) VALUES ($1, $2, $3, NOW()), ($4, $5, $6, NOW()) ON CONFLICT (account_id, group_id) DO NOTHING`)).
		WithArgs(
			int64(12), int64(10), accountGroupMigrationDefaultPriority,
			int64(12), int64(20), accountGroupMigrationDefaultPriority,
		).
		WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE accounts SET updated_at = NOW() WHERE id = $1 AND deleted_at IS NULL`)).
		WithArgs(int64(12)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`INSERT INTO scheduler_outbox`)).
		WithArgs(service.SchedulerOutboxEventAccountChanged, int64(12), nil, sqlmock.AnyArg(), sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	origin, err := repo.MigrateAccountGroupsAtomic(ctx, 12, []int64{99}, []int64{10, 20, 10}, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{99}, origin)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountGroupMigration_UpdateAccountDegradationExtra(t *testing.T) {
	ctx := context.Background()
	repo, mock := newMockAccountRepo(t)

	// Nil record is a no-op.
	require.NoError(t, repo.UpdateAccountDegradationExtra(ctx, 42, nil))

	// Invalid key / immutable key checks.
	require.Error(t, repo.UpdateAccountExtraKeyAtomic(ctx, 42, "   ", "v"))
	require.Error(t, repo.UpdateAccountExtraKeyAtomic(ctx, 42, "codex_fingerprint_seed", "uuid"))
	require.ErrorIs(t, repo.UpdateAccountExtraKeyAtomic(ctx, 0, "gpt_degradation", "v"), service.ErrAccountNotFound)

	patchMatcher := &captureJSONArgMatcher{}
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE accounts SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb, updated_at = NOW() WHERE id = $2 AND deleted_at IS NULL`)).
		WithArgs(patchMatcher, int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	rec := &service.GPTDegradationRecord{
		State:               service.GPTDegradationStateSuspect,
		ConsecutiveFailures: 1,
		LastProbeOutcome:    string(service.GPTDegradationProbeOutcomeFailReasoningTruncated),
		LastReasoningTokens: 516,
		LastModel:           "gpt-5.4",
	}
	require.NoError(t, repo.UpdateAccountDegradationExtra(ctx, 42, rec))
	rawObj, ok := patchMatcher.captured[service.AccountExtraGPTDegradationKey].(map[string]any)
	require.True(t, ok)
	require.Equal(t, string(service.GPTDegradationStateSuspect), rawObj["state"])
	require.Equal(t, float64(516), rawObj["last_reasoning_tokens"])

	// Missing account returns ErrAccountNotFound.
	mock.ExpectExec(regexp.QuoteMeta(`UPDATE accounts SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb, updated_at = NOW() WHERE id = $2 AND deleted_at IS NULL`)).
		WithArgs(sqlmock.AnyArg(), int64(999)).
		WillReturnResult(sqlmock.NewResult(0, 0))
	require.ErrorIs(t, repo.UpdateAccountDegradationExtra(ctx, 999, rec), service.ErrAccountNotFound)

	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDegradationRepo_ListOpenAIOAuthDegradationCandidates(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, true)
	repo, mock := newMockAccountRepo(t)
	repo.SetCredentialEncryptor(enc)

	ctAccess, err := enc.Encrypt(ctx, "oauth-access-101", crypto.AccountCredentialAAD(101, "access_token"))
	require.NoError(t, err)
	ctRefresh, err := enc.Encrypt(ctx, "oauth-refresh-101", crypto.AccountCredentialAAD(101, "refresh_token"))
	require.NoError(t, err)
	credsJSON, err := json.Marshal(map[string]any{
		"access_token":  ctAccess,
		"refresh_token": ctRefresh,
		"plan_type":     "plus",
	})
	require.NoError(t, err)

	ctProxyPass, err := enc.Encrypt(ctx, "proxy-pass-9", crypto.ProxyPasswordAAD(9))
	require.NoError(t, err)

	now := time.Now().UTC()
	mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE .*"accounts"\."platform" = \$1.*"accounts"\."type" = \$2.*"accounts"\."status" = \$3.*"accounts"\."schedulable".*"accounts"\."parent_account_id" IS NULL.*"accounts"\."deleted_at" IS NULL ORDER BY "accounts"\."priority" ASC, "accounts"\."id" ASC`).
		WithArgs(service.PlatformOpenAI, service.AccountTypeOAuth, service.StatusActive).
		WillReturnRows(addAccountRowWithExtra(sqlmock.NewRows(accountRowColumns()), 101, string(credsJSON), `{}`, int64(9)))
	mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" IN \(\$1\)`).
		WithArgs(int64(9)).
		WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 9, "proxyuser", ctProxyPass))
	mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups" WHERE "account_groups"\."account_id" IN \(\$1\)`).
		WithArgs(int64(101)).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}).
			AddRow(int64(101), int64(10), 1, now).
			AddRow(int64(101), int64(12), 2, now))
	mock.ExpectQuery(`(?s)SELECT .* FROM "groups" WHERE "groups"\."id" IN \(\$1, \$2\)`).
		WithArgs(int64(10), int64(12)).
		WillReturnRows(sqlmock.NewRows(dbgroup.Columns))

	candidates, err := repo.ListOpenAIOAuthDegradationCandidates(ctx)
	require.NoError(t, err)
	require.Len(t, candidates, 1)
	require.Equal(t, int64(101), candidates[0].ID)
	require.Equal(t, []int64{10, 12}, candidates[0].GroupIDs)
	require.Equal(t, "oauth-access-101", candidates[0].Credentials["access_token"])
	require.Equal(t, "oauth-refresh-101", candidates[0].Credentials["refresh_token"])
	require.NotNil(t, candidates[0].Proxy)
	require.Equal(t, "proxy-pass-9", candidates[0].Proxy.Password)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestDegradationRepo_ListDegradedOpenAIAccounts(t *testing.T) {
	ctx := context.Background()
	repo, mock := newMockAccountRepo(t)

	degradedExtra := `{"gpt_degradation":{"state":"degraded","origin_group_ids":[10],"target_degraded_group_id":99,"reason":"reasoning_truncated"}}`
	now := time.Now().UTC()

	mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE .*"accounts"\."platform" = \$1.*"accounts"\."parent_account_id" IS NULL.*"extra"->'gpt_degradation'->>'state' = \$2.*"accounts"\."deleted_at" IS NULL ORDER BY "accounts"\."id" ASC`).
		WithArgs(service.PlatformOpenAI, string(service.GPTDegradationStateDegraded)).
		WillReturnRows(addAccountRowWithExtra(sqlmock.NewRows(accountRowColumns()), 202, `{"plan_type":"team"}`, degradedExtra, int64(15)))
	mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" IN \(\$1\)`).
		WithArgs(int64(15)).
		WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 15, "p15", "pass15"))
	mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups" WHERE "account_groups"\."account_id" IN \(\$1\)`).
		WithArgs(int64(202)).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}).
			AddRow(int64(202), int64(99), 50, now))
	mock.ExpectQuery(`(?s)SELECT .* FROM "groups" WHERE "groups"\."id" IN \(\$1\)`).
		WithArgs(int64(99)).
		WillReturnRows(sqlmock.NewRows(dbgroup.Columns))

	degraded, err := repo.ListDegradedOpenAIAccounts(ctx)
	require.NoError(t, err)
	require.Len(t, degraded, 1)
	require.Equal(t, int64(202), degraded[0].ID)
	require.Equal(t, []int64{99}, degraded[0].GroupIDs)
	require.NotNil(t, degraded[0].Proxy)
	require.Equal(t, int64(15), degraded[0].Proxy.ID)

	parsed := service.ParseGPTDegradationRecord(degraded[0].Extra)
	require.NotNil(t, parsed)
	require.True(t, parsed.IsDegraded())
	require.Equal(t, []int64{10}, parsed.OriginGroupIDs)
	require.Equal(t, int64(99), parsed.TargetDegradedGroupID)
	require.NoError(t, mock.ExpectationsWereMet())
}
