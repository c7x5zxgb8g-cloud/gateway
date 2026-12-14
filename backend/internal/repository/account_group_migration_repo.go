package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"

	entsql "entgo.io/ent/dialect/sql"
	"entgo.io/ent/dialect/sql/sqljson"
)

const accountGroupMigrationDefaultPriority = 50

var _ service.GPTDegradationMigrationRepo = (*accountRepository)(nil)

// withMigrationTx runs fn inside a single PostgreSQL transaction. When the
// context already carries an Ent transaction, fn participates in that
// transaction without committing or rolling it back.
func (r *accountRepository) withMigrationTx(ctx context.Context, fn func(ctx context.Context, exec sqlExecutor) error) error {
	if contextTx := dbent.TxFromContext(ctx); contextTx != nil {
		return fn(ctx, contextTx.Client())
	}
	if r.client != nil {
		tx, err := r.client.Tx(ctx)
		if err != nil && !errors.Is(err, dbent.ErrTxStarted) {
			return err
		}
		if tx != nil {
			defer func() { _ = tx.Rollback() }()
			txCtx := dbent.NewTxContext(ctx, tx)
			if err := fn(txCtx, tx.Client()); err != nil {
				return err
			}
			return tx.Commit()
		}
		return fn(ctx, r.client)
	}
	if sqlDB, ok := r.sql.(*sql.DB); ok && sqlDB != nil {
		tx, err := sqlDB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		if err := fn(ctx, tx); err != nil {
			return err
		}
		return tx.Commit()
	}
	if r.sql == nil {
		return errors.New("account repository SQL executor is not configured")
	}
	return fn(ctx, r.sql)
}

func (r *accountRepository) migrationSQLExecutor(ctx context.Context) (sqlExecutor, error) {
	if contextTx := dbent.TxFromContext(ctx); contextTx != nil {
		return contextTx.Client(), nil
	}
	if r.client != nil {
		return r.client, nil
	}
	if r.sql != nil {
		return r.sql, nil
	}
	return nil, errors.New("account repository SQL executor is not configured")
}

// MigrateAccountGroupsAtomic atomically locks the account row, snapshots its
// pre-migration group_ids (returned as originGroupIDs), removes removeGroupIDs,
// inserts addGroupIDs (idempotently with ON CONFLICT DO NOTHING), merges
// extraPatch into accounts.extra JSONB, and enqueues a
// SchedulerOutboxEventAccountChanged event in the same PostgreSQL transaction.
func (r *accountRepository) MigrateAccountGroupsAtomic(
	ctx context.Context,
	accountID int64,
	removeGroupIDs, addGroupIDs []int64,
	extraPatch map[string]any,
) ([]int64, error) {
	if scoped := r.accountTransactionScope(ctx); scoped != r {
		return scoped.MigrateAccountGroupsAtomic(ctx, accountID, removeGroupIDs, addGroupIDs, extraPatch)
	}
	if accountID <= 0 {
		return nil, service.ErrAccountNotFound
	}

	cleanRemove := uniquePositiveInt64s(removeGroupIDs)
	cleanAdd := uniquePositiveInt64s(addGroupIDs)
	cleanPatch := stripCodexFingerprintSeedFromExtraUpdate(extraPatch)

	var patchJSON []byte
	if len(cleanPatch) > 0 {
		var err error
		patchJSON, err = json.Marshal(cleanPatch)
		if err != nil {
			return nil, fmt.Errorf("marshal account extra patch: %w", err)
		}
	}

	originGroupIDs := make([]int64, 0)
	err := r.withMigrationTx(ctx, func(txCtx context.Context, exec sqlExecutor) error {
		// 1. Lock the target account row FOR UPDATE to serialize concurrent migrations.
		lockRows, err := exec.QueryContext(
			txCtx,
			`SELECT id, extra FROM accounts WHERE id = $1 AND deleted_at IS NULL FOR UPDATE`,
			accountID,
		)
		if err != nil {
			return err
		}
		if !lockRows.Next() {
			rowErr := lockRows.Err()
			_ = lockRows.Close()
			if rowErr != nil {
				return rowErr
			}
			return service.ErrAccountNotFound
		}
		var lockedID int64
		var existingExtra sql.NullString
		if err := lockRows.Scan(&lockedID, &existingExtra); err != nil {
			_ = lockRows.Close()
			return err
		}
		if err := lockRows.Err(); err != nil {
			_ = lockRows.Close()
			return err
		}
		if err := lockRows.Close(); err != nil {
			return err
		}

		// 2. Read existing group bindings in deterministic priority/group_id order.
		groupRows, err := exec.QueryContext(
			txCtx,
			`SELECT group_id FROM account_groups WHERE account_id = $1 ORDER BY priority ASC, group_id ASC`,
			accountID,
		)
		if err != nil {
			return err
		}
		for groupRows.Next() {
			var gid int64
			if err := groupRows.Scan(&gid); err != nil {
				_ = groupRows.Close()
				return err
			}
			originGroupIDs = append(originGroupIDs, gid)
		}
		if err := groupRows.Err(); err != nil {
			_ = groupRows.Close()
			return err
		}
		if err := groupRows.Close(); err != nil {
			return err
		}

		// Guard live target groups before mutating bindings so a soft-deleted
		// target group rolls back cleanly without stripping origin bindings.
		if len(cleanAdd) > 0 {
			if err := lockLiveGroups(txCtx, exec, cleanAdd); err != nil {
				return err
			}
		}

		// 3. Remove specified source group bindings.
		if len(cleanRemove) > 0 {
			if _, err := exec.ExecContext(
				txCtx,
				`DELETE FROM account_groups WHERE account_id = $1 AND group_id = ANY($2)`,
				accountID,
				pq.Array(cleanRemove),
			); err != nil {
				return err
			}
		}

		// 4. Insert destination group bindings idempotently.
		if len(cleanAdd) > 0 {
			query, args := buildInsertAccountGroupsSQL(accountID, cleanAdd, accountGroupMigrationDefaultPriority)
			if _, err := exec.ExecContext(txCtx, query, args...); err != nil {
				return err
			}
		}

		// 5. Merge extraPatch into accounts.extra JSONB (or touch updated_at).
		var updRes sql.Result
		if len(cleanPatch) > 0 {
			updRes, err = exec.ExecContext(
				txCtx,
				`UPDATE accounts SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb, updated_at = NOW() WHERE id = $2 AND deleted_at IS NULL`,
				string(patchJSON),
				accountID,
			)
		} else {
			updRes, err = exec.ExecContext(
				txCtx,
				`UPDATE accounts SET updated_at = NOW() WHERE id = $1 AND deleted_at IS NULL`,
				accountID,
			)
		}
		if err != nil {
			return err
		}
		affected, err := updRes.RowsAffected()
		if err != nil {
			return err
		}
		if affected == 0 {
			return service.ErrAccountNotFound
		}

		// 6. Enqueue scheduler outbox event in the SAME transaction covering all
		// affected groups (removed, original, and newly added).
		affectedGroupIDs := mergeGroupIDs(mergeGroupIDs(originGroupIDs, cleanRemove), cleanAdd)
		if err := enqueueSchedulerOutbox(
			txCtx,
			exec,
			service.SchedulerOutboxEventAccountChanged,
			&accountID,
			nil,
			buildSchedulerGroupPayload(affectedGroupIDs),
		); err != nil {
			return err
		}

		return nil
	})
	if err != nil {
		return nil, err
	}

	if dbent.TxFromContext(ctx) == nil && r.schedulerCache != nil && r.client != nil {
		r.syncSchedulerAccountSnapshot(ctx, accountID)
	}

	return originGroupIDs, nil
}

func buildInsertAccountGroupsSQL(accountID int64, groupIDs []int64, priority int) (string, []any) {
	placeholders := make([]string, 0, len(groupIDs))
	args := make([]any, 0, len(groupIDs)*3)
	argIdx := 1
	for _, gid := range groupIDs {
		placeholders = append(placeholders, fmt.Sprintf("($%d, $%d, $%d, NOW())", argIdx, argIdx+1, argIdx+2))
		args = append(args, accountID, gid, priority)
		argIdx += 3
	}
	query := "INSERT INTO account_groups (account_id, group_id, priority, created_at) VALUES " +
		strings.Join(placeholders, ", ") +
		" ON CONFLICT (account_id, group_id) DO NOTHING"
	return query, args
}

// UpdateAccountExtraKeyAtomic atomically merges a single top-level key into
// accounts.extra JSONB without read-modify-write races.
func (r *accountRepository) UpdateAccountExtraKeyAtomic(ctx context.Context, accountID int64, key string, value any) error {
	if scoped := r.accountTransactionScope(ctx); scoped != r {
		return scoped.UpdateAccountExtraKeyAtomic(ctx, accountID, key, value)
	}
	if accountID <= 0 {
		return service.ErrAccountNotFound
	}
	trimmedKey := strings.TrimSpace(key)
	if trimmedKey == "" {
		return errors.New("account extra key must not be empty")
	}
	if trimmedKey == "codex_fingerprint_seed" {
		return errors.New("account extra key codex_fingerprint_seed is immutable")
	}

	patchJSON, err := json.Marshal(map[string]any{trimmedKey: value})
	if err != nil {
		return fmt.Errorf("marshal account extra key %q: %w", trimmedKey, err)
	}

	exec, err := r.migrationSQLExecutor(ctx)
	if err != nil {
		return err
	}

	result, err := exec.ExecContext(
		ctx,
		`UPDATE accounts SET extra = COALESCE(extra, '{}'::jsonb) || $1::jsonb, updated_at = NOW() WHERE id = $2 AND deleted_at IS NULL`,
		string(patchJSON),
		accountID,
	)
	if err != nil {
		return err
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 0 {
		return service.ErrAccountNotFound
	}

	if dbent.TxFromContext(ctx) == nil && r.schedulerCache != nil && r.client != nil {
		r.syncSchedulerAccountSnapshot(ctx, accountID)
	}
	return nil
}

// UpdateAccountDegradationExtra atomically persists the per-account
// GPTDegradationRecord under accounts.extra["gpt_degradation"].
func (r *accountRepository) UpdateAccountDegradationExtra(ctx context.Context, accountID int64, record *service.GPTDegradationRecord) error {
	if record == nil {
		return nil
	}
	return r.UpdateAccountExtraKeyAtomic(ctx, accountID, service.AccountExtraGPTDegradationKey, record)
}

// ListOpenAIOAuthDegradationCandidates returns all active, schedulable,
// non-deleted OpenAI OAuth accounts with preloaded GroupIDs, Proxy, and
// decrypted credentials.
func (r *accountRepository) ListOpenAIOAuthDegradationCandidates(ctx context.Context) ([]*service.Account, error) {
	if scoped := r.accountTransactionScope(ctx); scoped != r {
		return scoped.ListOpenAIOAuthDegradationCandidates(ctx)
	}
	if r.client == nil {
		return nil, errors.New("account repository ent client is not configured")
	}

	entAccounts, err := r.client.Account.Query().
		Where(
			dbaccount.PlatformEQ(service.PlatformOpenAI),
			dbaccount.TypeEQ(service.AccountTypeOAuth),
			dbaccount.StatusEQ(service.StatusActive),
			dbaccount.SchedulableEQ(true),
			dbaccount.ParentAccountIDIsNil(),
		).
		Order(dbent.Asc(dbaccount.FieldPriority), dbent.Asc(dbaccount.FieldID)).
		All(ctx)
	if err != nil {
		return nil, err
	}
	if len(entAccounts) == 0 {
		return []*service.Account{}, nil
	}

	svcAccounts, err := r.accountsToService(ctx, entAccounts)
	if err != nil {
		return nil, err
	}
	return serviceAccountsToPointers(svcAccounts), nil
}

// ListDegradedOpenAIAccounts returns all non-deleted OpenAI accounts whose
// extra->'gpt_degradation'->>'state' equals "degraded", with preloaded
// GroupIDs, Proxy, and decrypted credentials.
func (r *accountRepository) ListDegradedOpenAIAccounts(ctx context.Context) ([]*service.Account, error) {
	if scoped := r.accountTransactionScope(ctx); scoped != r {
		return scoped.ListDegradedOpenAIAccounts(ctx)
	}
	if r.client == nil {
		return nil, errors.New("account repository ent client is not configured")
	}

	entAccounts, err := r.client.Account.Query().
		Where(
			dbaccount.PlatformEQ(service.PlatformOpenAI),
			dbaccount.ParentAccountIDIsNil(),
			func(s *entsql.Selector) {
				s.Where(sqljson.ValueEQ(
					dbaccount.FieldExtra,
					string(service.GPTDegradationStateDegraded),
					sqljson.Path(service.AccountExtraGPTDegradationKey, "state"),
				))
			},
		).
		Order(dbent.Asc(dbaccount.FieldID)).
		All(ctx)
	if err != nil {
		return nil, err
	}
	if len(entAccounts) == 0 {
		return []*service.Account{}, nil
	}

	svcAccounts, err := r.accountsToService(ctx, entAccounts)
	if err != nil {
		return nil, err
	}
	return serviceAccountsToPointers(svcAccounts), nil
}

func serviceAccountsToPointers(accounts []service.Account) []*service.Account {
	out := make([]*service.Account, len(accounts))
	for i := range accounts {
		acc := accounts[i]
		out[i] = &acc
	}
	return out
}
