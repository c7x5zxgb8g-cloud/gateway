//go:build unit

package repository

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"

	"entgo.io/ent/dialect"
	entsql "entgo.io/ent/dialect/sql"
)

func newTestEnvelopeEncryptor(t *testing.T, rejectPlaintext bool) *crypto.EnvelopeEncryptor {
	t.Helper()
	kek := make([]byte, crypto.KEKSize)
	for i := range kek {
		kek[i] = byte(i + 1)
	}
	provider, err := crypto.NewLocalKEKProvider("v1", map[string][]byte{"v1": kek})
	require.NoError(t, err)
	enc, err := crypto.NewEnvelopeEncryptor(provider, crypto.EnvelopeOptions{
		RejectPlaintextOnRead: rejectPlaintext,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = enc.Close() })
	return enc
}

func newMockAccountRepo(t *testing.T) (*accountRepository, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })
	return newAccountRepositoryWithSQL(client, db, nil), mock
}

type captureJSONArgMatcher struct {
	captured map[string]any
}

func (m *captureJSONArgMatcher) Match(v driver.Value) bool {
	var raw []byte
	switch val := v.(type) {
	case string:
		raw = []byte(val)
	case []byte:
		raw = val
	default:
		return false
	}
	var parsed map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return false
	}
	m.captured = parsed
	return true
}

func accountRowColumns() []string {
	return []string{
		"id", "created_at", "updated_at", "deleted_at",
		"name", "notes", "platform", "type", "credentials", "extra",
		"concurrency", "priority", "rate_multiplier", "load_factor",
		"status", "error_message", "last_used_at", "expires_at", "auto_pause_on_expired",
		"schedulable", "rate_limited_at", "rate_limit_reset_at", "overload_until",
		"temp_unschedulable_until", "temp_unschedulable_reason",
		"session_window_start", "session_window_end", "session_window_status",
		"parent_account_id", "quota_dimension",
		"lifecycle_state", "health_score", "consecutive_failures",
		"state_changed_at", "warmup_until", "quarantine_reason", "oauth_expires_at",
		"proxy_id", "proxy_fallback_origin_id",
	}
}

func addAccountRow(rows *sqlmock.Rows, id int64, credsJSON string, proxyID any) *sqlmock.Rows {
	now := time.Now().UTC()
	return rows.AddRow(
		id, now, now, nil,
		"acc-test", nil, service.PlatformOpenAI, service.AccountTypeOAuth, []byte(credsJSON), []byte(`{}`),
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

func TestAccountRepoEncryptOnCreate_TwoStepTxAndPlaintextMetadata(t *testing.T) {
	repo, mock := newMockAccountRepo(t)
	enc := newTestEnvelopeEncryptor(t, false)
	repo.SetCredentialEncryptor(enc)

	expTS := time.Now().UTC().Add(time.Hour).Truncate(time.Second).Unix()
	insertCreds := &captureJSONArgMatcher{}
	updateCreds := &captureJSONArgMatcher{}

	mock.ExpectBegin()
	// Ent INSERT into "accounts": credentials MUST NOT contain sensitive keys,
	// while non-sensitive metadata and oauth_expires_at ARE present.
	mock.ExpectQuery(`(?s)INSERT INTO "accounts"`).
		WithArgs(
			sqlmock.AnyArg(), // created_at
			sqlmock.AnyArg(), // updated_at
			"oauth-acc",      // name
			service.PlatformOpenAI,
			service.AccountTypeOAuth,
			insertCreds,      // credentials (non-sensitive only)
			sqlmock.AnyArg(), // extra
			1,                // concurrency
			1,                // priority
			sqlmock.AnyArg(), // rate_multiplier default
			service.StatusActive,
			"",               // error_message
			false,            // auto_pause_on_expired
			true,             // schedulable
			"global",         // quota_dimension
			sqlmock.AnyArg(), // lifecycle_state default
			sqlmock.AnyArg(), // health_score default
			sqlmock.AnyArg(), // consecutive_failures default
			sqlmock.AnyArg(), // state_changed_at default
			sqlmock.AnyArg(), // oauth_expires_at extracted from plaintext expires_at
		).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(42)))

	mock.ExpectExec(`(?s)UPDATE accounts SET credentials = \$1::jsonb WHERE id = \$2 AND deleted_at IS NULL`).
		WithArgs(updateCreds, int64(42)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectCommit()

	// Outbox enqueue after commit (best-effort in Create)
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
		WillReturnResult(sqlmock.NewResult(1, 1))

	account := &service.Account{
		Name:        "oauth-acc",
		Platform:    service.PlatformOpenAI,
		Type:        service.AccountTypeOAuth,
		Concurrency: 1,
		Priority:    1,
		Status:      service.StatusActive,
		Schedulable: true,
		Credentials: map[string]any{
			"access_token":  "at-secret-123",
			"refresh_token": "rt-secret-456",
			"api_key":       "sk-secret-789",
			"email":         "alice@example.com",
			"project_id":    "proj-1",
			"expires_at":    expTS,
			"base_url":      "https://api.example.com",
		},
	}

	err := repo.Create(context.Background(), account)
	require.NoError(t, err)
	require.Equal(t, int64(42), account.ID)
	require.NoError(t, mock.ExpectationsWereMet())

	// Plaintext secrets MUST NEVER appear in the initial INSERT.
	require.NotContains(t, insertCreds.captured, "access_token")
	require.NotContains(t, insertCreds.captured, "refresh_token")
	require.NotContains(t, insertCreds.captured, "api_key")
	require.Equal(t, "alice@example.com", insertCreds.captured["email"])
	require.Equal(t, "proj-1", insertCreds.captured["project_id"])
	require.Equal(t, "https://api.example.com", insertCreds.captured["base_url"])

	// UPDATE inside the same tx MUST store enc:v1: ciphertexts for sensitive keys
	// and plaintext for non-sensitive keys.
	for _, k := range []string{"access_token", "refresh_token", "api_key"} {
		val, ok := updateCreds.captured[k].(string)
		require.True(t, ok, "key %s should be string", k)
		require.True(t, crypto.IsEnvelopeCiphertext(val), "key %s should be enc:v1: ciphertext", k)
	}
	require.Equal(t, "alice@example.com", updateCreds.captured["email"])
	require.Equal(t, "proj-1", updateCreds.captured["project_id"])
	require.Equal(t, "https://api.example.com", updateCreds.captured["base_url"])

	// Verify AAD binding decrypts back to exact plaintext secrets.
	dec, err := enc.DecryptCredentialMap(context.Background(), 42, updateCreds.captured)
	require.NoError(t, err)
	require.Equal(t, "at-secret-123", dec["access_token"])
	require.Equal(t, "rt-secret-456", dec["refresh_token"])
	require.Equal(t, "sk-secret-789", dec["api_key"])

	// Caller's in-memory account.Credentials MUST remain plaintext.
	require.Equal(t, "at-secret-123", account.Credentials["access_token"])
	require.Equal(t, "rt-secret-456", account.Credentials["refresh_token"])
	require.Equal(t, "sk-secret-789", account.Credentials["api_key"])
}

func TestAccountRepoEncryptOnCreate_RollsBackWhenEncryptionFails(t *testing.T) {
	repo, mock := newMockAccountRepo(t)
	enc := newTestEnvelopeEncryptor(t, false)
	require.NoError(t, enc.Close()) // Force ErrEncryptorClosed
	repo.SetCredentialEncryptor(enc)

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)INSERT INTO "accounts"`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(77)))
	mock.ExpectRollback()

	account := &service.Account{
		Name:        "fail-acc",
		Platform:    service.PlatformOpenAI,
		Type:        service.AccountTypeAPIKey,
		Concurrency: 1,
		Priority:    1,
		Status:      service.StatusActive,
		Schedulable: true,
		Credentials: map[string]any{"api_key": "sk-must-not-commit"},
	}

	err := repo.Create(context.Background(), account)
	require.ErrorIs(t, err, crypto.ErrEncryptorClosed)
	require.Equal(t, int64(0), account.ID)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepoEncryptOnUpdateCredentials(t *testing.T) {
	repo, mock := newMockAccountRepo(t)
	enc := newTestEnvelopeEncryptor(t, false)
	repo.SetCredentialEncryptor(enc)

	ctx := context.Background()
	storedEnc, _, err := enc.EncryptCredentialMap(ctx, 15, map[string]any{
		"api_key":  "sk-same-key",
		"base_url": "https://api.example.com",
	})
	require.NoError(t, err)
	storedJSON, err := json.Marshal(storedEnc)
	require.NoError(t, err)

	t.Run("unchanged decrypted credentials do not clear probe snapshot", func(t *testing.T) {
		updCreds := &captureJSONArgMatcher{}
		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT\s+credentials.*FOR NO KEY UPDATE`).
			WithArgs(int64(15), `{"base_url":"https://api.example.com"}`).
			WillReturnRows(sqlmock.NewRows([]string{
				"credentials", "is_apikey", "old_opencode", "new_opencode_invalid", "is_ollama", "ollama_base_changed",
			}).AddRow(storedJSON, true, false, false, false, false))
		mock.ExpectExec(`(?s)UPDATE accounts\s+SET\s+credentials = \$1::jsonb`).
			WithArgs(updCreds, int64(15), false, false, false).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
			WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectCommit()

		err := repo.UpdateCredentials(ctx, 15, map[string]any{
			"api_key":  "sk-same-key",
			"base_url": "https://api.example.com",
		})
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		require.True(t, crypto.IsEnvelopeCiphertext(updCreds.captured["api_key"].(string)))
		require.Equal(t, "https://api.example.com", updCreds.captured["base_url"])
	})

	t.Run("changed api_key triggers probe clear and writes new ciphertext", func(t *testing.T) {
		updCreds := &captureJSONArgMatcher{}
		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT\s+credentials.*FOR NO KEY UPDATE`).
			WithArgs(int64(15), `{"base_url":"https://api.example.com"}`).
			WillReturnRows(sqlmock.NewRows([]string{
				"credentials", "is_apikey", "old_opencode", "new_opencode_invalid", "is_ollama", "ollama_base_changed",
			}).AddRow(storedJSON, true, false, false, false, false))
		mock.ExpectExec(`(?s)UPDATE accounts\s+SET\s+credentials = \$1::jsonb`).
			WithArgs(updCreds, int64(15), false, false, true).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
			WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectCommit()

		err := repo.UpdateCredentials(ctx, 15, map[string]any{
			"api_key":  "sk-rotated-key",
			"base_url": "https://api.example.com",
		})
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		dec, decErr := enc.DecryptCredentialMap(ctx, 15, updCreds.captured)
		require.NoError(t, decErr)
		require.Equal(t, "sk-rotated-key", dec["api_key"])
	})
}

func TestAccountRepoEncryptOnBulkUpdate_PerAccountAAD(t *testing.T) {
	repo, mock := newMockAccountRepo(t)
	enc := newTestEnvelopeEncryptor(t, false)
	repo.SetCredentialEncryptor(enc)
	ctx := context.Background()

	stored10, _, err := enc.EncryptCredentialMap(ctx, 10, map[string]any{"api_key": "sk-old-10"})
	require.NoError(t, err)
	stored10JSON, _ := json.Marshal(stored10)
	stored20, _, err := enc.EncryptCredentialMap(ctx, 20, map[string]any{"api_key": "sk-new"})
	require.NoError(t, err)
	stored20JSON, _ := json.Marshal(stored20)

	creds10 := &captureJSONArgMatcher{}
	creds20 := &captureJSONArgMatcher{}

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT credentials FROM accounts WHERE id = \$1 AND deleted_at IS NULL FOR NO KEY UPDATE`).
		WithArgs(int64(10)).
		WillReturnRows(sqlmock.NewRows([]string{"credentials"}).AddRow(stored10JSON))
	mock.ExpectExec(`(?s)UPDATE accounts SET.*WHERE id = \$2 AND deleted_at IS NULL`).
		WithArgs(creds10, int64(10)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectQuery(`(?s)SELECT credentials FROM accounts WHERE id = \$1 AND deleted_at IS NULL FOR NO KEY UPDATE`).
		WithArgs(int64(20)).
		WillReturnRows(sqlmock.NewRows([]string{"credentials"}).AddRow(stored20JSON))
	mock.ExpectExec(`(?s)UPDATE accounts SET.*WHERE id = \$2 AND deleted_at IS NULL`).
		WithArgs(creds20, int64(20)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	affected, err := repo.BulkUpdate(ctx, []int64{10, 20}, service.AccountBulkUpdate{
		Credentials: map[string]any{
			"api_key":  "sk-new",
			"base_url": "https://api.example.com",
		},
	})
	require.NoError(t, err)
	require.Equal(t, int64(2), affected)
	require.NoError(t, mock.ExpectationsWereMet())

	ct10 := creds10.captured["api_key"].(string)
	ct20 := creds20.captured["api_key"].(string)
	require.True(t, crypto.IsEnvelopeCiphertext(ct10))
	require.True(t, crypto.IsEnvelopeCiphertext(ct20))
	require.Equal(t, "https://api.example.com", creds10.captured["base_url"])
	require.Equal(t, "https://api.example.com", creds20.captured["base_url"])

	// Each account ciphertext MUST be bound to its own account ID AAD.
	pt10, err := enc.Decrypt(ctx, ct10, crypto.AccountCredentialAAD(10, "api_key"))
	require.NoError(t, err)
	require.Equal(t, "sk-new", pt10)
	_, err = enc.Decrypt(ctx, ct10, crypto.AccountCredentialAAD(20, "api_key"))
	require.ErrorIs(t, err, crypto.ErrDecryptFailed)

	pt20, err := enc.Decrypt(ctx, ct20, crypto.AccountCredentialAAD(20, "api_key"))
	require.NoError(t, err)
	require.Equal(t, "sk-new", pt20)
}

func TestAccountRepoUpdateOAuthCredentialsIfUnchanged_CASWithEncryption(t *testing.T) {
	repo, mock := newMockAccountRepo(t)
	enc := newTestEnvelopeEncryptor(t, false)
	repo.SetCredentialEncryptor(enc)
	ctx := context.Background()

	expectedPlain := map[string]any{
		"access_token":  "at-v1",
		"refresh_token": "rt-v1",
		"email":         "oauth@example.com",
	}
	storedEncrypted, _, err := enc.EncryptCredentialMap(ctx, 55, expectedPlain)
	require.NoError(t, err)
	storedJSON, err := json.Marshal(storedEncrypted)
	require.NoError(t, err)

	nextExp := time.Now().UTC().Add(2 * time.Hour).Truncate(time.Second).Unix()
	nextPlain := map[string]any{
		"access_token":  "at-v2",
		"refresh_token": "rt-v2",
		"email":         "oauth@example.com",
		"expires_at":    nextExp,
	}

	t.Run("matches decrypted credentials and writes newly encrypted credentials", func(t *testing.T) {
		writtenCreds := &captureJSONArgMatcher{}
		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT a\.credentials\s+FROM accounts AS a.*FOR UPDATE`).
			WithArgs(int64(55), service.PlatformOpenAI, service.AccountTypeOAuth, nil).
			WillReturnRows(sqlmock.NewRows([]string{"credentials"}).AddRow(storedJSON))
		mock.ExpectExec(`(?s)WITH updated AS \(\s*UPDATE accounts AS a\s+SET credentials = \$1::jsonb,\s+oauth_expires_at = \$4::timestamptz`).
			WithArgs(writtenCreds, int64(55), service.SchedulerOutboxEventAccountChanged, sqlmock.AnyArg()).
			WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectCommit()

		ok, err := repo.UpdateOpenAIOAuthCredentialsIfUnchanged(ctx, 55, expectedPlain, nil, nextPlain)
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, mock.ExpectationsWereMet())

		require.True(t, crypto.IsEnvelopeCiphertext(writtenCreds.captured["access_token"].(string)))
		require.True(t, crypto.IsEnvelopeCiphertext(writtenCreds.captured["refresh_token"].(string)))
		require.Equal(t, "oauth@example.com", writtenCreds.captured["email"])

		dec, decErr := enc.DecryptCredentialMap(ctx, 55, writtenCreds.captured)
		require.NoError(t, decErr)
		require.Equal(t, "at-v2", dec["access_token"])
		require.Equal(t, "rt-v2", dec["refresh_token"])
	})

	t.Run("mismatch on decrypted credentials skips update and returns false", func(t *testing.T) {
		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)SELECT a\.credentials\s+FROM accounts AS a.*FOR UPDATE`).
			WithArgs(int64(55), service.PlatformOpenAI, service.AccountTypeOAuth, nil).
			WillReturnRows(sqlmock.NewRows([]string{"credentials"}).AddRow(storedJSON))
		mock.ExpectCommit()

		staleExpected := map[string]any{
			"access_token":  "at-stale",
			"refresh_token": "rt-v1",
			"email":         "oauth@example.com",
		}
		ok, err := repo.UpdateOpenAIOAuthCredentialsIfUnchanged(ctx, 55, staleExpected, nil, nextPlain)
		require.NoError(t, err)
		require.False(t, ok)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestAccountRepoReadDecryption_Phase12DualReadAndPhase3Reject(t *testing.T) {
	ctx := context.Background()

	encDual := newTestEnvelopeEncryptor(t, false)
	ctAccess, err := encDual.Encrypt(ctx, "at-enc", crypto.AccountCredentialAAD(101, "access_token"))
	require.NoError(t, err)
	ctRefresh, err := encDual.Encrypt(ctx, "rt-enc", crypto.AccountCredentialAAD(101, "refresh_token"))
	require.NoError(t, err)

	encryptedJSON, _ := json.Marshal(map[string]any{
		"access_token":  ctAccess,
		"refresh_token": ctRefresh,
		"email":         "enc@example.com",
	})
	plaintextJSON, _ := json.Marshal(map[string]any{
		"access_token":  "at-legacy-plain",
		"refresh_token": "rt-legacy-plain",
		"email":         "plain@example.com",
	})

	t.Run("phase 1/2 decrypts enc:v1: and passes legacy plaintext through", func(t *testing.T) {
		repo, mock := newMockAccountRepo(t)
		repo.SetCredentialEncryptor(encDual)

		// Account 101: encrypted
		mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE "accounts"\."id" = \$1`).
			WithArgs(int64(101)).
			WillReturnRows(addAccountRow(sqlmock.NewRows(accountRowColumns()), 101, string(encryptedJSON), nil))
		mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups"`).
			WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}))

		acc1, err := repo.GetByID(ctx, 101)
		require.NoError(t, err)
		require.Equal(t, "at-enc", acc1.Credentials["access_token"])
		require.Equal(t, "rt-enc", acc1.Credentials["refresh_token"])
		require.Equal(t, "enc@example.com", acc1.Credentials["email"])

		// Account 102: legacy plaintext
		mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE "accounts"\."id" = \$1`).
			WithArgs(int64(102)).
			WillReturnRows(addAccountRow(sqlmock.NewRows(accountRowColumns()), 102, string(plaintextJSON), nil))
		mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups"`).
			WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}))

		acc2, err := repo.GetByID(ctx, 102)
		require.NoError(t, err)
		require.Equal(t, "at-legacy-plain", acc2.Credentials["access_token"])
		require.Equal(t, "rt-legacy-plain", acc2.Credentials["refresh_token"])
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("phase 3 RejectPlaintextOnRead=true surfaces ErrPlaintextRejected on plaintext and succeeds on enc:v1:", func(t *testing.T) {
		encStrict := newTestEnvelopeEncryptor(t, true)
		repo, mock := newMockAccountRepo(t)
		repo.SetCredentialEncryptor(encStrict)

		// Encrypted account succeeds under Phase 3
		mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE "accounts"\."id" = \$1`).
			WithArgs(int64(101)).
			WillReturnRows(addAccountRow(sqlmock.NewRows(accountRowColumns()), 101, string(encryptedJSON), nil))
		mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups"`).
			WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}))

		acc1, err := repo.GetByID(ctx, 101)
		require.NoError(t, err)
		require.Equal(t, "at-enc", acc1.Credentials["access_token"])

		// Legacy plaintext account MUST fail with ErrPlaintextRejected
		mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE "accounts"\."id" = \$1`).
			WithArgs(int64(102)).
			WillReturnRows(addAccountRow(sqlmock.NewRows(accountRowColumns()), 102, string(plaintextJSON), nil))
		mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups"`).
			WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}))

		_, err = repo.GetByID(ctx, 102)
		require.ErrorIs(t, err, crypto.ErrPlaintextRejected)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestAccountRepoReadDecryption_AADTamperFailure(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, false)
	repo, mock := newMockAccountRepo(t)
	repo.SetCredentialEncryptor(enc)

	// Ciphertext encrypted for account 1, transplanted into account 2's DB row.
	ctForAccount1, err := enc.Encrypt(ctx, "sk-belongs-to-1", crypto.AccountCredentialAAD(1, "api_key"))
	require.NoError(t, err)
	tamperedJSON, _ := json.Marshal(map[string]any{"api_key": ctForAccount1})

	mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE "accounts"\."id" = \$1`).
		WithArgs(int64(2)).
		WillReturnRows(addAccountRow(sqlmock.NewRows(accountRowColumns()), 2, string(tamperedJSON), nil))
	mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups"`).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}))

	_, err = repo.GetByID(ctx, 2)
	require.ErrorIs(t, err, crypto.ErrDecryptFailed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepoBackfillEncryptedCredentials_PaginatedAndIdempotent(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, false)
	repo, mock := newMockAccountRepo(t)

	// Guard: nil encryptor fails closed.
	_, _, err := repo.BackfillEncryptedCredentials(ctx, 2)
	require.Error(t, err)

	repo.SetCredentialEncryptor(enc)

	acc1Plain := `{"access_token":"at-1","refresh_token":"rt-1","email":"u1@example.com"}`
	acc2CT, err := enc.Encrypt(ctx, "sk-2", crypto.AccountCredentialAAD(2, "api_key"))
	require.NoError(t, err)
	acc2AlreadyEnc, _ := json.Marshal(map[string]any{"api_key": acc2CT, "base_url": "https://api.example.com"})
	acc3CTAccess, err := enc.Encrypt(ctx, "at-3", crypto.AccountCredentialAAD(3, "access_token"))
	require.NoError(t, err)
	acc3Mixed, _ := json.Marshal(map[string]any{"access_token": acc3CTAccess, "refresh_token": "rt-3", "project_id": "p3"})

	upd1 := &captureJSONArgMatcher{}
	upd3 := &captureJSONArgMatcher{}

	// --- Run 1 (batchSize = 2: 2 pages) ---
	mock.ExpectQuery(`(?s)SELECT id, credentials\s+FROM accounts\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(0), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "credentials"}).
			AddRow(int64(1), []byte(acc1Plain)).
			AddRow(int64(2), acc2AlreadyEnc))
	mock.ExpectExec(`(?s)UPDATE accounts\s+SET credentials = \$1::jsonb, updated_at = NOW\(\)\s+WHERE id = \$2 AND deleted_at IS NULL AND credentials = \$3::jsonb`).
		WithArgs(upd1, int64(1), acc1Plain).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectQuery(`(?s)SELECT id, credentials\s+FROM accounts\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(2), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "credentials"}).
			AddRow(int64(3), acc3Mixed))
	mock.ExpectExec(`(?s)UPDATE accounts\s+SET credentials = \$1::jsonb, updated_at = NOW\(\)\s+WHERE id = \$2 AND deleted_at IS NULL AND credentials = \$3::jsonb`).
		WithArgs(upd3, int64(3), string(acc3Mixed)).
		WillReturnResult(sqlmock.NewResult(0, 1))

	processed, updated, err := repo.BackfillEncryptedCredentials(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, 3, processed)
	require.Equal(t, 2, updated)
	require.NoError(t, mock.ExpectationsWereMet())

	// Verify account 1 and 3 ciphertexts decrypt properly and non-sensitive keys stayed plaintext.
	require.Equal(t, "u1@example.com", upd1.captured["email"])
	require.True(t, crypto.IsEnvelopeCiphertext(upd1.captured["access_token"].(string)))
	require.True(t, crypto.IsEnvelopeCiphertext(upd1.captured["refresh_token"].(string)))
	dec1, err := enc.DecryptCredentialMap(ctx, 1, upd1.captured)
	require.NoError(t, err)
	require.Equal(t, "at-1", dec1["access_token"])
	require.Equal(t, "rt-1", dec1["refresh_token"])

	require.Equal(t, "p3", upd3.captured["project_id"])
	require.Equal(t, acc3CTAccess, upd3.captured["access_token"]) // already encrypted -> untouched
	require.True(t, crypto.IsEnvelopeCiphertext(upd3.captured["refresh_token"].(string)))
	dec3, err := enc.DecryptCredentialMap(ctx, 3, upd3.captured)
	require.NoError(t, err)
	require.Equal(t, "rt-3", dec3["refresh_token"])

	// --- Run 2 (idempotent: all rows already encrypted -> 0 updates) ---
	acc1NowEnc, _ := json.Marshal(upd1.captured)
	acc3NowEnc, _ := json.Marshal(upd3.captured)

	mock.ExpectQuery(`(?s)SELECT id, credentials\s+FROM accounts\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(0), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "credentials"}).
			AddRow(int64(1), acc1NowEnc).
			AddRow(int64(2), acc2AlreadyEnc))
	mock.ExpectQuery(`(?s)SELECT id, credentials\s+FROM accounts\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(2), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "credentials"}).
			AddRow(int64(3), acc3NowEnc))

	processed2, updated2, err := repo.BackfillEncryptedCredentials(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, 3, processed2)
	require.Equal(t, 0, updated2)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepoUpdateUpstreamBillingProbeSnapshot_CASWithEncryption(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, false)
	repo, mock := newMockAccountRepo(t)
	repo.SetCredentialEncryptor(enc)

	storedAccCreds, _, err := enc.EncryptCredentialMap(ctx, 17, map[string]any{
		"api_key":  "sk-probe",
		"base_url": "https://api.example.com",
	})
	require.NoError(t, err)
	storedAccJSON, _ := json.Marshal(storedAccCreds)
	storedProxyPass, err := enc.Encrypt(ctx, "proxy-pass", crypto.ProxyPasswordAAD(9))
	require.NoError(t, err)

	mock.ExpectBegin()
	mock.ExpectQuery(`(?s)SELECT protocol, host, port.*FOR SHARE`).
		WithArgs(int64(9)).
		WillReturnRows(sqlmock.NewRows([]string{"protocol", "host", "port", "username", "password", "status"}).
			AddRow("http", "127.0.0.1", 3128, "user", storedProxyPass, service.StatusActive))
	mock.ExpectQuery(`(?s)SELECT credentials\s+FROM accounts.*FOR UPDATE`).
		WithArgs(int64(17), service.PlatformOpenAI, service.AccountTypeAPIKey, int64(9), `{"status":"stale"}`, "null", "null").
		WillReturnRows(sqlmock.NewRows([]string{"credentials"}).AddRow(storedAccJSON))
	mock.ExpectExec(`(?s)UPDATE accounts\s+SET\s+extra =`).
		WithArgs(sqlmock.AnyArg(), int64(17), nil, "", "").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	proxyID := int64(9)
	account := &service.Account{
		ID:       17,
		Platform: service.PlatformOpenAI,
		Type:     service.AccountTypeAPIKey,
		Credentials: map[string]any{
			"api_key":  "sk-probe",
			"base_url": "https://api.example.com",
		},
		ProxyID: &proxyID,
		Proxy: &service.Proxy{
			ID:       proxyID,
			Protocol: "http",
			Host:     "127.0.0.1",
			Port:     3128,
			Username: "user",
			Password: "proxy-pass",
			Status:   service.StatusActive,
		},
		Extra: map[string]any{
			service.UpstreamBillingProbeExtraKey: map[string]any{"status": "stale"},
		},
	}

	err = repo.UpdateUpstreamBillingProbeSnapshot(ctx, account, &service.UpstreamBillingProbeSnapshot{Status: service.UpstreamBillingProbeStatusOK}, nil, service.BillingGroupInfo{})
	require.NoError(t, err)
	require.NoError(t, mock.ExpectationsWereMet())

	// Also ensure DB errors are not swallowed.
	mock.ExpectBegin().WillReturnError(errors.New("db down"))
	err = repo.UpdateUpstreamBillingProbeSnapshot(ctx, account, &service.UpstreamBillingProbeSnapshot{Status: service.UpstreamBillingProbeStatusOK}, nil, service.BillingGroupInfo{})
	require.ErrorContains(t, err, "db down")
}

func TestAccountRepoLockAndMergeAccountProbeExtraWithCrypto(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, false)
	repo, mock := newMockAccountRepo(t)
	repo.SetCredentialEncryptor(enc)

	storedEnc, _, err := enc.EncryptCredentialMap(ctx, 27, map[string]any{
		"api_key":  "sk-test",
		"base_url": "https://api.example.com",
	})
	require.NoError(t, err)
	storedJSON, err := json.Marshal(storedEnc)
	require.NoError(t, err)

	mock.ExpectQuery(`(?s)`+regexp.QuoteMeta("SELECT")+`.*`+regexp.QuoteMeta("FOR NO KEY UPDATE")).
		WithArgs(int64(27), service.PlatformOpenAI, service.AccountTypeAPIKey, `{"base_url":"https://api.example.com"}`, nil).
		WillReturnRows(sqlmock.NewRows([]string{
			"identity_unchanged", "ollama_group_unchanged", "ollama_proxy_unchanged",
			"enabled", "rate_sync_enabled", "snapshot",
			"ollama_session", "ollama_auto", "ollama_snapshot",
			"opencode_group_unchanged", "opencode_auto", "opencode_snapshot",
			"grok_observed_models", "upstream_model_metadata", "group_sync_enabled",
			"credentials",
		}).AddRow(
			true, false, true,
			[]byte(`true`), nil, []byte(`{"status":"ok"}`),
			nil, nil, nil,
			false, nil, nil,
			nil, nil, nil,
			storedJSON,
		))

	account := &service.Account{
		ID:       27,
		Platform: service.PlatformOpenAI,
		Type:     service.AccountTypeAPIKey,
		Credentials: map[string]any{
			"api_key":  "sk-test",
			"base_url": "https://api.example.com",
		},
	}

	got, err := lockAndMergeAccountProbeExtraWithCrypto(ctx, repo.client, account, service.AccountBillingSettingsUpdate{}, enc)
	require.NoError(t, err)
	require.Equal(t, map[string]any{"status": "ok"}, got[service.UpstreamBillingProbeExtraKey])
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestAccountRepoReadDecryption_PreloadedProxyPassword(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, true)
	repo, mock := newMockAccountRepo(t)
	repo.SetCredentialEncryptor(enc)

	ctKey, err := enc.Encrypt(ctx, "sk-101", crypto.AccountCredentialAAD(101, "api_key"))
	require.NoError(t, err)
	accJSON, _ := json.Marshal(map[string]any{"api_key": ctKey})
	ctProxyPass, err := enc.Encrypt(ctx, "proxy-secret-9", crypto.ProxyPasswordAAD(9))
	require.NoError(t, err)

	mock.ExpectQuery(`(?s)SELECT .* FROM "accounts" WHERE "accounts"\."id" = \$1`).
		WithArgs(int64(101)).
		WillReturnRows(addAccountRow(sqlmock.NewRows(accountRowColumns()), 101, string(accJSON), int64(9)))
	mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" IN \(\$1\)`).
		WithArgs(int64(9)).
		WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 9, "u9", ctProxyPass))
	mock.ExpectQuery(`(?s)SELECT .* FROM "account_groups"`).
		WillReturnRows(sqlmock.NewRows([]string{"account_id", "group_id", "priority", "created_at"}))

	acc, err := repo.GetByID(ctx, 101)
	require.NoError(t, err)
	require.Equal(t, "sk-101", acc.Credentials["api_key"])
	require.NotNil(t, acc.Proxy)
	require.Equal(t, "proxy-secret-9", acc.Proxy.Password)
	require.NoError(t, mock.ExpectationsWereMet())
}
