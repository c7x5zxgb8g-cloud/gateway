//go:build unit

package repository

import (
	"context"
	"database/sql/driver"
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

func newMockProxyRepo(t *testing.T) (*proxyRepository, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	client := dbent.NewClient(dbent.Driver(entsql.OpenDB(dialect.Postgres, db)))
	t.Cleanup(func() { _ = client.Close() })
	return newProxyRepositoryWithSQL(client, db), mock
}

type captureStringArgMatcher struct {
	captured string
}

func (m *captureStringArgMatcher) Match(v driver.Value) bool {
	s, ok := v.(string)
	if !ok {
		return false
	}
	m.captured = s
	return true
}

func proxyRowColumns() []string {
	return []string{
		"id", "created_at", "updated_at", "deleted_at",
		"name", "protocol", "host", "port",
		"username", "password", "status",
		"expires_at", "fallback_mode", "backup_proxy_id", "expiry_warn_days",
		"asn", "subnet_cidr", "pool_role", "max_accounts",
		"quarantined_until", "quarantine_reason",
	}
}

func addProxyRow(rows *sqlmock.Rows, id int64, username, password string) *sqlmock.Rows {
	now := time.Now().UTC()
	return rows.AddRow(
		id, now, now, nil,
		"proxy-test", "http", "proxy.example.com", 8080,
		username, password, service.StatusActive,
		nil, service.FallbackModeNone, nil, 0,
		nil, nil, service.ProxyPoolRoleActive, 1,
		nil, nil,
	)
}

func TestProxyRepoEncryptOnCreate_TwoStepTxAndNilSafe(t *testing.T) {
	ctx := context.Background()

	t.Run("encryptor configured: two-step tx never commits plaintext password", func(t *testing.T) {
		repo, mock := newMockProxyRepo(t)
		enc := newTestEnvelopeEncryptor(t, false)
		repo.SetCredentialEncryptor(enc)

		capturedCiphertext := &captureStringArgMatcher{}

		mock.ExpectBegin()
		// INSERT must NOT contain the password column / plaintext value.
		mock.ExpectQuery(`(?s)INSERT INTO "proxies" \([^)]+\) VALUES`).
			WithArgs(
				sqlmock.AnyArg(), // created_at
				sqlmock.AnyArg(), // updated_at
				"my-proxy",
				"http",
				"proxy.example.com",
				8080,
				"alice",
				service.StatusActive,
				service.FallbackModeNone,
				0,
				service.ProxyPoolRoleActive,
				1,
			).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(31)))
		mock.ExpectExec(`(?s)UPDATE proxies SET password = \$1 WHERE id = \$2 AND deleted_at IS NULL`).
			WithArgs(capturedCiphertext, int64(31)).
			WillReturnResult(sqlmock.NewResult(0, 1))
		mock.ExpectCommit()

		p := &service.Proxy{
			Name:         "my-proxy",
			Protocol:     "http",
			Host:         "proxy.example.com",
			Port:         8080,
			Username:     "alice",
			Password:     "super-secret-pass",
			Status:       service.StatusActive,
			FallbackMode: service.FallbackModeNone,
		}
		err := repo.Create(ctx, p)
		require.NoError(t, err)
		require.Equal(t, int64(31), p.ID)
		require.NoError(t, mock.ExpectationsWereMet())

		require.True(t, crypto.IsEnvelopeCiphertext(capturedCiphertext.captured))
		dec, err := enc.Decrypt(ctx, capturedCiphertext.captured, crypto.ProxyPasswordAAD(31))
		require.NoError(t, err)
		require.Equal(t, "super-secret-pass", dec)
		// In-memory struct keeps plaintext for caller.
		require.Equal(t, "super-secret-pass", p.Password)
	})

	t.Run("encryptor failure rolls back tx", func(t *testing.T) {
		repo, mock := newMockProxyRepo(t)
		enc := newTestEnvelopeEncryptor(t, false)
		require.NoError(t, enc.Close())
		repo.SetCredentialEncryptor(enc)

		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)INSERT INTO "proxies"`).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(32)))
		mock.ExpectRollback()

		p := &service.Proxy{
			Name:         "fail-proxy",
			Protocol:     "http",
			Host:         "proxy.example.com",
			Port:         8080,
			Password:     "must-not-commit",
			Status:       service.StatusActive,
			FallbackMode: service.FallbackModeNone,
		}
		err := repo.Create(ctx, p)
		require.ErrorIs(t, err, crypto.ErrEncryptorClosed)
		require.Equal(t, int64(0), p.ID)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("nil encryptor preserves legacy plaintext single-statement insert", func(t *testing.T) {
		repo, mock := newMockProxyRepo(t)
		repo.SetCredentialEncryptor(nil)

		mock.ExpectQuery(`(?s)INSERT INTO "proxies"`).
			WithArgs(
				sqlmock.AnyArg(),
				sqlmock.AnyArg(),
				"legacy-proxy",
				"http",
				"proxy.example.com",
				8080,
				"plain-pass",
				service.StatusActive,
				service.FallbackModeNone,
				0,
				service.ProxyPoolRoleActive,
				1,
			).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))

		p := &service.Proxy{
			Name:         "legacy-proxy",
			Protocol:     "http",
			Host:         "proxy.example.com",
			Port:         8080,
			Password:     "plain-pass",
			Status:       service.StatusActive,
			FallbackMode: service.FallbackModeNone,
		}
		err := repo.Create(ctx, p)
		require.NoError(t, err)
		require.Equal(t, int64(33), p.ID)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestProxyRepoEncryptOnUpdate_IdentityComparisonAndCiphertextWrite(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, false)
	storedCT, err := enc.Encrypt(ctx, "same-secret", crypto.ProxyPasswordAAD(9))
	require.NoError(t, err)

	t.Run("non-identity edit with encrypted stored password skips probe invalidation", func(t *testing.T) {
		repo, mock := newMockProxyRepo(t)
		repo.SetCredentialEncryptor(enc)

		writtenPassword := &captureStringArgMatcher{}

		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)` + regexp.QuoteMeta("SELECT protocol, host, port") + `.*` + regexp.QuoteMeta("FOR NO KEY UPDATE")).
			WithArgs(int64(9)).
			WillReturnRows(sqlmock.NewRows([]string{"protocol", "host", "port", "username", "password", "status"}).
				AddRow("http", "same.example", 8080, "user", storedCT, service.StatusActive))
		mock.ExpectExec(`(?s)UPDATE "proxies" SET`).
			WithArgs(
				sqlmock.AnyArg(), // updated_at
				"renamed",        // name
				"http",           // protocol
				"same.example",   // host
				8080,             // port
				"user",           // username
				writtenPassword,  // encrypted password
				service.StatusActive,
				service.FallbackModeNone,
				0,
				service.ProxyPoolRoleActive,
				1,
				int64(9),
			).
			WillReturnResult(sqlmock.NewResult(0, 1))
		expectProxyUpdateReload(mock, 9, "same.example", "user", storedCT)
		mock.ExpectCommit()

		p := &service.Proxy{
			ID:           9,
			Name:         "renamed",
			Protocol:     "http",
			Host:         "same.example",
			Port:         8080,
			Username:     "user",
			Password:     "same-secret",
			Status:       service.StatusActive,
			FallbackMode: service.FallbackModeNone,
		}
		err := repo.Update(ctx, p)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
		require.True(t, crypto.IsEnvelopeCiphertext(writtenPassword.captured))
		dec, decErr := enc.Decrypt(ctx, writtenPassword.captured, crypto.ProxyPasswordAAD(9))
		require.NoError(t, decErr)
		require.Equal(t, "same-secret", dec)
		require.Equal(t, "same-secret", p.Password)
	})

	t.Run("password change invalidates bound probe snapshots", func(t *testing.T) {
		repo, mock := newMockProxyRepo(t)
		repo.SetCredentialEncryptor(enc)

		mock.ExpectBegin()
		mock.ExpectQuery(`(?s)` + regexp.QuoteMeta("SELECT protocol, host, port") + `.*` + regexp.QuoteMeta("FOR NO KEY UPDATE")).
			WithArgs(int64(9)).
			WillReturnRows(sqlmock.NewRows([]string{"protocol", "host", "port", "username", "password", "status"}).
				AddRow("http", "same.example", 8080, "user", storedCT, service.StatusActive))
		mock.ExpectExec(`(?s)UPDATE "proxies" SET`).WillReturnResult(sqlmock.NewResult(0, 1))
		expectProxyUpdateReload(mock, 9, "same.example", "user", storedCT)
		mock.ExpectQuery(`(?s)UPDATE accounts.*RETURNING id`).
			WithArgs(int64(9)).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(17)))
		mock.ExpectExec(regexp.QuoteMeta("INSERT INTO scheduler_outbox")).
			WillReturnResult(sqlmock.NewResult(1, 1))
		mock.ExpectCommit()

		p := &service.Proxy{
			ID:           9,
			Name:         "proxy",
			Protocol:     "http",
			Host:         "same.example",
			Port:         8080,
			Username:     "user",
			Password:     "rotated-secret",
			Status:       service.StatusActive,
			FallbackMode: service.FallbackModeNone,
		}
		err := repo.Update(ctx, p)
		require.NoError(t, err)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestProxyRepoReadDecryption_Phase12DualReadAndPhase3Reject(t *testing.T) {
	ctx := context.Background()
	encDual := newTestEnvelopeEncryptor(t, false)
	ct1, err := encDual.Encrypt(ctx, "secret-1", crypto.ProxyPasswordAAD(1))
	require.NoError(t, err)

	t.Run("phase 1/2 decrypts enc:v1: and passes legacy plaintext through", func(t *testing.T) {
		repo, mock := newMockProxyRepo(t)
		repo.SetCredentialEncryptor(encDual)

		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" = \$1`).
			WithArgs(int64(1)).
			WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 1, "u1", ct1))

		got1, err := repo.GetByID(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, "secret-1", got1.Password)

		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" = \$1`).
			WithArgs(int64(2)).
			WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 2, "u2", "legacy-plain"))

		got2, err := repo.GetByID(ctx, 2)
		require.NoError(t, err)
		require.Equal(t, "legacy-plain", got2.Password)

		// ExistsByHostPortAuth decrypts stored ciphertext and matches plaintext query
		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE`).
			WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 1, "u1", ct1))
		exists, err := repo.ExistsByHostPortAuth(ctx, "proxy.example.com", 8080, "u1", "secret-1")
		require.NoError(t, err)
		require.True(t, exists)

		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("phase 3 RejectPlaintextOnRead=true surfaces ErrPlaintextRejected", func(t *testing.T) {
		encStrict := newTestEnvelopeEncryptor(t, true)
		repo, mock := newMockProxyRepo(t)
		repo.SetCredentialEncryptor(encStrict)

		// Encrypted succeeds
		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" = \$1`).
			WithArgs(int64(1)).
			WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 1, "u1", ct1))
		got1, err := repo.GetByID(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, "secret-1", got1.Password)

		// Plaintext fails closed with ErrPlaintextRejected
		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" = \$1`).
			WithArgs(int64(2)).
			WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 2, "u2", "legacy-plain"))
		_, err = repo.GetByID(ctx, 2)
		require.ErrorIs(t, err, crypto.ErrPlaintextRejected)

		// ListActive also surfaces ErrPlaintextRejected
		mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE`).
			WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 2, "u2", "legacy-plain"))
		_, err = repo.ListActive(ctx)
		require.ErrorIs(t, err, crypto.ErrPlaintextRejected)

		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestProxyRepoReadDecryption_AADTamperFailure(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, false)
	repo, mock := newMockProxyRepo(t)
	repo.SetCredentialEncryptor(enc)

	// Ciphertext bound to proxy 1, transplanted onto proxy 2's row.
	ctProxy1, err := enc.Encrypt(ctx, "pass-for-1", crypto.ProxyPasswordAAD(1))
	require.NoError(t, err)

	mock.ExpectQuery(`(?s)SELECT .* FROM "proxies" WHERE "proxies"\."id" = \$1`).
		WithArgs(int64(2)).
		WillReturnRows(addProxyRow(sqlmock.NewRows(proxyRowColumns()), 2, "u2", ctProxy1))

	_, err = repo.GetByID(ctx, 2)
	require.ErrorIs(t, err, crypto.ErrDecryptFailed)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestProxyRepoBackfillEncryptedPasswords_PaginatedAndIdempotent(t *testing.T) {
	ctx := context.Background()
	enc := newTestEnvelopeEncryptor(t, false)
	repo, mock := newMockProxyRepo(t)

	// Guard: nil encryptor fails closed.
	_, _, err := repo.BackfillEncryptedPasswords(ctx, 2)
	require.Error(t, err)

	repo.SetCredentialEncryptor(enc)

	ct3, err := enc.Encrypt(ctx, "already-enc-3", crypto.ProxyPasswordAAD(3))
	require.NoError(t, err)

	upd1 := &captureStringArgMatcher{}
	upd4 := &captureStringArgMatcher{}

	// --- Run 1 (batchSize = 2 across 3 queries: [1,2], [3,4], []) ---
	mock.ExpectQuery(`(?s)SELECT id, COALESCE\(password, ''\)\s+FROM proxies\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(0), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}).
			AddRow(int64(1), "pass-1").
			AddRow(int64(2), ""))
	mock.ExpectExec(`(?s)UPDATE proxies\s+SET password = \$1, updated_at = NOW\(\)\s+WHERE id = \$2 AND deleted_at IS NULL AND password = \$3`).
		WithArgs(upd1, int64(1), "pass-1").
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectQuery(`(?s)SELECT id, COALESCE\(password, ''\)\s+FROM proxies\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(2), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}).
			AddRow(int64(3), ct3).
			AddRow(int64(4), "pass-4"))
	mock.ExpectExec(`(?s)UPDATE proxies\s+SET password = \$1, updated_at = NOW\(\)\s+WHERE id = \$2 AND deleted_at IS NULL AND password = \$3`).
		WithArgs(upd4, int64(4), "pass-4").
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectQuery(`(?s)SELECT id, COALESCE\(password, ''\)\s+FROM proxies\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(4), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}))

	processed, updated, err := repo.BackfillEncryptedPasswords(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, 4, processed)
	require.Equal(t, 2, updated)
	require.NoError(t, mock.ExpectationsWereMet())

	require.True(t, crypto.IsEnvelopeCiphertext(upd1.captured))
	dec1, err := enc.Decrypt(ctx, upd1.captured, crypto.ProxyPasswordAAD(1))
	require.NoError(t, err)
	require.Equal(t, "pass-1", dec1)

	require.True(t, crypto.IsEnvelopeCiphertext(upd4.captured))
	dec4, err := enc.Decrypt(ctx, upd4.captured, crypto.ProxyPasswordAAD(4))
	require.NoError(t, err)
	require.Equal(t, "pass-4", dec4)

	// --- Run 2 (idempotent: all rows empty or already encrypted -> 0 updates) ---
	mock.ExpectQuery(`(?s)SELECT id, COALESCE\(password, ''\)\s+FROM proxies\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(0), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}).
			AddRow(int64(1), upd1.captured).
			AddRow(int64(2), ""))
	mock.ExpectQuery(`(?s)SELECT id, COALESCE\(password, ''\)\s+FROM proxies\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(2), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}).
			AddRow(int64(3), ct3).
			AddRow(int64(4), upd4.captured))
	mock.ExpectQuery(`(?s)SELECT id, COALESCE\(password, ''\)\s+FROM proxies\s+WHERE id > \$1 AND deleted_at IS NULL\s+ORDER BY id ASC\s+LIMIT \$2`).
		WithArgs(int64(4), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}))

	processed2, updated2, err := repo.BackfillEncryptedPasswords(ctx, 2)
	require.NoError(t, err)
	require.Equal(t, 4, processed2)
	require.Equal(t, 0, updated2)
	require.NoError(t, mock.ExpectationsWereMet())
}
