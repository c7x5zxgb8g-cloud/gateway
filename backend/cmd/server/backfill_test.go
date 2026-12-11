//go:build unit

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"regexp"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/stretchr/testify/require"
)

func testBackfillHexKEK(t *testing.T) string {
	t.Helper()
	b := make([]byte, crypto.KEKSize)
	_, err := rand.Read(b)
	require.NoError(t, err)
	return hex.EncodeToString(b)
}

func TestRunCredentialEncryptionBackfill_DisabledReturnsError(t *testing.T) {
	_, err := runCredentialEncryptionBackfill(context.Background(), nil, nil, nil, 500)
	require.Error(t, err)
	require.Contains(t, err.Error(), "disabled")

	_, err = runCredentialEncryptionBackfill(context.Background(), &config.Config{}, nil, nil, 500)
	require.Error(t, err)
	require.Contains(t, err.Error(), "disabled")
}

func TestRunCredentialEncryptionBackfill_InvalidKEKReturnsError(t *testing.T) {
	cfg := &config.Config{
		Security: config.SecurityConfig{
			CredentialEncryption: config.CredentialEncryptionConfig{
				Enabled:            true,
				Provider:           crypto.ProviderEnv,
				ActiveKeyID:        "kek-bad",
				Keys:               map[string]string{"kek-bad": "invalid"},
				DEKCacheTTLSeconds: 120,
				DEKCacheMaxEntries: 128,
			},
		},
	}
	_, err := runCredentialEncryptionBackfill(context.Background(), cfg, nil, nil, 500)
	require.Error(t, err)
}

func TestRunCredentialEncryptionBackfill_EncryptsPlaintextAndIsIdempotent(t *testing.T) {
	kekHex := testBackfillHexKEK(t)
	cfg := &config.Config{
		Security: config.SecurityConfig{
			CredentialEncryption: config.CredentialEncryptionConfig{
				Enabled:            true,
				Provider:           crypto.ProviderEnv,
				ActiveKeyID:        "kek-v1",
				Keys:               map[string]string{"kek-v1": kekHex},
				DEKCacheTTLSeconds: 120,
				DEKCacheMaxEntries: 128,
			},
		},
	}

	// Pre-encrypt an already-encrypted account and proxy to verify idempotent skipping.
	helperEnc, err := crypto.NewLocalKEKProviderFromEncoded("kek-v1", map[string]string{"kek-v1": kekHex})
	require.NoError(t, err)
	enc, err := crypto.NewEnvelopeEncryptor(helperEnc, crypto.EnvelopeOptions{})
	require.NoError(t, err)
	defer func() { _ = enc.Close() }()

	alreadyEncToken, err := enc.Encrypt(context.Background(), "tok-already", crypto.AccountCredentialAAD(2, "access_token"))
	require.NoError(t, err)
	alreadyEncProxyPass, err := enc.Encrypt(context.Background(), "pass-already", crypto.ProxyPasswordAAD(20))
	require.NoError(t, err)

	plainAccRaw, err := json.Marshal(map[string]any{
		"email":        "user1@example.com",
		"access_token": "tok-plain-1",
	})
	require.NoError(t, err)
	encAccRaw, err := json.Marshal(map[string]any{
		"email":        "user2@example.com",
		"access_token": alreadyEncToken,
	})
	require.NoError(t, err)

	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	// Run 1 (batchSize=2): 2 accounts (fills page -> triggers follow-up empty page; 1 plaintext -> updated, 1 encrypted -> skipped)
	accQueryRe := regexp.QuoteMeta(`SELECT id, credentials FROM accounts WHERE id > $1 AND deleted_at IS NULL ORDER BY id ASC LIMIT $2`)
	accUpdateRe := regexp.QuoteMeta(`UPDATE accounts SET credentials = $1::jsonb, updated_at = NOW() WHERE id = $2 AND deleted_at IS NULL AND credentials = $3::jsonb`)

	mock.ExpectQuery(accQueryRe).
		WithArgs(int64(0), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "credentials"}).
			AddRow(int64(1), plainAccRaw).
			AddRow(int64(2), encAccRaw))
	mock.ExpectExec(accUpdateRe).
		WithArgs(sqlmock.AnyArg(), int64(1), string(plainAccRaw)).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(accQueryRe).
		WithArgs(int64(2), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "credentials"}))

	// Run 1 (batchSize=2): 3 proxies across 2 pages (1 plaintext -> updated, 1 encrypted -> skipped, 1 empty -> skipped)
	proxyQueryRe := regexp.QuoteMeta(`SELECT id, COALESCE(password, '') FROM proxies WHERE id > $1 AND deleted_at IS NULL ORDER BY id ASC LIMIT $2`)
	proxyUpdateRe := regexp.QuoteMeta(`UPDATE proxies SET password = $1, updated_at = NOW() WHERE id = $2 AND deleted_at IS NULL AND password = $3`)

	mock.ExpectQuery(proxyQueryRe).
		WithArgs(int64(0), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}).
			AddRow(int64(10), "plain-proxy-pass").
			AddRow(int64(20), alreadyEncProxyPass))
	mock.ExpectExec(proxyUpdateRe).
		WithArgs(sqlmock.AnyArg(), int64(10), "plain-proxy-pass").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(proxyQueryRe).
		WithArgs(int64(20), 2).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}).
			AddRow(int64(30), ""))

	res1, err := runCredentialEncryptionBackfill(context.Background(), cfg, db, nil, 2)
	require.NoError(t, err)
	require.Equal(t, CredentialBackfillResult{
		AccountsProcessed: 2,
		AccountsUpdated:   1,
		ProxiesProcessed:  3,
		ProxiesUpdated:    1,
	}, res1)
	require.NoError(t, mock.ExpectationsWereMet())

	// Run 2 (idempotency with default batchSize=500): single partial page per table, 0 updates
	mock.ExpectQuery(accQueryRe).
		WithArgs(int64(0), 500).
		WillReturnRows(sqlmock.NewRows([]string{"id", "credentials"}).
			AddRow(int64(2), encAccRaw))
	mock.ExpectQuery(proxyQueryRe).
		WithArgs(int64(0), 500).
		WillReturnRows(sqlmock.NewRows([]string{"id", "password"}).
			AddRow(int64(20), alreadyEncProxyPass))

	res2, err := runCredentialEncryptionBackfill(context.Background(), cfg, db, nil, 0)
	require.NoError(t, err)
	require.Equal(t, CredentialBackfillResult{
		AccountsProcessed: 1,
		AccountsUpdated:   0,
		ProxiesProcessed:  1,
		ProxiesUpdated:    0,
	}, res2)
	require.NoError(t, mock.ExpectationsWereMet())
}
