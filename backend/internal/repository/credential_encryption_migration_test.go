//go:build unit

package repository

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"testing/fstest"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/ent/migrate"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/stretchr/testify/require"
)

func TestCredentialEnvelopeEncryptionMigration259(t *testing.T) {
	const filename = "259_credential_envelope_encryption.sql"

	content, err := migrations.FS.ReadFile(filename)
	require.NoError(t, err)

	sqlText := string(content)
	nonTx, err := validateMigrationExecutionMode(filename, sqlText)
	require.NoError(t, err)
	require.False(t, nonTx, "259 must be transactional")

	normalized := strings.Join(strings.Fields(sqlText), " ")
	require.NotContains(t, strings.ToUpper(normalized), "CONCURRENTLY")
	require.Contains(t, normalized, "ALTER TABLE proxies ALTER COLUMN password TYPE TEXT;")

	// Verify Ent schema reflects TEXT column with no 100-char limit so enc:v1:... envelopes fit.
	var foundPasswordCol bool
	for _, col := range migrate.ProxiesColumns {
		if col.Name == "password" {
			foundPasswordCol = true
			require.Zero(t, col.Size, "proxies.password must not enforce MaxLen(100)")
			require.Equal(t, "text", col.SchemaType["postgres"])
			break
		}
	}
	require.True(t, foundPasswordCol, "proxies.password column must exist in Ent schema")

	// Verify migration applies cleanly through applyMigrationsFS in transactional mode.
	db, mock, err := sqlmock.New()
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	prepareMigrationsBootstrapExpectations(mock)
	mock.ExpectQuery("SELECT checksum FROM schema_migrations WHERE filename = \\$1").
		WithArgs(filename).
		WillReturnError(sql.ErrNoRows)
	mock.ExpectBegin()
	mock.ExpectExec("ALTER TABLE proxies ALTER COLUMN password TYPE TEXT").
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec("INSERT INTO schema_migrations \\(filename, checksum\\) VALUES \\(\\$1, \\$2\\)").
		WithArgs(filename, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()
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
