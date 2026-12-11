//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestProxyRepository_QuarantineProxiesByASNOrSubnet(t *testing.T) {
	t.Run("empty ASN and subnet short-circuits without SQL", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &proxyRepository{sql: db}
		ids, err := repo.QuarantineProxiesByASNOrSubnet(context.Background(), "  ", "", "asn_blast_radius_breaker", nil)
		require.NoError(t, err)
		require.Empty(t, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("ASN only quarantines matching non-deleted proxies", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &proxyRepository{sql: db}

		mock.ExpectQuery(`(?s)UPDATE proxies\s+SET pool_role = \$1,\s+quarantine_reason = \$2,\s+quarantined_until = \$3,\s+updated_at = NOW\(\)\s+WHERE deleted_at IS NULL\s+AND \(UPPER\(TRIM\(COALESCE\(asn, ''\)\)\) = \$4\)\s+RETURNING id`).
			WithArgs(service.ProxyPoolRoleQuarantined, "asn_blast_radius_breaker", nil, "AS15169").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(11)).AddRow(int64(22)))

		ids, err := repo.QuarantineProxiesByASNOrSubnet(context.Background(), " as15169 ", "", " asn_blast_radius_breaker ", nil)
		require.NoError(t, err)
		require.Equal(t, []int64{11, 22}, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("IPv4 /24 subnet matches subnet_cidr and IPv4 host prefix", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &proxyRepository{sql: db}
		until := time.Date(2026, 12, 12, 6, 0, 0, 0, time.UTC)

		mock.ExpectQuery(`(?s)UPDATE proxies\s+SET pool_role = \$1,\s+quarantine_reason = \$2,\s+quarantined_until = \$3,\s+updated_at = NOW\(\)\s+WHERE deleted_at IS NULL\s+AND \(\(TRIM\(COALESCE\(subnet_cidr, ''\)\) = \$4 OR host LIKE \$5\)\)\s+RETURNING id`).
			WithArgs(service.ProxyPoolRoleQuarantined, "subnet_blast", until, "203.0.113.0/24", "203.0.113.%").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(33)))

		ids, err := repo.QuarantineProxiesByASNOrSubnet(context.Background(), "", "203.0.113.42/24", "subnet_blast", &until)
		require.NoError(t, err)
		require.Equal(t, []int64{33}, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("combined ASN and IPv4 /24 subnet uses OR predicate", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &proxyRepository{sql: db}

		mock.ExpectQuery(`(?s)UPDATE proxies\s+SET pool_role = \$1,\s+quarantine_reason = \$2,\s+quarantined_until = \$3,\s+updated_at = NOW\(\)\s+WHERE deleted_at IS NULL\s+AND \(UPPER\(TRIM\(COALESCE\(asn, ''\)\)\) = \$4 OR \(TRIM\(COALESCE\(subnet_cidr, ''\)\) = \$5 OR host LIKE \$6\)\)\s+RETURNING id`).
			WithArgs(service.ProxyPoolRoleQuarantined, "asn_blast_radius_breaker", nil, "AS13335", "198.51.100.0/24", "198.51.100.%").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(44)).AddRow(int64(55)))

		ids, err := repo.QuarantineProxiesByASNOrSubnet(context.Background(), "AS13335", "198.51.100.0/24", "asn_blast_radius_breaker", nil)
		require.NoError(t, err)
		require.Equal(t, []int64{44, 55}, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("IPv6 /64 subnet matches exact subnet_cidr only", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		repo := &proxyRepository{sql: db}

		mock.ExpectQuery(`(?s)UPDATE proxies\s+SET pool_role = \$1,\s+quarantine_reason = \$2,\s+quarantined_until = \$3,\s+updated_at = NOW\(\)\s+WHERE deleted_at IS NULL\s+AND \(TRIM\(COALESCE\(subnet_cidr, ''\)\) = \$4\)\s+RETURNING id`).
			WithArgs(service.ProxyPoolRoleQuarantined, "ipv6_blast", nil, "2001:db8:abcd:12::/64").
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(int64(66)))

		ids, err := repo.QuarantineProxiesByASNOrSubnet(context.Background(), "", "2001:db8:abcd:12::1/64", "ipv6_blast", nil)
		require.NoError(t, err)
		require.Equal(t, []int64{66}, ids)
		require.NoError(t, mock.ExpectationsWereMet())
	})
}

func TestIPv4Slash24HostPrefixPattern(t *testing.T) {
	require.Equal(t, "203.0.113.%", ipv4Slash24HostPrefixPattern("203.0.113.0/24"))
	require.Equal(t, "203.0.113.%", ipv4Slash24HostPrefixPattern("203.0.113.77/24"))
	require.Equal(t, "", ipv4Slash24HostPrefixPattern("203.0.0.0/16"))
	require.Equal(t, "", ipv4Slash24HostPrefixPattern("2001:db8::/64"))
	require.Equal(t, "", ipv4Slash24HostPrefixPattern("not-a-cidr"))
}
