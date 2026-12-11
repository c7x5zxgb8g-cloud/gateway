package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"sort"
	"strings"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/ent/proxy"
	"github.com/Wei-Shaw/sub2api/internal/pkg/crypto"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/pkg/pagination"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/lib/pq"

	entsql "entgo.io/ent/dialect/sql"
)

var (
	_ service.ProxyIsolationRepository = (*proxyRepository)(nil)
	_ service.ASNProxyQuarantineRepo   = (*proxyRepository)(nil)
)

// sqlQuerier 已替换为 sqlExecutor（定义在 group_repo.go），
// proxyRepository 使用同一接口以支持 ExecContext。
type proxyRepository struct {
	client              *dbent.Client
	sql                 sqlExecutor
	credentialEncryptor *crypto.EnvelopeEncryptor
}

const proxyProbeOutboxAccountChunkSize = 500

const defaultCredentialBackfillBatchSize = 500

func NewProxyRepository(client *dbent.Client, sqlDB *sql.DB) service.ProxyRepository {
	return newProxyRepositoryWithSQL(client, sqlDB)
}

func newProxyRepositoryWithSQL(client *dbent.Client, sqlq sqlExecutor) *proxyRepository {
	return &proxyRepository{client: client, sql: sqlq}
}

// SetCredentialEncryptor configures the optional envelope encryptor for proxy
// passwords. Passing nil disables encryption (legacy passthrough).
func (r *proxyRepository) SetCredentialEncryptor(enc *crypto.EnvelopeEncryptor) {
	if r == nil {
		return
	}
	r.credentialEncryptor = enc
}

func (r *proxyRepository) encryptProxyPassword(ctx context.Context, proxyID int64, password string) (string, error) {
	if r == nil || r.credentialEncryptor == nil || password == "" || crypto.IsEnvelopeCiphertext(password) {
		return password, nil
	}
	return r.credentialEncryptor.Encrypt(ctx, password, crypto.ProxyPasswordAAD(proxyID))
}

func (r *proxyRepository) decryptProxyPassword(ctx context.Context, proxyID int64, password string) (string, error) {
	if r == nil || r.credentialEncryptor == nil || password == "" {
		return password, nil
	}
	return r.credentialEncryptor.Decrypt(ctx, password, crypto.ProxyPasswordAAD(proxyID))
}

func (r *proxyRepository) proxyEntityToServiceWithCrypto(ctx context.Context, m *dbent.Proxy) (*service.Proxy, error) {
	out := proxyEntityToService(m)
	if out == nil || r == nil || r.credentialEncryptor == nil || out.Password == "" {
		return out, nil
	}
	dec, err := r.credentialEncryptor.Decrypt(ctx, out.Password, crypto.ProxyPasswordAAD(out.ID))
	if err != nil {
		return nil, err
	}
	out.Password = dec
	return out, nil
}

func (r *proxyRepository) Create(ctx context.Context, proxyIn *service.Proxy) error {
	poolRole := normalizeProxyPoolRole(proxyIn.PoolRole)
	maxAccounts := normalizeProxyMaxAccounts(proxyIn.MaxAccounts)

	encryptPassword := r.credentialEncryptor != nil && proxyIn.Password != "" && !crypto.IsEnvelopeCiphertext(proxyIn.Password)
	client := r.client
	var tx *dbent.Tx
	if encryptPassword {
		if contextTx := dbent.TxFromContext(ctx); contextTx != nil {
			client = contextTx.Client()
		} else {
			var err error
			tx, err = r.client.Tx(ctx)
			if err != nil && !errors.Is(err, dbent.ErrTxStarted) {
				return err
			}
			if tx != nil {
				defer func() { _ = tx.Rollback() }()
				ctx = dbent.NewTxContext(ctx, tx)
				client = tx.Client()
			}
		}
	}

	builder := client.Proxy.Create().
		SetName(proxyIn.Name).
		SetProtocol(proxyIn.Protocol).
		SetHost(proxyIn.Host).
		SetPort(proxyIn.Port).
		SetStatus(proxyIn.Status).
		SetFallbackMode(proxyIn.FallbackMode).
		SetExpiryWarnDays(proxyIn.ExpiryWarnDays).
		SetPoolRole(poolRole).
		SetMaxAccounts(maxAccounts)
	if proxyIn.Username != "" {
		builder.SetUsername(proxyIn.Username)
	}
	if proxyIn.Password != "" && !encryptPassword {
		builder.SetPassword(proxyIn.Password)
	}
	if proxyIn.ExpiresAt != nil {
		builder.SetExpiresAt(*proxyIn.ExpiresAt)
	}
	if proxyIn.BackupProxyID != nil {
		builder.SetBackupProxyID(*proxyIn.BackupProxyID)
	}
	if asn := strings.TrimSpace(proxyIn.ASN); asn != "" {
		builder.SetAsn(asn)
	}
	if subnet := strings.TrimSpace(proxyIn.SubnetCIDR); subnet != "" {
		builder.SetSubnetCidr(subnet)
	}
	if proxyIn.QuarantinedUntil != nil {
		builder.SetQuarantinedUntil(*proxyIn.QuarantinedUntil)
	}
	if reason := strings.TrimSpace(proxyIn.QuarantineReason); reason != "" {
		builder.SetQuarantineReason(reason)
	}

	created, err := builder.Save(ctx)
	if err != nil {
		return err
	}
	if encryptPassword {
		encryptedPassword, encErr := r.credentialEncryptor.Encrypt(ctx, proxyIn.Password, crypto.ProxyPasswordAAD(created.ID))
		if encErr != nil {
			return encErr
		}
		if _, err := client.ExecContext(ctx, `UPDATE proxies SET password = $1 WHERE id = $2 AND deleted_at IS NULL`, encryptedPassword, created.ID); err != nil {
			return err
		}
	}
	if tx != nil {
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	applyProxyEntityToService(proxyIn, created)
	return nil
}

func (r *proxyRepository) GetByID(ctx context.Context, id int64) (*service.Proxy, error) {
	m, err := r.client.Proxy.Get(ctx, id)
	if err != nil {
		if dbent.IsNotFound(err) {
			return nil, service.ErrProxyNotFound
		}
		return nil, err
	}
	return r.proxyEntityToServiceWithCrypto(ctx, m)
}

func (r *proxyRepository) ListByIDs(ctx context.Context, ids []int64) ([]service.Proxy, error) {
	if len(ids) == 0 {
		return []service.Proxy{}, nil
	}

	proxies, err := r.client.Proxy.Query().
		Where(proxy.IDIn(ids...)).
		All(ctx)
	if err != nil {
		return nil, err
	}

	out := make([]service.Proxy, 0, len(proxies))
	for i := range proxies {
		p, err := r.proxyEntityToServiceWithCrypto(ctx, proxies[i])
		if err != nil {
			return nil, err
		}
		if p != nil {
			out = append(out, *p)
		}
	}
	return out, nil
}

func (r *proxyRepository) Update(ctx context.Context, proxyIn *service.Proxy) error {
	client := r.client
	var tx *dbent.Tx
	if contextTx := dbent.TxFromContext(ctx); contextTx != nil {
		client = contextTx.Client()
	} else {
		var err error
		tx, err = r.client.Tx(ctx)
		if err != nil && err != dbent.ErrTxStarted {
			return err
		}
		if tx != nil {
			defer func() { _ = tx.Rollback() }()
			ctx = dbent.NewTxContext(ctx, tx)
			client = tx.Client()
		}
	}

	updated, err := r.updateProxyAndInvalidateProbeSnapshots(ctx, client, proxyIn)
	if err != nil {
		return err
	}
	if tx != nil {
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	applyProxyEntityToService(proxyIn, updated)
	return nil
}

type proxyProbeIdentity struct {
	protocol string
	host     string
	port     int
	username string
	password string
	status   string
}

func proxyProbeIdentityFromService(proxyIn *service.Proxy) proxyProbeIdentity {
	return proxyProbeIdentity{
		protocol: proxyIn.Protocol,
		host:     proxyIn.Host,
		port:     proxyIn.Port,
		username: proxyIn.Username,
		password: proxyIn.Password,
		status:   proxyIn.Status,
	}
}

func (r *proxyRepository) updateProxyAndInvalidateProbeSnapshots(ctx context.Context, client *dbent.Client, proxyIn *service.Proxy) (*dbent.Proxy, error) {
	currentIdentity, err := r.lockProxyProbeIdentity(ctx, client, proxyIn.ID)
	if err != nil {
		return nil, err
	}
	poolRole := normalizeProxyPoolRole(proxyIn.PoolRole)
	maxAccounts := normalizeProxyMaxAccounts(proxyIn.MaxAccounts)
	builder := client.Proxy.UpdateOneID(proxyIn.ID).
		SetName(proxyIn.Name).
		SetProtocol(proxyIn.Protocol).
		SetHost(proxyIn.Host).
		SetPort(proxyIn.Port).
		SetStatus(proxyIn.Status).
		SetFallbackMode(proxyIn.FallbackMode).
		SetExpiryWarnDays(proxyIn.ExpiryWarnDays).
		SetPoolRole(poolRole).
		SetMaxAccounts(maxAccounts)
	if proxyIn.Username != "" {
		builder.SetUsername(proxyIn.Username)
	} else {
		builder.ClearUsername()
	}
	if proxyIn.Password != "" {
		storedPassword, encErr := r.encryptProxyPassword(ctx, proxyIn.ID, proxyIn.Password)
		if encErr != nil {
			return nil, encErr
		}
		builder.SetPassword(storedPassword)
	} else {
		builder.ClearPassword()
	}
	if proxyIn.ExpiresAt != nil {
		builder.SetExpiresAt(*proxyIn.ExpiresAt)
	} else {
		builder.ClearExpiresAt()
	}
	if proxyIn.BackupProxyID != nil {
		builder.SetBackupProxyID(*proxyIn.BackupProxyID)
	} else {
		builder.ClearBackupProxyID()
	}
	if asn := strings.TrimSpace(proxyIn.ASN); asn != "" {
		builder.SetAsn(asn)
	} else {
		builder.ClearAsn()
	}
	if subnet := strings.TrimSpace(proxyIn.SubnetCIDR); subnet != "" {
		builder.SetSubnetCidr(subnet)
	} else {
		builder.ClearSubnetCidr()
	}
	if proxyIn.QuarantinedUntil != nil {
		builder.SetQuarantinedUntil(*proxyIn.QuarantinedUntil)
	} else {
		builder.ClearQuarantinedUntil()
	}
	if reason := strings.TrimSpace(proxyIn.QuarantineReason); reason != "" {
		builder.SetQuarantineReason(reason)
	} else {
		builder.ClearQuarantineReason()
	}

	updated, err := builder.Save(ctx)
	if dbent.IsNotFound(err) {
		return nil, service.ErrProxyNotFound
	}
	if err != nil {
		return nil, err
	}
	targetIdentity := proxyProbeIdentityFromService(proxyIn)
	if r.credentialEncryptor != nil && targetIdentity.password != "" && crypto.IsEnvelopeCiphertext(targetIdentity.password) {
		decTarget, decErr := r.credentialEncryptor.Decrypt(ctx, targetIdentity.password, crypto.ProxyPasswordAAD(proxyIn.ID))
		if decErr != nil {
			return nil, decErr
		}
		targetIdentity.password = decTarget
	}
	if currentIdentity == targetIdentity {
		return updated, nil
	}
	accountIDs, err := invalidateProxyProbeSnapshots(ctx, client, proxyIn.ID)
	if err != nil {
		return nil, err
	}
	if err := enqueueProxyProbeAccountChanges(ctx, client, accountIDs); err != nil {
		return nil, err
	}
	return updated, nil
}

func (r *proxyRepository) lockProxyProbeIdentity(ctx context.Context, client *dbent.Client, proxyID int64) (proxyProbeIdentity, error) {
	rows, err := client.QueryContext(ctx, `
		SELECT protocol, host, port, COALESCE(username, ''), COALESCE(password, ''), status
		FROM proxies
		WHERE id = $1 AND deleted_at IS NULL
		FOR NO KEY UPDATE
	`, proxyID)
	if err != nil {
		return proxyProbeIdentity{}, err
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return proxyProbeIdentity{}, err
		}
		return proxyProbeIdentity{}, service.ErrProxyNotFound
	}
	var identity proxyProbeIdentity
	if err := rows.Scan(&identity.protocol, &identity.host, &identity.port, &identity.username, &identity.password, &identity.status); err != nil {
		return proxyProbeIdentity{}, err
	}
	if err := rows.Err(); err != nil {
		return proxyProbeIdentity{}, err
	}
	if r.credentialEncryptor != nil && identity.password != "" {
		dec, decErr := r.credentialEncryptor.Decrypt(ctx, identity.password, crypto.ProxyPasswordAAD(proxyID))
		if decErr != nil {
			return proxyProbeIdentity{}, decErr
		}
		identity.password = dec
	}
	return identity, nil
}

func invalidateProxyProbeSnapshots(ctx context.Context, exec sqlExecutor, proxyID int64) ([]int64, error) {
	rows, err := exec.QueryContext(ctx, `
		UPDATE accounts
		SET extra = COALESCE(extra, '{}'::jsonb)
				- 'upstream_billing_probe'
				- 'ollama_cloud_usage_snapshot'
				- 'opencode_go_usage_snapshot',
			updated_at = NOW()
		WHERE proxy_id = $1
			AND type = 'apikey'
			AND (
				(extra ? 'upstream_billing_probe'
					AND extra -> 'upstream_billing_probe' <> 'null'::jsonb)
				OR (platform IN (`+ollamaCloudUsagePlatformsSQL+`)
					AND extra ? 'ollama_cloud_usage_snapshot'
					AND extra -> 'ollama_cloud_usage_snapshot' <> 'null'::jsonb)
				-- OpenCode 快照可能挂在 opencode_go 平台账号或挂载白名单平台账号上。
				OR ((platform = 'opencode_go' OR platform IN (`+opencodeGoUsageMountPlatformsSQL+`))
					AND extra ? 'opencode_go_usage_snapshot'
					AND extra -> 'opencode_go_usage_snapshot' <> 'null'::jsonb)
			)
			AND deleted_at IS NULL
		RETURNING id
	`, proxyID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	accountIDs := make([]int64, 0)
	for rows.Next() {
		var accountID int64
		if err := rows.Scan(&accountID); err != nil {
			return nil, err
		}
		accountIDs = append(accountIDs, accountID)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return accountIDs, nil
}

func enqueueProxyProbeAccountChanges(ctx context.Context, exec sqlExecutor, accountIDs []int64) error {
	accountIDs = sortedUniqueAccountIDs(accountIDs)
	for start := 0; start < len(accountIDs); start += proxyProbeOutboxAccountChunkSize {
		end := start + proxyProbeOutboxAccountChunkSize
		if end > len(accountIDs) {
			end = len(accountIDs)
		}
		payload := map[string]any{"account_ids": accountIDs[start:end]}
		if err := enqueueSchedulerOutbox(ctx, exec, service.SchedulerOutboxEventAccountBulkChanged, nil, nil, payload); err != nil {
			return err
		}
	}
	return nil
}

func (r *proxyRepository) Delete(ctx context.Context, id int64) error {
	_, err := r.client.Proxy.Delete().Where(proxy.IDEQ(id)).Exec(ctx)
	return err
}

func (r *proxyRepository) List(ctx context.Context, params pagination.PaginationParams) ([]service.Proxy, *pagination.PaginationResult, error) {
	return r.ListWithFilters(ctx, params, "", "", "")
}

// ListWithFilters lists proxies with optional filtering by protocol, status, and search query
func (r *proxyRepository) ListWithFilters(ctx context.Context, params pagination.PaginationParams, protocol, status, search string) ([]service.Proxy, *pagination.PaginationResult, error) {
	q := r.filteredProxyQuery(protocol, status, search)

	total, err := q.Count(ctx)
	if err != nil {
		return nil, nil, err
	}

	proxiesQuery := q.
		Offset(params.Offset()).
		Limit(params.Limit())
	for _, order := range proxyListOrder(params) {
		proxiesQuery = proxiesQuery.Order(order)
	}

	proxies, err := proxiesQuery.All(ctx)
	if err != nil {
		return nil, nil, err
	}

	outProxies := make([]service.Proxy, 0, len(proxies))
	for i := range proxies {
		p, err := r.proxyEntityToServiceWithCrypto(ctx, proxies[i])
		if err != nil {
			return nil, nil, err
		}
		if p != nil {
			outProxies = append(outProxies, *p)
		}
	}

	return outProxies, paginationResultFromTotal(int64(total), params), nil
}

// ListWithFiltersAndAccountCount lists proxies with filters and includes account count per proxy
func (r *proxyRepository) ListWithFiltersAndAccountCount(ctx context.Context, params pagination.PaginationParams, protocol, status, search string) ([]service.ProxyWithAccountCount, *pagination.PaginationResult, error) {
	q := r.filteredProxyQuery(protocol, status, search)

	total, err := q.Count(ctx)
	if err != nil {
		return nil, nil, err
	}

	if strings.EqualFold(strings.TrimSpace(params.SortBy), "account_count") {
		return r.listWithAccountCountSort(ctx, q, params, total)
	}

	proxiesQuery := q.
		Offset(params.Offset()).
		Limit(params.Limit())
	for _, order := range proxyListOrder(params) {
		proxiesQuery = proxiesQuery.Order(order)
	}

	proxies, err := proxiesQuery.All(ctx)
	if err != nil {
		return nil, nil, err
	}

	return r.buildProxyWithAccountCountResult(ctx, proxies, params, int64(total))
}

func (r *proxyRepository) filteredProxyQuery(protocol, status, search string) *dbent.ProxyQuery {
	q := r.client.Proxy.Query()
	if protocol != "" {
		q = q.Where(proxy.ProtocolEQ(protocol))
	}
	if status != "" {
		q = q.Where(proxy.StatusEQ(status))
	}
	if search = strings.TrimSpace(search); search != "" {
		q = q.Where(proxy.Or(
			proxy.NameContainsFold(search),
			proxy.HostContainsFold(search),
		))
	}
	return q
}

func (r *proxyRepository) listWithAccountCountSort(ctx context.Context, q *dbent.ProxyQuery, params pagination.PaginationParams, total int) ([]service.ProxyWithAccountCount, *pagination.PaginationResult, error) {
	proxies, err := q.
		Order(dbent.Desc(proxy.FieldID)).
		All(ctx)
	if err != nil {
		return nil, nil, err
	}

	result, _, err := r.buildProxyWithAccountCountResult(ctx, proxies, params, int64(total))
	if err != nil {
		return nil, nil, err
	}

	sortOrder := params.NormalizedSortOrder(pagination.SortOrderDesc)
	sort.SliceStable(result, func(i, j int) bool {
		if result[i].AccountCount == result[j].AccountCount {
			return result[i].ID > result[j].ID
		}
		if sortOrder == pagination.SortOrderAsc {
			return result[i].AccountCount < result[j].AccountCount
		}
		return result[i].AccountCount > result[j].AccountCount
	})

	return paginateSlice(result, params), paginationResultFromTotal(int64(total), params), nil
}

func (r *proxyRepository) buildProxyWithAccountCountResult(ctx context.Context, proxies []*dbent.Proxy, params pagination.PaginationParams, total int64) ([]service.ProxyWithAccountCount, *pagination.PaginationResult, error) {
	counts, err := r.GetAccountCountsForProxies(ctx)
	if err != nil {
		return nil, nil, err
	}

	result := make([]service.ProxyWithAccountCount, 0, len(proxies))
	for i := range proxies {
		proxyOut, err := r.proxyEntityToServiceWithCrypto(ctx, proxies[i])
		if err != nil {
			return nil, nil, err
		}
		if proxyOut == nil {
			continue
		}
		result = append(result, service.ProxyWithAccountCount{
			Proxy:        *proxyOut,
			AccountCount: counts[proxyOut.ID],
		})
	}

	return result, paginationResultFromTotal(total, params), nil
}

func proxyListOrder(params pagination.PaginationParams) []func(*entsql.Selector) {
	sortBy := strings.ToLower(strings.TrimSpace(params.SortBy))
	sortOrder := params.NormalizedSortOrder(pagination.SortOrderDesc)

	var field string
	switch sortBy {
	case "name":
		field = proxy.FieldName
	case "protocol":
		field = proxy.FieldProtocol
	case "status":
		field = proxy.FieldStatus
	case "created_at":
		field = proxy.FieldCreatedAt
	case "expiry":
		// expires_at 可空(NULL=永不过期)。不写显式 NULLS:
		// dbent.Asc/Desc 不带 NULLS 子句,继承 PG 默认
		// (ASC→NULLS LAST、DESC→NULLS FIRST),即 NULL 视为最晚——
		// 升序垫底、降序置顶。
		field = proxy.FieldExpiresAt
	default:
		field = proxy.FieldID
	}

	if sortOrder == pagination.SortOrderAsc {
		return []func(*entsql.Selector){dbent.Asc(field), dbent.Asc(proxy.FieldID)}
	}
	return []func(*entsql.Selector){dbent.Desc(field), dbent.Desc(proxy.FieldID)}
}

func (r *proxyRepository) ListActive(ctx context.Context) ([]service.Proxy, error) {
	proxies, err := r.client.Proxy.Query().
		Where(proxy.StatusEQ(service.StatusActive)).
		All(ctx)
	if err != nil {
		return nil, err
	}
	outProxies := make([]service.Proxy, 0, len(proxies))
	for i := range proxies {
		p, err := r.proxyEntityToServiceWithCrypto(ctx, proxies[i])
		if err != nil {
			return nil, err
		}
		if p != nil {
			outProxies = append(outProxies, *p)
		}
	}
	return outProxies, nil
}

// ExistsByHostPortAuth checks if a proxy with the same host, port, username, and password exists
func (r *proxyRepository) ExistsByHostPortAuth(ctx context.Context, host string, port int, username, password string) (bool, error) {
	q := r.client.Proxy.Query().
		Where(proxy.HostEQ(host), proxy.PortEQ(port))

	if username == "" {
		q = q.Where(proxy.Or(proxy.UsernameIsNil(), proxy.UsernameEQ("")))
	} else {
		q = q.Where(proxy.UsernameEQ(username))
	}
	if password == "" {
		q = q.Where(proxy.Or(proxy.PasswordIsNil(), proxy.PasswordEQ("")))
	} else if r.credentialEncryptor != nil {
		proxies, err := q.All(ctx)
		if err != nil {
			return false, err
		}
		for _, p := range proxies {
			if p.Password == nil || *p.Password == "" {
				continue
			}
			dec, decErr := r.decryptProxyPassword(ctx, p.ID, *p.Password)
			if decErr != nil {
				return false, decErr
			}
			if dec == password {
				return true, nil
			}
		}
		return false, nil
	} else {
		q = q.Where(proxy.PasswordEQ(password))
	}

	count, err := q.Count(ctx)
	return count > 0, err
}

// CountAccountsByProxyID returns the number of accounts using a specific proxy
func (r *proxyRepository) CountAccountsByProxyID(ctx context.Context, proxyID int64) (int64, error) {
	var count int64
	if err := scanSingleRow(ctx, r.sql, "SELECT COUNT(*) FROM accounts WHERE proxy_id = $1 AND deleted_at IS NULL", []any{proxyID}, &count); err != nil {
		return 0, err
	}
	return count, nil
}

func (r *proxyRepository) ListAccountSummariesByProxyID(ctx context.Context, proxyID int64) ([]service.ProxyAccountSummary, error) {
	rows, err := r.sql.QueryContext(ctx, `
		SELECT id, name, platform, type, notes
		FROM accounts
		WHERE proxy_id = $1 AND deleted_at IS NULL
		ORDER BY id DESC
	`, proxyID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := make([]service.ProxyAccountSummary, 0)
	for rows.Next() {
		var (
			id       int64
			name     string
			platform string
			accType  string
			notes    sql.NullString
		)
		if err := rows.Scan(&id, &name, &platform, &accType, &notes); err != nil {
			return nil, err
		}
		var notesPtr *string
		if notes.Valid {
			notesPtr = &notes.String
		}
		out = append(out, service.ProxyAccountSummary{
			ID:       id,
			Name:     name,
			Platform: platform,
			Type:     accType,
			Notes:    notesPtr,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// GetAccountCountsForProxies returns a map of proxy ID to account count for all proxies
func (r *proxyRepository) GetAccountCountsForProxies(ctx context.Context) (counts map[int64]int64, err error) {
	rows, err := r.sql.QueryContext(ctx, "SELECT proxy_id, COUNT(*) AS count FROM accounts WHERE proxy_id IS NOT NULL AND deleted_at IS NULL GROUP BY proxy_id")
	if err != nil {
		return nil, err
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = closeErr
			counts = nil
		}
	}()

	counts = make(map[int64]int64)
	for rows.Next() {
		var proxyID, count int64
		if err = rows.Scan(&proxyID, &count); err != nil {
			return nil, err
		}
		counts[proxyID] = count
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return counts, nil
}

// ListActiveWithAccountCount returns all active proxies with account count, sorted by creation time descending
func (r *proxyRepository) ListActiveWithAccountCount(ctx context.Context) ([]service.ProxyWithAccountCount, error) {
	proxies, err := r.client.Proxy.Query().
		Where(proxy.StatusEQ(service.StatusActive)).
		Order(dbent.Desc(proxy.FieldCreatedAt)).
		All(ctx)
	if err != nil {
		return nil, err
	}

	// Get account counts
	counts, err := r.GetAccountCountsForProxies(ctx)
	if err != nil {
		return nil, err
	}

	// Build result with account counts
	result := make([]service.ProxyWithAccountCount, 0, len(proxies))
	for i := range proxies {
		proxyOut, err := r.proxyEntityToServiceWithCrypto(ctx, proxies[i])
		if err != nil {
			return nil, err
		}
		if proxyOut == nil {
			continue
		}
		result = append(result, service.ProxyWithAccountCount{
			Proxy:        *proxyOut,
			AccountCount: counts[proxyOut.ID],
		})
	}

	return result, nil
}

func normalizeProxyPoolRole(role string) string {
	trimmed := strings.TrimSpace(role)
	if trimmed == "" {
		return service.ProxyPoolRoleActive
	}
	return trimmed
}

func normalizeProxyMaxAccounts(maxAccounts int) int {
	if maxAccounts <= 0 {
		return 1
	}
	return maxAccounts
}

func (r *proxyRepository) executorFromContext(ctx context.Context) sqlExecutor {
	if tx := dbent.TxFromContext(ctx); tx != nil {
		return tx
	}
	return r.sql
}

// EnsureProxyCapacity enforces proxy availability and max_accounts (default 1)
// capacity for 1:1 static proxy isolation. When called inside a transaction,
// the proxy row is locked with FOR UPDATE to serialize concurrent bindings.
func (r *proxyRepository) EnsureProxyCapacity(ctx context.Context, proxyID int64, excludeAccountID int64) error {
	if proxyID <= 0 {
		return service.ErrProxyRequiredOrUnavailable
	}
	exec := r.executorFromContext(ctx)

	var (
		status           string
		poolRole         string
		maxAccounts      int
		expiresAt        sql.NullTime
		quarantinedUntil sql.NullTime
	)
	err := scanSingleRow(ctx, exec, `
		SELECT status, pool_role, max_accounts, expires_at, quarantined_until
		FROM proxies
		WHERE id = $1 AND deleted_at IS NULL
		FOR UPDATE
	`, []any{proxyID}, &status, &poolRole, &maxAccounts, &expiresAt, &quarantinedUntil)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return service.ErrProxyNotFound
		}
		return err
	}

	now := time.Now()
	p := service.Proxy{
		ID:          proxyID,
		Status:      status,
		PoolRole:    normalizeProxyPoolRole(poolRole),
		MaxAccounts: normalizeProxyMaxAccounts(maxAccounts),
	}
	if expiresAt.Valid {
		t := expiresAt.Time
		p.ExpiresAt = &t
	}
	if quarantinedUntil.Valid {
		t := quarantinedUntil.Time
		p.QuarantinedUntil = &t
	}
	if !p.IsActive() || p.IsExpired(now) || p.IsQuarantined(now) {
		return service.ErrProxyRequiredOrUnavailable
	}

	var boundCount int64
	if err := scanSingleRow(ctx, exec, `
		SELECT COUNT(*)
		FROM accounts
		WHERE proxy_id = $1
		  AND deleted_at IS NULL
		  AND ($2 <= 0 OR id <> $2)
	`, []any{proxyID, excludeAccountID}, &boundCount); err != nil {
		return err
	}

	if boundCount >= int64(p.EffectiveMaxAccounts()) {
		return service.ErrProxyAccountCapacityExceeded
	}
	return nil
}

// ClaimStandbyCleanProxy atomically claims a never-bound standby_clean proxy
// using PostgreSQL FOR UPDATE SKIP LOCKED and transitions its pool_role to active.
func (r *proxyRepository) ClaimStandbyCleanProxy(ctx context.Context, regionHint string, accountID int64) (*service.Proxy, error) {
	now := time.Now()
	if contextTx := dbent.TxFromContext(ctx); contextTx != nil {
		return r.claimStandbyCleanProxyOnExec(ctx, contextTx, now, regionHint, accountID)
	}

	tx, txErr := r.client.Tx(ctx)
	if txErr != nil {
		if txErr != dbent.ErrTxStarted {
			return nil, txErr
		}
		return r.claimStandbyCleanProxyOnExec(ctx, r.sql, now, regionHint, accountID)
	}

	claimed, err := r.claimStandbyCleanProxyOnExec(ctx, tx, now, regionHint, accountID)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if commitErr := tx.Commit(); commitErr != nil {
		return nil, commitErr
	}
	return claimed, nil
}

func (r *proxyRepository) claimStandbyCleanProxyOnExec(
	ctx context.Context,
	exec sqlExecutor,
	now time.Time,
	regionHint string,
	accountID int64,
) (*service.Proxy, error) {
	trimmedRegion := strings.TrimSpace(regionHint)
	regionPattern := ""
	if trimmedRegion != "" {
		regionPattern = "%" + trimmedRegion + "%"
	}

	rows, err := exec.QueryContext(ctx, `
		SELECT id, created_at, updated_at, name, protocol, host, port,
		       COALESCE(username, ''), COALESCE(password, ''), status,
		       expires_at, fallback_mode, backup_proxy_id, expiry_warn_days,
		       COALESCE(asn, ''), COALESCE(subnet_cidr, ''), pool_role,
		       max_accounts, quarantined_until, COALESCE(quarantine_reason, '')
		FROM proxies
		WHERE pool_role = $1
		  AND status = $2
		  AND deleted_at IS NULL
		  AND (expires_at IS NULL OR expires_at > $3)
		  AND (quarantined_until IS NULL OR quarantined_until <= $3)
		  AND id NOT IN (SELECT DISTINCT proxy_id FROM accounts WHERE proxy_id IS NOT NULL)
		ORDER BY
		  CASE
		    WHEN $4 <> '' AND (name ILIKE $5 OR COALESCE(asn, '') ILIKE $5 OR COALESCE(subnet_cidr, '') ILIKE $5) THEN 0
		    ELSE 1
		  END,
		  id ASC
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, service.ProxyPoolRoleStandbyClean, service.StatusActive, now, trimmedRegion, regionPattern)
	if err != nil {
		return nil, err
	}
	claimed, found, scanErr := scanSingleProxyRow(rows)
	if scanErr != nil {
		return nil, scanErr
	}
	if !found {
		return nil, service.ErrProxyRequiredOrUnavailable
	}
	if claimed.Password != "" {
		dec, decErr := r.decryptProxyPassword(ctx, claimed.ID, claimed.Password)
		if decErr != nil {
			return nil, decErr
		}
		claimed.Password = dec
	}

	return activateClaimedStandbyProxyOnExec(ctx, exec, claimed, accountID)
}

func (r *proxyRepository) tryClaimSpecificStandbyProxyOnExec(
	ctx context.Context,
	exec sqlExecutor,
	now time.Time,
	proxyID int64,
	accountID int64,
) (*service.Proxy, error) {
	rows, err := exec.QueryContext(ctx, `
		SELECT id, created_at, updated_at, name, protocol, host, port,
		       COALESCE(username, ''), COALESCE(password, ''), status,
		       expires_at, fallback_mode, backup_proxy_id, expiry_warn_days,
		       COALESCE(asn, ''), COALESCE(subnet_cidr, ''), pool_role,
		       max_accounts, quarantined_until, COALESCE(quarantine_reason, '')
		FROM proxies
		WHERE id = $1
		  AND pool_role = $2
		  AND status = $3
		  AND deleted_at IS NULL
		  AND (expires_at IS NULL OR expires_at > $4)
		  AND (quarantined_until IS NULL OR quarantined_until <= $4)
		  AND id NOT IN (SELECT DISTINCT proxy_id FROM accounts WHERE proxy_id IS NOT NULL)
		LIMIT 1
		FOR UPDATE SKIP LOCKED
	`, proxyID, service.ProxyPoolRoleStandbyClean, service.StatusActive, now)
	if err != nil {
		return nil, err
	}
	claimed, found, scanErr := scanSingleProxyRow(rows)
	if scanErr != nil {
		return nil, scanErr
	}
	if !found {
		return nil, service.ErrProxyRequiredOrUnavailable
	}
	if claimed.Password != "" {
		dec, decErr := r.decryptProxyPassword(ctx, claimed.ID, claimed.Password)
		if decErr != nil {
			return nil, decErr
		}
		claimed.Password = dec
	}

	return activateClaimedStandbyProxyOnExec(ctx, exec, claimed, accountID)
}

func activateClaimedStandbyProxyOnExec(
	ctx context.Context,
	exec sqlExecutor,
	claimed *service.Proxy,
	accountID int64,
) (*service.Proxy, error) {
	res, err := exec.ExecContext(ctx, `
		UPDATE proxies
		SET pool_role = $1, updated_at = NOW()
		WHERE id = $2 AND pool_role = $3 AND deleted_at IS NULL
	`, service.ProxyPoolRoleActive, claimed.ID, service.ProxyPoolRoleStandbyClean)
	if err != nil {
		return nil, err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if affected == 0 {
		return nil, service.ErrProxyRequiredOrUnavailable
	}

	claimed.PoolRole = service.ProxyPoolRoleActive
	if accountID > 0 {
		logger.LegacyPrintf("repository.proxy", "[ProxyPool] claimed standby_clean proxy %d for account %d", claimed.ID, accountID)
	}
	return claimed, nil
}

func scanSingleProxyRow(rows *sql.Rows) (*service.Proxy, bool, error) {
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, false, err
		}
		return nil, false, nil
	}

	var (
		p                service.Proxy
		expiresAt        sql.NullTime
		backupProxyID    sql.NullInt64
		quarantinedUntil sql.NullTime
	)
	if err := rows.Scan(
		&p.ID, &p.CreatedAt, &p.UpdatedAt, &p.Name, &p.Protocol, &p.Host, &p.Port,
		&p.Username, &p.Password, &p.Status,
		&expiresAt, &p.FallbackMode, &backupProxyID, &p.ExpiryWarnDays,
		&p.ASN, &p.SubnetCIDR, &p.PoolRole,
		&p.MaxAccounts, &quarantinedUntil, &p.QuarantineReason,
	); err != nil {
		return nil, false, err
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	if expiresAt.Valid {
		t := expiresAt.Time
		p.ExpiresAt = &t
	}
	if backupProxyID.Valid {
		id := backupProxyID.Int64
		p.BackupProxyID = &id
	}
	if quarantinedUntil.Valid {
		t := quarantinedUntil.Time
		p.QuarantinedUntil = &t
	}
	p.PoolRole = normalizeProxyPoolRole(p.PoolRole)
	p.MaxAccounts = normalizeProxyMaxAccounts(p.MaxAccounts)
	return &p, true, nil
}

func proxyEntityToService(m *dbent.Proxy) *service.Proxy {
	if m == nil {
		return nil
	}
	out := &service.Proxy{
		ID:               m.ID,
		Name:             m.Name,
		Protocol:         m.Protocol,
		Host:             m.Host,
		Port:             m.Port,
		Status:           m.Status,
		CreatedAt:        m.CreatedAt,
		UpdatedAt:        m.UpdatedAt,
		ExpiresAt:        m.ExpiresAt,
		FallbackMode:     m.FallbackMode,
		BackupProxyID:    m.BackupProxyID,
		ExpiryWarnDays:   m.ExpiryWarnDays,
		PoolRole:         normalizeProxyPoolRole(m.PoolRole),
		MaxAccounts:      normalizeProxyMaxAccounts(m.MaxAccounts),
		QuarantinedUntil: m.QuarantinedUntil,
	}
	if m.Username != nil {
		out.Username = *m.Username
	}
	if m.Password != nil {
		out.Password = *m.Password
	}
	if m.Asn != nil {
		out.ASN = *m.Asn
	}
	if m.SubnetCidr != nil {
		out.SubnetCIDR = *m.SubnetCidr
	}
	if m.QuarantineReason != nil {
		out.QuarantineReason = *m.QuarantineReason
	}
	return out
}

func applyProxyEntityToService(dst *service.Proxy, src *dbent.Proxy) {
	if dst == nil || src == nil {
		return
	}
	dst.ID = src.ID
	dst.CreatedAt = src.CreatedAt
	dst.UpdatedAt = src.UpdatedAt
	dst.PoolRole = normalizeProxyPoolRole(src.PoolRole)
	dst.MaxAccounts = normalizeProxyMaxAccounts(src.MaxAccounts)
}

// ListAllForFallback 返回所有代理（含过期/非活跃），供改投逻辑使用。
func (r *proxyRepository) ListAllForFallback(ctx context.Context) ([]service.Proxy, error) {
	proxies, err := r.client.Proxy.Query().All(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]service.Proxy, 0, len(proxies))
	for i := range proxies {
		p, err := r.proxyEntityToServiceWithCrypto(ctx, proxies[i])
		if err != nil {
			return nil, err
		}
		if p != nil {
			out = append(out, *p)
		}
	}
	return out, nil
}

// SweepExpiredProxies 扫描到期 active 代理，标记 expired 并按 fallback 策略改写绑定账号的 proxy_id，
// 最终触发 scheduler outbox 使 Redis 快照缓存失效。返回受影响的账号行数。
// 原子性边界：每个过期代理的「标记 expired + 改投账号」在各自子事务内原子执行（见 sweepOneExpiredProxy）；
// 全部代理处理完后若有账号被改投，再统一 enqueue 一次 account_bulk_changed 事件——该 enqueue 在子事务之外
// （走 r.sql、失败仅记日志、由调度器周期性 full rebuild 兜底），故「改投 → 失效」整体并非原子。
func (r *proxyRepository) SweepExpiredProxies(ctx context.Context, now time.Time) (int64, error) {
	// 快照用于选择候选；事务内条件更新再次校验有效期、状态及回退配置。
	all, err := r.ListAllForFallback(ctx)
	if err != nil {
		return 0, err
	}
	byID := make(map[int64]service.Proxy, len(all))
	for _, p := range all {
		byID[p.ID] = p
	}

	var totalChanged int64
	allChangedAccountIDs := make([]int64, 0)

	for _, p := range all {
		if p.Status != service.StatusActive || !p.IsExpired(now) {
			continue
		}

		target, change := service.ResolveProxyFallbackTarget(p, byID, now)
		if !change && p.FallbackMode == service.FallbackModeProxy {
			// 配置了 proxy 回退但链路无解（成环或全部已过期），记录告警日志
			logger.LegacyPrintf("repository.proxy", "[ProxyExpiry] proxy %d expired but fallback chain unresolved (cycle/all-expired); accounts kept", p.ID)
		}

		changedAccountIDs, sweepErr := r.sweepOneExpiredProxy(ctx, p, now, target, change)
		if sweepErr != nil {
			return totalChanged, sweepErr
		}
		totalChanged += int64(len(changedAccountIDs))
		allChangedAccountIDs = append(allChangedAccountIDs, changedAccountIDs...)
	}

	changedAccountIDs := sortedUniqueAccountIDs(allChangedAccountIDs)
	if len(changedAccountIDs) > 0 {
		// 各代理的改投事务已经提交；这里仅汇总真实被 UPDATE 命中的账号，
		// 避免代理到期时用全量重建刷新所有调度分桶。
		payload := map[string]any{"account_ids": changedAccountIDs}
		if err := enqueueSchedulerOutbox(ctx, r.sql, service.SchedulerOutboxEventAccountBulkChanged, nil, nil, payload); err != nil {
			logger.LegacyPrintf("repository.proxy", "[SchedulerOutbox] enqueue proxy expiry account changes failed: err=%v", err)
		}
	}
	return totalChanged, nil
}

func sortedUniqueAccountIDs(accountIDs []int64) []int64 {
	if len(accountIDs) < 2 {
		return accountIDs
	}
	sort.Slice(accountIDs, func(i, j int) bool { return accountIDs[i] < accountIDs[j] })
	write := 1
	for _, accountID := range accountIDs[1:] {
		if accountID == accountIDs[write-1] {
			continue
		}
		accountIDs[write] = accountID
		write++
	}
	return accountIDs[:write]
}

// sweepOneExpiredProxy 在单事务内原子执行：标记代理 expired + 改投绑定账号。
// 若 r.client 已绑定事务（测试注入场景），直接在 r.sql 上执行，由外层事务保证原子性。
func (r *proxyRepository) sweepOneExpiredProxy(ctx context.Context, snapshot service.Proxy, now time.Time, target *int64, change bool) ([]int64, error) {
	// 尝试开启子事务；若 r.client 已是事务 client，则返回 ErrTxStarted，退回使用 r.sql。
	tx, txErr := r.client.Tx(ctx)
	if txErr != nil {
		if txErr != dbent.ErrTxStarted {
			return nil, txErr
		}
		// 已在外层事务中（集成测试场景），直接用 r.sql 执行
		return r.sweepOneExpiredProxyOnExec(ctx, r.sql, snapshot, now, target, change)
	}

	// 使用新事务执行
	var accountIDs []int64
	var err error
	accountIDs, err = r.sweepOneExpiredProxyOnExec(ctx, tx, snapshot, now, target, change)
	if err != nil {
		_ = tx.Rollback()
		return nil, err
	}
	if commitErr := tx.Commit(); commitErr != nil {
		return nil, commitErr
	}
	return accountIDs, nil
}

type expiredProxyBoundAccount struct {
	id       int64
	platform string
	accType  string
}

// sweepOneExpiredProxyOnExec 在给定的 sqlExecutor 上执行：标记 expired + 改投账号。
// 对严格隔离平台（Antigravity / Gemini OAuth），严禁直连兜底或借用共享备用代理：
// 仅允许原子认领从未绑定过账号的 standby_clean 代理，否则将账号标记为不可调度（proxy_down）。
func (r *proxyRepository) sweepOneExpiredProxyOnExec(ctx context.Context, exec sqlExecutor, snapshot service.Proxy, now time.Time, target *int64, change bool) ([]int64, error) {
	proxyID := snapshot.ID
	// The UPDATE locks the row and rechecks its predicates after concurrent writes.
	// If an administrator renewed, disabled or reconfigured the proxy after the
	// snapshot, leave its accounts untouched and reconsider it on the next sweep.
	result, err := exec.ExecContext(ctx, `
		UPDATE proxies SET status=$1, updated_at=NOW()
		WHERE id=$2 AND deleted_at IS NULL AND status=$3
		  AND expires_at <= $4 AND expires_at = $5
		  AND fallback_mode=$6 AND backup_proxy_id IS NOT DISTINCT FROM $7`,
		service.StatusExpired, proxyID, service.StatusActive, now, snapshot.ExpiresAt,
		snapshot.FallbackMode, snapshot.BackupProxyID)
	if err != nil {
		return nil, err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return nil, err
	}
	if changed == 0 {
		return nil, nil
	}

	boundAccounts, err := listBoundAccountsForExpiredProxyOnExec(ctx, exec, proxyID)
	if err != nil {
		return nil, err
	}
	if len(boundAccounts) == 0 {
		return nil, nil
	}

	standardAccountIDs := make([]int64, 0, len(boundAccounts))
	strictAccounts := make([]expiredProxyBoundAccount, 0)
	for _, acc := range boundAccounts {
		if service.IsStrictProxyAccount(acc.platform, acc.accType) {
			strictAccounts = append(strictAccounts, acc)
		} else {
			standardAccountIDs = append(standardAccountIDs, acc.id)
		}
	}

	changedAccountIDs := make([]int64, 0, len(boundAccounts))

	if len(standardAccountIDs) > 0 {
		if !change {
			probeAccountIDs, err := invalidateProxyProbeSnapshots(ctx, exec, proxyID)
			if err != nil {
				return nil, err
			}
			if err := enqueueProxyProbeAccountChanges(ctx, exec, probeAccountIDs); err != nil {
				return nil, err
			}
		} else {
			updatedStandardIDs, err := updateStandardAccountsOnExpiredProxy(ctx, exec, proxyID, standardAccountIDs, target)
			if err != nil {
				return nil, err
			}
			changedAccountIDs = append(changedAccountIDs, updatedStandardIDs...)
		}
	}

	for _, acc := range strictAccounts {
		if snapshot.FallbackMode == service.FallbackModeDirect {
			logger.LegacyPrintf("repository.proxy", "[ProxyExpiry] direct fallback forbidden for strict platform %s account %d (expired proxy %d); attempting standby_clean claim", acc.platform, acc.id, proxyID)
		}

		var (
			claimed  *service.Proxy
			claimErr error
		)
		if snapshot.FallbackMode == service.FallbackModeProxy && target != nil {
			claimed, claimErr = r.tryClaimSpecificStandbyProxyOnExec(ctx, exec, now, *target, acc.id)
			if claimErr != nil && !errors.Is(claimErr, service.ErrProxyRequiredOrUnavailable) {
				return nil, claimErr
			}
			if claimErr != nil {
				logger.LegacyPrintf("repository.proxy", "[ProxyExpiry] backup proxy %d ineligible for strict platform %s account %d (not unused standby_clean); claiming pool standby", *target, acc.platform, acc.id)
			}
		}
		if claimed == nil {
			claimed, claimErr = r.claimStandbyCleanProxyOnExec(ctx, exec, now, "", acc.id)
			if claimErr != nil && !errors.Is(claimErr, service.ErrProxyRequiredOrUnavailable) {
				return nil, claimErr
			}
		}

		if claimed != nil {
			reboundIDs, err := rebindStrictAccountToStandbyProxy(ctx, exec, acc.id, proxyID, claimed.ID)
			if err != nil {
				return nil, err
			}
			changedAccountIDs = append(changedAccountIDs, reboundIDs...)
			continue
		}

		quarantinedIDs, err := markStrictAccountProxyDown(ctx, exec, acc.id, proxyID)
		if err != nil {
			return nil, err
		}
		logger.LegacyPrintf("repository.proxy", "[ProxyExpiry] no standby_clean proxy available for strict platform %s account %d (expired proxy %d); marked unschedulable (proxy_down)", acc.platform, acc.id, proxyID)
		changedAccountIDs = append(changedAccountIDs, quarantinedIDs...)
	}

	return changedAccountIDs, nil
}

func listBoundAccountsForExpiredProxyOnExec(ctx context.Context, exec sqlExecutor, proxyID int64) ([]expiredProxyBoundAccount, error) {
	rows, err := exec.QueryContext(ctx, `
		SELECT id, platform, type
		FROM accounts
		WHERE proxy_id = $1 AND deleted_at IS NULL
		ORDER BY id ASC
		FOR UPDATE`, proxyID)
	if err != nil {
		return nil, err
	}
	out := make([]expiredProxyBoundAccount, 0)
	for rows.Next() {
		var acc expiredProxyBoundAccount
		if err := rows.Scan(&acc.id, &acc.platform, &acc.accType); err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, acc)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return out, nil
}

func updateStandardAccountsOnExpiredProxy(ctx context.Context, exec sqlExecutor, proxyID int64, accountIDs []int64, target *int64) ([]int64, error) {
	var (
		rows *sql.Rows
		err  error
	)
	// Match the current proxy even after an earlier fallback. Keep the first
	// origin so manual revert still restores the originally assigned proxy.
	if target == nil {
		rows, err = exec.QueryContext(ctx, `
			UPDATE accounts SET proxy_id=NULL, proxy_fallback_origin_id=COALESCE(proxy_fallback_origin_id,$1),
				extra=CASE
					WHEN type='apikey' AND extra ? 'upstream_billing_probe'
					THEN extra - 'upstream_billing_probe'
					ELSE extra
				END,
				updated_at=NOW()
			WHERE proxy_id=$1 AND id = ANY($2) AND deleted_at IS NULL
			RETURNING id`, proxyID, pq.Array(accountIDs))
	} else {
		rows, err = exec.QueryContext(ctx, `
			UPDATE accounts SET proxy_id=$2, proxy_fallback_origin_id=COALESCE(proxy_fallback_origin_id,$1),
				extra=CASE
					WHEN type='apikey' AND extra ? 'upstream_billing_probe'
					THEN extra - 'upstream_billing_probe'
					ELSE extra
				END,
				updated_at=NOW()
			WHERE proxy_id=$1 AND id = ANY($3) AND deleted_at IS NULL
			RETURNING id`, proxyID, *target, pq.Array(accountIDs))
	}
	if err != nil {
		return nil, err
	}
	return scanReturnedAccountIDs(rows)
}

func rebindStrictAccountToStandbyProxy(ctx context.Context, exec sqlExecutor, accountID, expiredProxyID, standbyProxyID int64) ([]int64, error) {
	rows, err := exec.QueryContext(ctx, `
		UPDATE accounts
		SET proxy_id = $1,
		    proxy_fallback_origin_id = COALESCE(proxy_fallback_origin_id, $2),
		    updated_at = NOW()
		WHERE id = $3 AND proxy_id = $2 AND deleted_at IS NULL
		RETURNING id`, standbyProxyID, expiredProxyID, accountID)
	if err != nil {
		return nil, err
	}
	return scanReturnedAccountIDs(rows)
}

func markStrictAccountProxyDown(ctx context.Context, exec sqlExecutor, accountID, expiredProxyID int64) ([]int64, error) {
	const proxyDownMessage = "proxy_down: assigned proxy expired and no standby_clean proxy available"
	rows, err := exec.QueryContext(ctx, `
		UPDATE accounts
		SET schedulable = FALSE,
		    temp_unschedulable_reason = $1,
		    error_message = $2,
		    updated_at = NOW()
		WHERE id = $3 AND proxy_id = $4 AND deleted_at IS NULL
		RETURNING id`, service.ProxyDownUnschedulableReason, proxyDownMessage, accountID, expiredProxyID)
	if err != nil {
		return nil, err
	}
	return scanReturnedAccountIDs(rows)
}

func scanReturnedAccountIDs(rows *sql.Rows) ([]int64, error) {
	// 必须在提交子事务前读完并关闭 RETURNING 结果集，否则连接仍可能处于 busy 状态。
	accountIDs := make([]int64, 0)
	for rows.Next() {
		var accountID int64
		if err := rows.Scan(&accountID); err != nil {
			_ = rows.Close()
			return nil, err
		}
		accountIDs = append(accountIDs, accountID)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	return accountIDs, nil
}

// CountExpired 返回已过期（status=expired）的代理数量。
func (r *proxyRepository) CountExpired(ctx context.Context) (int64, error) {
	var c int64
	err := scanSingleRow(ctx, r.sql, `SELECT COUNT(*) FROM proxies WHERE status=$1 AND deleted_at IS NULL`, []any{service.StatusExpired}, &c)
	return c, err
}

// CountExpiringSoon 返回即将到期（在 expiry_warn_days 天内）的活跃代理数量。
func (r *proxyRepository) CountExpiringSoon(ctx context.Context, now time.Time) (int64, error) {
	var c int64
	err := scanSingleRow(ctx, r.sql, `
		SELECT COUNT(*) FROM proxies
		WHERE deleted_at IS NULL AND status=$1 AND expires_at IS NOT NULL
		  AND expires_at > $2 AND expires_at <= $2 + (expiry_warn_days || ' days')::interval`,
		[]any{service.StatusActive, now}, &c)
	return c, err
}

// QuarantineProxiesByASNOrSubnet quarantines all non-deleted proxies matching
// the normalized ASN and/or subnet CIDR (also matching IPv4 host prefixes when
// subnetCIDR is a /24) and returns the affected proxy IDs.
func (r *proxyRepository) QuarantineProxiesByASNOrSubnet(
	ctx context.Context,
	asn, subnetCIDR, reason string,
	until *time.Time,
) ([]int64, error) {
	normASN := service.NormalizeASN(asn)
	normSubnet := service.NormalizeSubnetCIDR(subnetCIDR, "")
	if normASN == "" && normSubnet == "" {
		return []int64{}, nil
	}

	exec := r.executorFromContext(ctx)
	if exec == nil {
		return nil, errors.New("proxy repository SQL executor not configured")
	}

	var untilArg any
	if until != nil {
		untilArg = *until
	}

	args := []any{
		service.ProxyPoolRoleQuarantined,
		strings.TrimSpace(reason),
		untilArg,
	}
	matchClauses := make([]string, 0, 2)

	if normASN != "" {
		args = append(args, normASN)
		matchClauses = append(matchClauses, fmt.Sprintf("UPPER(TRIM(COALESCE(asn, ''))) = $%d", len(args)))
	}

	if normSubnet != "" {
		args = append(args, normSubnet)
		subnetPlaceholder := len(args)
		if hostPattern := ipv4Slash24HostPrefixPattern(normSubnet); hostPattern != "" {
			args = append(args, hostPattern)
			hostPlaceholder := len(args)
			matchClauses = append(matchClauses, fmt.Sprintf(
				"(TRIM(COALESCE(subnet_cidr, '')) = $%d OR host LIKE $%d)",
				subnetPlaceholder, hostPlaceholder,
			))
		} else {
			matchClauses = append(matchClauses, fmt.Sprintf("TRIM(COALESCE(subnet_cidr, '')) = $%d", subnetPlaceholder))
		}
	}

	query := fmt.Sprintf(`
		UPDATE proxies
		SET pool_role = $1,
		    quarantine_reason = $2,
		    quarantined_until = $3,
		    updated_at = NOW()
		WHERE deleted_at IS NULL
		  AND (%s)
		RETURNING id
	`, strings.Join(matchClauses, " OR "))

	rows, err := exec.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return scanReturnedAccountIDs(rows)
}

func ipv4Slash24HostPrefixPattern(subnetCIDR string) string {
	prefix, err := netip.ParsePrefix(strings.TrimSpace(subnetCIDR))
	if err != nil || !prefix.IsValid() {
		return ""
	}
	addr := prefix.Masked().Addr().Unmap()
	if !addr.Is4() || prefix.Bits() != 24 {
		return ""
	}
	octets := addr.As4()
	return fmt.Sprintf("%d.%d.%d.%%", octets[0], octets[1], octets[2])
}

// BackfillEncryptedPasswords cursor-paginates over all non-deleted proxies and
// encrypts any plaintext passwords in-place using ProxyPasswordAAD(id). Rows
// with empty or already-encrypted (enc:v1:) passwords are skipped, making this
// operation safely idempotent.
func (r *proxyRepository) BackfillEncryptedPasswords(ctx context.Context, batchSize int) (processed int, updated int, err error) {
	if r == nil || r.credentialEncryptor == nil {
		return 0, 0, errors.New("proxy repository credential encryptor is not configured")
	}
	if r.sql == nil {
		return 0, 0, errors.New("proxy repository SQL executor not configured")
	}
	if batchSize <= 0 {
		batchSize = defaultCredentialBackfillBatchSize
	}

	type rowItem struct {
		id       int64
		password string
	}

	var afterID int64
	for {
		rows, queryErr := r.sql.QueryContext(ctx, `
			SELECT id, COALESCE(password, '')
			FROM proxies
			WHERE id > $1 AND deleted_at IS NULL
			ORDER BY id ASC
			LIMIT $2
		`, afterID, batchSize)
		if queryErr != nil {
			return processed, updated, queryErr
		}

		batch := make([]rowItem, 0, batchSize)
		for rows.Next() {
			var item rowItem
			if scanErr := rows.Scan(&item.id, &item.password); scanErr != nil {
				_ = rows.Close()
				return processed, updated, scanErr
			}
			batch = append(batch, item)
		}
		if rowsErr := rows.Err(); rowsErr != nil {
			_ = rows.Close()
			return processed, updated, rowsErr
		}
		if closeErr := rows.Close(); closeErr != nil {
			return processed, updated, closeErr
		}
		if len(batch) == 0 {
			break
		}

		for _, item := range batch {
			afterID = item.id
			processed++
			if item.password == "" || crypto.IsEnvelopeCiphertext(item.password) {
				continue
			}
			enc, encErr := r.credentialEncryptor.Encrypt(ctx, item.password, crypto.ProxyPasswordAAD(item.id))
			if encErr != nil {
				return processed, updated, fmt.Errorf("encrypt proxy %d password: %w", item.id, encErr)
			}
			res, execErr := r.sql.ExecContext(ctx, `
				UPDATE proxies
				SET password = $1, updated_at = NOW()
				WHERE id = $2 AND deleted_at IS NULL AND password = $3
			`, enc, item.id, item.password)
			if execErr != nil {
				return processed, updated, fmt.Errorf("update proxy %d password: %w", item.id, execErr)
			}
			if n, raErr := res.RowsAffected(); raErr == nil && n > 0 {
				updated++
			}
		}
		if len(batch) < batchSize {
			break
		}
	}
	return processed, updated, nil
}
