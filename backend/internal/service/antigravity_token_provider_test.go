//go:build unit

package service

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAntigravityTokenProvider_GetAccessToken_Upstream(t *testing.T) {
	provider := &AntigravityTokenProvider{}

	t.Run("upstream account with valid api_key", func(t *testing.T) {
		account := &Account{
			Platform: PlatformAntigravity,
			Type:     AccountTypeUpstream,
			Credentials: map[string]any{
				"api_key": "sk-test-key-12345",
			},
		}
		token, err := provider.GetAccessToken(context.Background(), account)
		require.NoError(t, err)
		require.Equal(t, "sk-test-key-12345", token)
	})

	t.Run("upstream account missing api_key", func(t *testing.T) {
		account := &Account{
			Platform:    PlatformAntigravity,
			Type:        AccountTypeUpstream,
			Credentials: map[string]any{},
		}
		token, err := provider.GetAccessToken(context.Background(), account)
		require.Error(t, err)
		require.Contains(t, err.Error(), "upstream account missing api_key")
		require.Empty(t, token)
	})

	t.Run("upstream account with empty api_key", func(t *testing.T) {
		account := &Account{
			Platform: PlatformAntigravity,
			Type:     AccountTypeUpstream,
			Credentials: map[string]any{
				"api_key": "",
			},
		}
		token, err := provider.GetAccessToken(context.Background(), account)
		require.Error(t, err)
		require.Contains(t, err.Error(), "upstream account missing api_key")
		require.Empty(t, token)
	})

	t.Run("upstream account with nil credentials", func(t *testing.T) {
		account := &Account{
			Platform: PlatformAntigravity,
			Type:     AccountTypeUpstream,
		}
		token, err := provider.GetAccessToken(context.Background(), account)
		require.Error(t, err)
		require.Contains(t, err.Error(), "upstream account missing api_key")
		require.Empty(t, token)
	})
}

func TestAntigravityTokenProvider_GetAccessToken_Guards(t *testing.T) {
	provider := &AntigravityTokenProvider{}

	t.Run("nil account", func(t *testing.T) {
		token, err := provider.GetAccessToken(context.Background(), nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "account is nil")
		require.Empty(t, token)
	})

	t.Run("non-antigravity platform", func(t *testing.T) {
		account := &Account{
			Platform: PlatformAnthropic,
			Type:     AccountTypeOAuth,
		}
		token, err := provider.GetAccessToken(context.Background(), account)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not an antigravity account")
		require.Empty(t, token)
	})

	t.Run("unsupported account type", func(t *testing.T) {
		account := &Account{
			Platform: PlatformAntigravity,
			Type:     AccountTypeAPIKey,
		}
		token, err := provider.GetAccessToken(context.Background(), account)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not an antigravity oauth account")
		require.Empty(t, token)
	})
}

type forceRefresh401AccountRepo struct {
	AccountRepository
	mu              sync.Mutex
	account         *Account
	getByIDCalls    atomic.Int64
	updateCredCalls atomic.Int64
	lastCreds       map[string]any
}

func (r *forceRefresh401AccountRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.getByIDCalls.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.account == nil || r.account.ID != id {
		return nil, ErrAccountNotFound
	}
	return snapshotOAuthRefreshAccount(r.account), nil
}

func (r *forceRefresh401AccountRepo) UpdateCredentials(_ context.Context, id int64, credentials map[string]any) error {
	r.updateCredCalls.Add(1)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.account == nil || r.account.ID != id {
		return ErrAccountNotFound
	}
	r.lastCreds = shallowCopyMap(credentials)
	r.account.Credentials = shallowCopyMap(credentials)
	r.account.OAuthExpiresAt = ExtractOAuthExpiresAt(credentials)
	return nil
}

type forceRefresh401TokenCache struct {
	mu           sync.Mutex
	tokens       map[string]string
	lockHeld     bool
	setCalls     atomic.Int64
	acquireCalls atomic.Int64
	releaseCalls atomic.Int64
}

func (c *forceRefresh401TokenCache) GetAccessToken(_ context.Context, cacheKey string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tokens[cacheKey], nil
}

func (c *forceRefresh401TokenCache) SetAccessToken(_ context.Context, cacheKey string, token string, _ time.Duration) error {
	c.setCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.tokens == nil {
		c.tokens = make(map[string]string)
	}
	c.tokens[cacheKey] = token
	return nil
}

func (c *forceRefresh401TokenCache) DeleteAccessToken(_ context.Context, cacheKey string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.tokens, cacheKey)
	return nil
}

func (c *forceRefresh401TokenCache) AcquireRefreshLock(_ context.Context, _ string, _ time.Duration) (bool, error) {
	c.acquireCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lockHeld {
		return false, nil
	}
	c.lockHeld = true
	return true, nil
}

func (c *forceRefresh401TokenCache) ReleaseRefreshLock(_ context.Context, _ string) error {
	c.releaseCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lockHeld = false
	return nil
}

type forceRefresh401Executor struct {
	calls atomic.Int64
	fn    func(ctx context.Context, account *Account) (map[string]any, error)
}

func (e *forceRefresh401Executor) CanRefresh(account *Account) bool {
	return account != nil && account.Platform == PlatformAntigravity && account.Type == AccountTypeOAuth
}

func (e *forceRefresh401Executor) NeedsRefresh(_ *Account, _ time.Duration) bool {
	return true
}

func (e *forceRefresh401Executor) CacheKey(account *Account) string {
	return AntigravityTokenCacheKey(account)
}

func (e *forceRefresh401Executor) Refresh(ctx context.Context, account *Account) (map[string]any, error) {
	e.calls.Add(1)
	return e.fn(ctx, account)
}

func TestAntigravityTokenProvider_ForceRefreshOn401_SingleflightCoalescesConcurrentCallers(t *testing.T) {
	acc := &Account{
		ID:       901,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"access_token":  "tok-old",
			"refresh_token": "rt-901",
			"expires_at":    strconv.FormatInt(time.Now().Add(30*time.Minute).Unix(), 10),
		},
	}
	repo := &forceRefresh401AccountRepo{account: snapshotOAuthRefreshAccount(acc)}
	cache := &forceRefresh401TokenCache{}
	started := make(chan struct{})
	release := make(chan struct{})
	exec := &forceRefresh401Executor{
		fn: func(_ context.Context, _ *Account) (map[string]any, error) {
			close(started)
			<-release
			return map[string]any{
				"access_token":  "tok-new",
				"refresh_token": "rt-901",
				"expires_at":    strconv.FormatInt(time.Now().Add(55*time.Minute).Unix(), 10),
			}, nil
		},
	}

	provider := NewAntigravityTokenProvider(repo, cache, nil)
	provider.SetRefreshAPI(NewOAuthRefreshAPI(repo, cache), exec)

	const callers = 20
	results := make([]string, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = provider.ForceRefreshOn401(context.Background(), acc, "tok-old")
		}(i)
	}

	<-started
	time.Sleep(15 * time.Millisecond)
	close(release)
	wg.Wait()

	require.Equal(t, int64(1), exec.calls.Load(), "singleflight must coalesce 20 concurrent 401 callers into 1 upstream refresh")
	require.Equal(t, int64(1), repo.updateCredCalls.Load())
	require.NotNil(t, repo.account.OAuthExpiresAt)
	for i := 0; i < callers; i++ {
		require.NoError(t, errs[i])
		require.Equal(t, "tok-new", results[i])
	}
	cached, err := cache.GetAccessToken(context.Background(), AntigravityTokenCacheKey(acc))
	require.NoError(t, err)
	require.Equal(t, "tok-new", cached)
}

func TestAntigravityTokenProvider_ForceRefreshOn401_DBAlreadyRotatedSkipsGoogle(t *testing.T) {
	acc := &Account{
		ID:       902,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"access_token": "tok-old",
		},
	}
	dbAcc := &Account{
		ID:       902,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"access_token": "tok-already-rotated",
			"expires_at":   strconv.FormatInt(time.Now().Add(50*time.Minute).Unix(), 10),
		},
	}
	repo := &forceRefresh401AccountRepo{account: dbAcc}
	cache := &forceRefresh401TokenCache{}
	exec := &forceRefresh401Executor{
		fn: func(_ context.Context, _ *Account) (map[string]any, error) {
			return nil, errors.New("must not call Google when DB already has fresher token")
		},
	}

	provider := NewAntigravityTokenProvider(repo, cache, nil)
	provider.SetRefreshAPI(NewOAuthRefreshAPI(repo, cache), exec)

	token, err := provider.ForceRefreshOn401(context.Background(), acc, "tok-old")
	require.NoError(t, err)
	require.Equal(t, "tok-already-rotated", token)
	require.Zero(t, exec.calls.Load())
	cached, _ := cache.GetAccessToken(context.Background(), AntigravityTokenCacheKey(acc))
	require.Equal(t, "tok-already-rotated", cached)
}

func TestAntigravityTokenProvider_ForceRefreshOn401_CooldownBlocksLoopAndReturnsNewerToken(t *testing.T) {
	acc := &Account{
		ID:       903,
		Platform: PlatformAntigravity,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"access_token": "tok-1",
		},
	}
	repo := &forceRefresh401AccountRepo{account: snapshotOAuthRefreshAccount(acc)}
	cache := &forceRefresh401TokenCache{}
	exec := &forceRefresh401Executor{
		fn: func(_ context.Context, _ *Account) (map[string]any, error) {
			return map[string]any{
				"access_token": "tok-2",
				"expires_at":   strconv.FormatInt(time.Now().Add(55*time.Minute).Unix(), 10),
			}, nil
		},
	}

	provider := NewAntigravityTokenProvider(repo, cache, nil)
	provider.SetRefreshAPI(NewOAuthRefreshAPI(repo, cache), exec)
	provider.SetForceRefreshCooldownStore(NewInMemoryForceRefreshCooldownStore())

	// First 401 refresh succeeds and arms 30s cooldown.
	tok, err := provider.ForceRefreshOn401(context.Background(), acc, "tok-1")
	require.NoError(t, err)
	require.Equal(t, "tok-2", tok)
	require.Equal(t, int64(1), exec.calls.Load())

	// Second 401 with the SAME already-rotated token ("tok-2") within 30s cooldown
	// must NOT hammer Google and must return ErrAntigravity401RefreshCooldown.
	tok2, err := provider.ForceRefreshOn401(context.Background(), acc, "tok-2")
	require.ErrorIs(t, err, ErrAntigravity401RefreshCooldown)
	require.Empty(t, tok2)
	require.Equal(t, int64(1), exec.calls.Load())

	// A lagging caller still presenting "tok-1" during cooldown gets "tok-2" without calling Google.
	tok3, err := provider.ForceRefreshOn401(context.Background(), acc, "tok-1")
	require.NoError(t, err)
	require.Equal(t, "tok-2", tok3)
	require.Equal(t, int64(1), exec.calls.Load())
}

func TestAntigravityTokenProvider_ForceRefreshOn401_Guards(t *testing.T) {
	provider := &AntigravityTokenProvider{}

	_, err := provider.ForceRefreshOn401(context.Background(), nil, "tok")
	require.Error(t, err)

	_, err = provider.ForceRefreshOn401(context.Background(), &Account{Platform: PlatformOpenAI, Type: AccountTypeOAuth}, "tok")
	require.Error(t, err)

	_, err = provider.ForceRefreshOn401(context.Background(), &Account{Platform: PlatformAntigravity, Type: AccountTypeAPIKey}, "tok")
	require.Error(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = provider.ForceRefreshOn401(ctx, &Account{ID: 1, Platform: PlatformAntigravity, Type: AccountTypeOAuth}, "tok")
	require.ErrorIs(t, err, context.Canceled)
}
