//go:build unit

package admin

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type stubGPTDegradationAdminService struct {
	sweepSummary        *service.GPTDegradationSweepSummary
	sweepErr            error
	sweepCalls          int
	checkResult         *service.GPTDegradationCheckResult
	checkErr            error
	lastCheckAccountID  int64
	lastCheckTrigger    string
	degradeResult       *service.GPTDegradationCheckResult
	degradeErr          error
	lastDegradeAccount  int64
	lastDegradeTarget   int64
	lastDegradeOperator string
	lastDegradeReason   string
	restoreResult       *service.GPTDegradationCheckResult
	restoreErr          error
	lastRestoreAccount  int64
	lastRestoreGroups   []int64
	lastRestoreOperator string
	degradedAccounts    []*service.Account
	listErr             error
	refreshMetricCalls  int
}

func (s *stubGPTDegradationAdminService) RunSweepOnce(_ context.Context) (*service.GPTDegradationSweepSummary, error) {
	s.sweepCalls++
	return s.sweepSummary, s.sweepErr
}

func (s *stubGPTDegradationAdminService) CheckAccount(_ context.Context, accountID int64, trigger string) (*service.GPTDegradationCheckResult, error) {
	s.lastCheckAccountID = accountID
	s.lastCheckTrigger = trigger
	return s.checkResult, s.checkErr
}

func (s *stubGPTDegradationAdminService) ManualDegradeAccount(_ context.Context, accountID int64, targetGroupID int64, operator string, reason string) (*service.GPTDegradationCheckResult, error) {
	s.lastDegradeAccount = accountID
	s.lastDegradeTarget = targetGroupID
	s.lastDegradeOperator = operator
	s.lastDegradeReason = reason
	return s.degradeResult, s.degradeErr
}

func (s *stubGPTDegradationAdminService) ManualRestoreAccount(_ context.Context, accountID int64, restoreGroupIDs []int64, operator string) (*service.GPTDegradationCheckResult, error) {
	s.lastRestoreAccount = accountID
	s.lastRestoreGroups = append([]int64(nil), restoreGroupIDs...)
	s.lastRestoreOperator = operator
	return s.restoreResult, s.restoreErr
}

func (s *stubGPTDegradationAdminService) ListDegradedAccounts(_ context.Context) ([]*service.Account, error) {
	return s.degradedAccounts, s.listErr
}

func (s *stubGPTDegradationAdminService) RefreshDegradedAccountsMetric(_ context.Context) (map[string]int, error) {
	s.refreshMetricCalls++
	return map[string]int{"plus": len(s.degradedAccounts)}, nil
}

type stubGPTDegradationSettingService struct {
	cfg     *service.GPTDegradationConfig
	saveErr error
	saved   *service.GPTDegradationConfig
}

func (s *stubGPTDegradationSettingService) GetGPTDegradationConfig(_ context.Context) *service.GPTDegradationConfig {
	if s.cfg == nil {
		return service.DefaultGPTDegradationConfig()
	}
	return s.cfg.Clone()
}

func (s *stubGPTDegradationSettingService) SaveGPTDegradationConfig(_ context.Context, cfg *service.GPTDegradationConfig) (*service.GPTDegradationConfig, error) {
	if s.saveErr != nil {
		return nil, s.saveErr
	}
	s.saved = cfg.Clone().Normalize()
	s.cfg = s.saved.Clone()
	return s.saved.Clone(), nil
}

type stubGPTDegradationGroupReader struct {
	groups map[int64]*service.Group
}

func (r *stubGPTDegradationGroupReader) GetByIDLite(_ context.Context, id int64) (*service.Group, error) {
	g, ok := r.groups[id]
	if !ok {
		return nil, service.ErrGroupNotFound
	}
	cp := *g
	return &cp, nil
}

func setupGPTDegradationTestRouter(
	h *GPTDegradationHandler,
	authInjector gin.HandlerFunc,
) *gin.Engine {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	if authInjector != nil {
		r.Use(authInjector)
	}
	g := r.Group("/api/v1/admin/openai/degradation")
	g.GET("/config", h.GetConfig)
	g.PUT("/config", h.UpdateConfig)
	g.GET("/accounts", h.ListDegradedAccounts)
	g.POST("/check", h.TriggerCheck)
	g.POST("/accounts/:id/degrade", h.ManualDegrade)
	g.POST("/accounts/:id/restore", h.ManualRestore)
	return r
}

func TestGPTDegradationHandler_All6Endpoints(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	proxyID := int64(55)
	degradedRec := &service.GPTDegradationRecord{
		State:                 service.GPTDegradationStateDegraded,
		OriginGroupIDs:        []int64{10},
		TargetDegradedGroupID: 20,
		DegradedAt:            &now,
		Reason:                "reasoning tokens truncated",
		Evidence:              "family=stateful_ledger reasoning_tokens=120",
		ConsecutiveFailures:   2,
		LastReasoningTokens:   120,
	}

	svcStub := &stubGPTDegradationAdminService{
		sweepSummary: &service.GPTDegradationSweepSummary{
			StartedAt:  now,
			FinishedAt: now.Add(2 * time.Second),
			Candidates: 5,
			Probed:     4,
			Passed:     3,
			Migrated:   1,
		},
		checkResult: &service.GPTDegradationCheckResult{
			AccountID:       123,
			Trigger:         service.GPTDegradationTriggerManual,
			Outcome:         service.GPTDegradationProbeOutcomePass,
			AnswerMatched:   true,
			ReasoningTokens: 920,
			State:           service.GPTDegradationStateNormal,
		},
		degradeResult: &service.GPTDegradationCheckResult{
			AccountID:      123,
			Trigger:        service.GPTDegradationTriggerManual,
			State:          service.GPTDegradationStateDegraded,
			Migrated:       true,
			OriginGroupIDs: []int64{10},
			TargetGroupID:  20,
			Reason:         "operator confirmed",
		},
		restoreResult: &service.GPTDegradationCheckResult{
			AccountID:      123,
			Trigger:        service.GPTDegradationTriggerManual,
			State:          service.GPTDegradationStateNormal,
			Migrated:       true,
			OriginGroupIDs: []int64{10},
		},
		degradedAccounts: []*service.Account{
			{
				ID:       123,
				Name:     "plus-account-1",
				Platform: service.PlatformOpenAI,
				Type:     service.AccountTypeOAuth,
				Status:   service.StatusActive,
				GroupIDs: []int64{20},
				ProxyID:  &proxyID,
				Credentials: map[string]any{
					"plan_type": "plus",
				},
				Extra: degradedRec.ToExtraPatch(),
			},
		},
	}
	settingStub := &stubGPTDegradationSettingService{
		cfg: service.DefaultGPTDegradationConfig(),
	}
	groupStub := &stubGPTDegradationGroupReader{
		groups: map[int64]*service.Group{
			10: {ID: 10, Name: "normal", Platform: service.PlatformOpenAI},
			20: {ID: 20, Name: "degraded-ultrafast", Platform: service.PlatformOpenAI, ForceOpenAIUltrafast: true, ForceOpenAIFast: true},
			21: {ID: 21, Name: "plain-openai", Platform: service.PlatformOpenAI, ForceOpenAIUltrafast: false, ForceOpenAIFast: false},
		},
	}

	h := &GPTDegradationHandler{
		degradationSvc: svcStub,
		settingSvc:     settingStub,
		groupRepo:      groupStub,
	}

	r := setupGPTDegradationTestRouter(h, func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 7})
		c.Next()
	})

	t.Run("GET /config returns normalized config", func(t *testing.T) {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/admin/openai/degradation/config", nil))
		require.Equal(t, http.StatusOK, rec.Code)

		var env struct {
			Code int                          `json:"code"`
			Data service.GPTDegradationConfig `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
		require.Equal(t, 0, env.Code)
		require.False(t, env.Data.Enabled)
		require.Equal(t, "gpt-6.3-astra", env.Data.ProbeModel)
		require.Equal(t, "medium", env.Data.ProbeReasoningEffort)
		require.Equal(t, service.GPTDegradationChallengeModeBank, env.Data.ChallengeMode)
		require.Len(t, env.Data.Challenges, 1)
		require.Equal(t, "21", env.Data.Challenges[0].ExpectedAnswer)
		require.True(t, env.Data.RequireTargetUltrafast)
	})

	t.Run("PUT /config rejects non-ultrafast target group when require_target_ultrafast=true", func(t *testing.T) {
		body := `{"enabled":true,"group_mappings":{"10":21},"require_target_ultrafast":true}`
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/openai/degradation/config", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "force_openai_ultrafast")
	})

	t.Run("PUT /config rejects missing target group", func(t *testing.T) {
		body := `{"enabled":true,"group_mappings":{"10":999},"require_target_ultrafast":true}`
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/openai/degradation/config", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusBadRequest, rec.Code)
		require.Contains(t, rec.Body.String(), "not found")
	})

	t.Run("PUT /config saves valid config with ultrafast target group", func(t *testing.T) {
		body := `{"enabled":true,"group_mappings":{"10":20},"probe_model":"gpt-5.4","probe_reasoning_effort":"high","min_reasoning_tokens":650,"require_target_ultrafast":true,"dubias_enabled":true,"dubias_mode":"cascade","dubias_sample_count":3}`
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/api/v1/admin/openai/degradation/config", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, settingStub.saved)
		require.True(t, settingStub.saved.Enabled)
		require.Equal(t, map[int64]int64{10: 20}, settingStub.saved.GroupMappings)
		require.Equal(t, 650, settingStub.saved.MinReasoningTokens)
		require.True(t, settingStub.saved.DubiasEnabled)
		require.Equal(t, service.GPTDegradationDubiasModeCascade, settingStub.saved.DubiasMode)
		require.Equal(t, 3, settingStub.saved.DubiasSampleCount)
	})

	t.Run("GET /accounts lists degraded accounts with record metadata", func(t *testing.T) {
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/admin/openai/degradation/accounts", nil))
		require.Equal(t, http.StatusOK, rec.Code)

		var env struct {
			Code int `json:"code"`
			Data struct {
				Total int                      `json:"total"`
				Items []GPTDegradedAccountItem `json:"items"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &env))
		require.Equal(t, 1, env.Data.Total)
		require.Len(t, env.Data.Items, 1)
		item := env.Data.Items[0]
		require.Equal(t, int64(123), item.ID)
		require.Equal(t, "plus-account-1", item.Name)
		require.Equal(t, "plus", item.PlanType)
		require.Equal(t, []int64{20}, item.GroupIDs)
		require.NotNil(t, item.ProxyID)
		require.Equal(t, int64(55), *item.ProxyID)
		require.NotNil(t, item.Degradation)
		require.Equal(t, service.GPTDegradationStateDegraded, item.Degradation.State)
		require.Equal(t, []int64{10}, item.Degradation.OriginGroupIDs)
		require.Equal(t, int64(20), item.Degradation.TargetDegradedGroupID)
		require.Equal(t, 120, item.Degradation.LastReasoningTokens)
	})

	t.Run("POST /check with account_id checks single account manually", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/openai/degradation/check", bytes.NewBufferString(`{"account_id":123}`))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, int64(123), svcStub.lastCheckAccountID)
		require.Equal(t, service.GPTDegradationTriggerManual, svcStub.lastCheckTrigger)
	})

	t.Run("POST /check with empty body runs full sweep", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/openai/degradation/check", nil)
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, 1, svcStub.sweepCalls)
	})

	t.Run("POST /accounts/:id/degrade performs manual one-way migration with operator label", func(t *testing.T) {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/openai/degradation/accounts/123/degrade", bytes.NewBufferString(`{"target_group_id":20,"reason":"operator confirmed"}`))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, int64(123), svcStub.lastDegradeAccount)
		require.Equal(t, int64(20), svcStub.lastDegradeTarget)
		require.Equal(t, "admin:7", svcStub.lastDegradeOperator)
		require.Equal(t, "operator confirmed", svcStub.lastDegradeReason)
		require.GreaterOrEqual(t, svcStub.refreshMetricCalls, 1)
	})

	t.Run("POST /accounts/:id/restore restores with explicit group_ids and empty fallback", func(t *testing.T) {
		// Explicit group_ids
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/openai/degradation/accounts/123/restore", bytes.NewBufferString(`{"group_ids":[10,11]}`))
		req.Header.Set("Content-Type", "application/json")
		r.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, int64(123), svcStub.lastRestoreAccount)
		require.Equal(t, []int64{10, 11}, svcStub.lastRestoreGroups)
		require.Equal(t, "admin:7", svcStub.lastRestoreOperator)

		// Empty body -> fallback to origin_group_ids inside service, plus scoped_key principal label
		scopedRouter := setupGPTDegradationTestRouter(h, func(c *gin.Context) {
			c.Request = c.Request.WithContext(adminaccess.WithPrincipal(c.Request.Context(), &adminaccess.Principal{
				KeyID:   "k_1",
				KeyName: "ops-bot",
			}))
			c.Next()
		})
		rec2 := httptest.NewRecorder()
		scopedRouter.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/admin/openai/degradation/accounts/123/restore", nil))
		require.Equal(t, http.StatusOK, rec2.Code)
		require.Empty(t, svcStub.lastRestoreGroups)
		require.Equal(t, "scoped_key:ops-bot", svcStub.lastRestoreOperator)
	})

	t.Run("conflict and error mapping", func(t *testing.T) {
		svcStub.restoreErr = service.ErrGPTDegradationNotDegraded
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/admin/openai/degradation/accounts/123/restore", nil))
		require.Equal(t, http.StatusConflict, rec.Code)

		svcStub.restoreErr = errors.New("unexpected db error")
		rec2 := httptest.NewRecorder()
		r.ServeHTTP(rec2, httptest.NewRequest(http.MethodPost, "/api/v1/admin/openai/degradation/accounts/123/restore", nil))
		require.Equal(t, http.StatusInternalServerError, rec2.Code)
		svcStub.restoreErr = nil
	})
}
