package admin

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

type gptDegradationServiceAPI interface {
	RunSweepOnce(ctx context.Context) (*service.GPTDegradationSweepSummary, error)
	CheckAccount(ctx context.Context, accountID int64, trigger string) (*service.GPTDegradationCheckResult, error)
	ManualDegradeAccount(ctx context.Context, accountID int64, targetGroupID int64, operator string, reason string) (*service.GPTDegradationCheckResult, error)
	ManualRestoreAccount(ctx context.Context, accountID int64, restoreGroupIDs []int64, operator string) (*service.GPTDegradationCheckResult, error)
	ListDegradedAccounts(ctx context.Context) ([]*service.Account, error)
	RefreshDegradedAccountsMetric(ctx context.Context) (map[string]int, error)
}

type gptDegradationSettingAPI interface {
	GetGPTDegradationConfig(ctx context.Context) *service.GPTDegradationConfig
	SaveGPTDegradationConfig(ctx context.Context, cfg *service.GPTDegradationConfig) (*service.GPTDegradationConfig, error)
}

type gptDegradationGroupReader interface {
	GetByIDLite(ctx context.Context, id int64) (*service.Group, error)
}

// GPTDegradationHandler exposes admin HTTP endpoints for GPT OAuth reasoning
// degradation configuration, inspection, manual checks, manual one-way
// degradation, and manual restore (strictly NO auto-restore).
type GPTDegradationHandler struct {
	degradationSvc gptDegradationServiceAPI
	settingSvc     gptDegradationSettingAPI
	groupRepo      gptDegradationGroupReader
}

// NewGPTDegradationHandler creates a new GPTDegradationHandler.
func NewGPTDegradationHandler(
	degradationSvc *service.GPTDegradationService,
	settingSvc *service.SettingService,
	groupRepo service.GroupRepository,
) *GPTDegradationHandler {
	h := &GPTDegradationHandler{}
	if degradationSvc != nil {
		h.degradationSvc = degradationSvc
	}
	if settingSvc != nil {
		h.settingSvc = settingSvc
	}
	if groupRepo != nil {
		h.groupRepo = groupRepo
	}
	return h
}

// GPTDegradedAccountItem represents a single degraded ChatGPT OAuth account in
// the admin listing response.
type GPTDegradedAccountItem struct {
	ID          int64                         `json:"id"`
	Name        string                        `json:"name"`
	PlanType    string                        `json:"plan_type"`
	Status      string                        `json:"status"`
	GroupIDs    []int64                       `json:"group_ids"`
	ProxyID     *int64                        `json:"proxy_id,omitempty"`
	Degradation *service.GPTDegradationRecord `json:"degradation"`
}

type gptDegradationCheckRequest struct {
	AccountID int64 `json:"account_id"`
}

type gptDegradationManualDegradeRequest struct {
	TargetGroupID int64  `json:"target_group_id"`
	Reason        string `json:"reason"`
}

type gptDegradationManualRestoreRequest struct {
	GroupIDs []int64 `json:"group_ids"`
}

// GetConfig returns the effective normalized GPT degradation configuration.
// GET /api/v1/admin/openai/degradation/config
func (h *GPTDegradationHandler) GetConfig(c *gin.Context) {
	if h == nil || h.settingSvc == nil {
		response.Success(c, service.DefaultGPTDegradationConfig())
		return
	}
	cfg := h.settingSvc.GetGPTDegradationConfig(c.Request.Context())
	if cfg == nil {
		cfg = service.DefaultGPTDegradationConfig()
	}
	response.Success(c, cfg)
}

// UpdateConfig validates and persists GPT degradation configuration.
// PUT /api/v1/admin/openai/degradation/config
func (h *GPTDegradationHandler) UpdateConfig(c *gin.Context) {
	if h == nil || h.settingSvc == nil {
		response.Error(c, http.StatusServiceUnavailable, "gpt degradation config service is unavailable")
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(c.Request.Body, 1<<20))
	if err != nil {
		response.BadRequest(c, "failed to read request body: "+err.Error())
		return
	}
	if len(strings.TrimSpace(string(rawBody))) == 0 {
		response.BadRequest(c, "request body is required")
		return
	}

	cfg, err := service.ParseGPTDegradationConfig(string(rawBody))
	if err != nil {
		response.BadRequest(c, "invalid gpt degradation config JSON: "+err.Error())
		return
	}
	if err := cfg.Validate(); err != nil {
		response.BadRequest(c, err.Error())
		return
	}

	if err := h.validateTargetGroups(c.Request.Context(), cfg); err != nil {
		response.BadRequest(c, err.Error())
		return
	}

	saved, err := h.settingSvc.SaveGPTDegradationConfig(c.Request.Context(), cfg)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, saved)
}

// ListDegradedAccounts returns all currently degraded OpenAI OAuth accounts.
// GET /api/v1/admin/openai/degradation/accounts
func (h *GPTDegradationHandler) ListDegradedAccounts(c *gin.Context) {
	if h == nil || h.degradationSvc == nil {
		response.Error(c, http.StatusServiceUnavailable, "gpt degradation service is unavailable")
		return
	}

	accounts, err := h.degradationSvc.ListDegradedAccounts(c.Request.Context())
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}

	items := make([]GPTDegradedAccountItem, 0, len(accounts))
	for _, acc := range accounts {
		if acc == nil {
			continue
		}
		planType := strings.ToLower(strings.TrimSpace(acc.GetCredential("plan_type")))
		if planType == "" {
			planType = "unknown"
		}
		groupIDs := append([]int64(nil), acc.GroupIDs...)
		if groupIDs == nil {
			groupIDs = []int64{}
		}
		items = append(items, GPTDegradedAccountItem{
			ID:          acc.ID,
			Name:        acc.Name,
			PlanType:    planType,
			Status:      acc.Status,
			GroupIDs:    groupIDs,
			ProxyID:     acc.ProxyID,
			Degradation: service.ParseGPTDegradationRecord(acc.Extra),
		})
	}

	response.Success(c, gin.H{
		"items": items,
		"total": len(items),
	})
}

// TriggerCheck runs either a single-account probe (when account_id > 0) or a
// full sweep (when body is empty or account_id == 0).
// POST /api/v1/admin/openai/degradation/check
func (h *GPTDegradationHandler) TriggerCheck(c *gin.Context) {
	if h == nil || h.degradationSvc == nil {
		response.Error(c, http.StatusServiceUnavailable, "gpt degradation service is unavailable")
		return
	}

	var req gptDegradationCheckRequest
	if err := decodeOptionalJSONBody(c.Request.Body, &req); err != nil {
		response.BadRequest(c, "invalid request body: "+err.Error())
		return
	}
	if req.AccountID < 0 {
		response.BadRequest(c, "account_id must be >= 0")
		return
	}

	ctx := c.Request.Context()
	if req.AccountID > 0 {
		res, err := h.degradationSvc.CheckAccount(ctx, req.AccountID, service.GPTDegradationTriggerManual)
		if err != nil {
			h.writeDegradationError(c, err)
			return
		}
		if res != nil && res.Migrated {
			_, _ = h.degradationSvc.RefreshDegradedAccountsMetric(ctx)
		}
		response.Success(c, res)
		return
	}

	summary, err := h.degradationSvc.RunSweepOnce(ctx)
	if err != nil {
		h.writeDegradationError(c, err)
		return
	}
	response.Success(c, summary)
}

// ManualDegrade performs an explicit admin-initiated one-way migration of an
// eligible ChatGPT OAuth account to a degraded Ultrafast/Fast group.
// POST /api/v1/admin/openai/degradation/accounts/:id/degrade
func (h *GPTDegradationHandler) ManualDegrade(c *gin.Context) {
	if h == nil || h.degradationSvc == nil {
		response.Error(c, http.StatusServiceUnavailable, "gpt degradation service is unavailable")
		return
	}

	accountID, ok := parsePositivePathID(c, "id")
	if !ok {
		return
	}

	var req gptDegradationManualDegradeRequest
	if err := decodeOptionalJSONBody(c.Request.Body, &req); err != nil {
		response.BadRequest(c, "invalid request body: "+err.Error())
		return
	}
	if req.TargetGroupID < 0 {
		response.BadRequest(c, "target_group_id must be >= 0")
		return
	}

	ctx := c.Request.Context()
	operator := extractAdminOperatorLabel(c)
	res, err := h.degradationSvc.ManualDegradeAccount(ctx, accountID, req.TargetGroupID, operator, req.Reason)
	if err != nil {
		h.writeDegradationError(c, err)
		return
	}
	_, _ = h.degradationSvc.RefreshDegradedAccountsMetric(ctx)
	response.Success(c, res)
}

// ManualRestore is the sole explicit admin action that moves a degraded account
// back to normal group(s) (provided group_ids or saved origin_group_ids).
// POST /api/v1/admin/openai/degradation/accounts/:id/restore
func (h *GPTDegradationHandler) ManualRestore(c *gin.Context) {
	if h == nil || h.degradationSvc == nil {
		response.Error(c, http.StatusServiceUnavailable, "gpt degradation service is unavailable")
		return
	}

	accountID, ok := parsePositivePathID(c, "id")
	if !ok {
		return
	}

	var req gptDegradationManualRestoreRequest
	if err := decodeOptionalJSONBody(c.Request.Body, &req); err != nil {
		response.BadRequest(c, "invalid request body: "+err.Error())
		return
	}
	for _, gid := range req.GroupIDs {
		if gid <= 0 {
			response.BadRequest(c, "group_ids must contain only positive integers")
			return
		}
	}

	ctx := c.Request.Context()
	operator := extractAdminOperatorLabel(c)
	res, err := h.degradationSvc.ManualRestoreAccount(ctx, accountID, req.GroupIDs, operator)
	if err != nil {
		h.writeDegradationError(c, err)
		return
	}
	_, _ = h.degradationSvc.RefreshDegradedAccountsMetric(ctx)
	response.Success(c, res)
}

func (h *GPTDegradationHandler) validateTargetGroups(ctx context.Context, cfg *service.GPTDegradationConfig) error {
	if h.groupRepo == nil || cfg == nil {
		return nil
	}

	targetSet := make(map[int64]struct{}, len(cfg.GroupMappings)+1)
	for _, dstID := range cfg.GroupMappings {
		if dstID > 0 {
			targetSet[dstID] = struct{}{}
		}
	}
	if cfg.DefaultDegradedGroupID > 0 {
		targetSet[cfg.DefaultDegradedGroupID] = struct{}{}
	}
	if len(targetSet) == 0 {
		return nil
	}

	targetIDs := make([]int64, 0, len(targetSet))
	for id := range targetSet {
		targetIDs = append(targetIDs, id)
	}
	sort.Slice(targetIDs, func(i, j int) bool { return targetIDs[i] < targetIDs[j] })

	for _, targetID := range targetIDs {
		grp, err := h.groupRepo.GetByIDLite(ctx, targetID)
		if err != nil {
			return fmt.Errorf("target degraded group %d not found: %w", targetID, err)
		}
		if grp == nil {
			return fmt.Errorf("target degraded group %d not found", targetID)
		}
		if grp.Platform != "" && grp.Platform != service.PlatformOpenAI {
			return fmt.Errorf("target degraded group %d has platform %q, expected %q", targetID, grp.Platform, service.PlatformOpenAI)
		}
		if cfg.RequireTargetUltrafast && !grp.ForceOpenAIUltrafast && !grp.ForceOpenAIFast {
			return fmt.Errorf("target degraded group %d must enable force_openai_ultrafast or force_openai_fast when require_target_ultrafast is true", targetID)
		}
	}

	return nil
}

func (h *GPTDegradationHandler) writeDegradationError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, service.ErrAccountNotFound), errors.Is(err, service.ErrGroupNotFound):
		response.NotFound(c, err.Error())
	case errors.Is(err, service.ErrGPTDegradationAlreadyDegraded),
		errors.Is(err, service.ErrGPTDegradationNotDegraded):
		response.Error(c, http.StatusConflict, err.Error())
	case errors.Is(err, service.ErrGPTDegradationAccountIneligible),
		errors.Is(err, service.ErrGPTDegradationTargetGroupMissing),
		errors.Is(err, service.ErrGPTDegradationTargetNotUltrafast),
		errors.Is(err, service.ErrGPTDegradationRestoreGroupsEmpty):
		response.BadRequest(c, err.Error())
	case errors.Is(err, service.ErrGPTDegradationNotConfigured):
		response.Error(c, http.StatusServiceUnavailable, err.Error())
	default:
		response.ErrorFrom(c, err)
	}
}

func decodeOptionalJSONBody(body io.Reader, dst any) error {
	if body == nil {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(body, 1<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	return json.Unmarshal(raw, dst)
}

func parsePositivePathID(c *gin.Context, param string) (int64, bool) {
	id, err := strconv.ParseInt(strings.TrimSpace(c.Param(param)), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "invalid "+param)
		return 0, false
	}
	return id, true
}

func extractAdminOperatorLabel(c *gin.Context) string {
	if c == nil {
		return "admin"
	}
	if c.Request != nil {
		if principal := adminaccess.FromContext(c.Request.Context()); principal != nil {
			if name := strings.TrimSpace(principal.KeyName); name != "" {
				return "scoped_key:" + name
			}
			if keyID := strings.TrimSpace(principal.KeyID); keyID != "" {
				return "scoped_key:" + keyID
			}
			if principal.CreatorID > 0 {
				return fmt.Sprintf("scoped_key:creator:%d", principal.CreatorID)
			}
		}
	}
	if subject, ok := middleware.GetAuthSubjectFromContext(c); ok && subject.UserID > 0 {
		return fmt.Sprintf("admin:%d", subject.UserID)
	}
	if role, ok := middleware.GetUserRoleFromContext(c); ok && strings.TrimSpace(role) != "" {
		return strings.TrimSpace(role)
	}
	return "admin"
}
