//go:build unit

package service

import (
	"context"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// --- Thread-safe in-memory test fakes ---

type fakeGPTDegradationStore struct {
	mu               sync.Mutex
	accounts         map[int64]*Account
	groups           map[int64]*Group
	migrateCalls     int
	updateExtraCalls int
	txOriginOverride map[int64][]int64
}

func newFakeGPTDegradationStore() *fakeGPTDegradationStore {
	return &fakeGPTDegradationStore{
		accounts:         make(map[int64]*Account),
		groups:           make(map[int64]*Group),
		txOriginOverride: make(map[int64][]int64),
	}
}

func (f *fakeGPTDegradationStore) putAccount(acc *Account) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accounts[acc.ID] = cloneTestAccount(acc)
}

func (f *fakeGPTDegradationStore) putGroup(g *Group) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *g
	f.groups[g.ID] = &cp
}

func (f *fakeGPTDegradationStore) getAccountSnapshot(id int64) *Account {
	f.mu.Lock()
	defer f.mu.Unlock()
	return cloneTestAccount(f.accounts[id])
}

func (f *fakeGPTDegradationStore) GetByID(_ context.Context, id int64) (*Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	acc, ok := f.accounts[id]
	if !ok {
		return nil, errors.New("account not found")
	}
	return cloneTestAccount(acc), nil
}

func (f *fakeGPTDegradationStore) GetByIDLite(_ context.Context, id int64) (*Group, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, ok := f.groups[id]
	if !ok {
		return nil, errors.New("group not found")
	}
	cp := *g
	return &cp, nil
}

func (f *fakeGPTDegradationStore) MigrateAccountGroupsAtomic(
	_ context.Context,
	accountID int64,
	removeGroupIDs, addGroupIDs []int64,
	extraPatch map[string]any,
) ([]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	acc, ok := f.accounts[accountID]
	if !ok {
		return nil, errors.New("account not found")
	}
	f.migrateCalls++

	origin := append([]int64(nil), acc.GroupIDs...)
	if override, has := f.txOriginOverride[accountID]; has {
		origin = append([]int64(nil), override...)
	}

	next := make([]int64, 0, len(acc.GroupIDs)+len(addGroupIDs))
	for _, gid := range acc.GroupIDs {
		if !slices.Contains(removeGroupIDs, gid) {
			next = append(next, gid)
		}
	}
	for _, gid := range addGroupIDs {
		if gid > 0 && !slices.Contains(next, gid) {
			next = append(next, gid)
		}
	}
	acc.GroupIDs = next

	if acc.Extra == nil {
		acc.Extra = make(map[string]any)
	}
	for k, v := range extraPatch {
		acc.Extra[k] = v
	}
	return origin, nil
}

func (f *fakeGPTDegradationStore) UpdateAccountDegradationExtra(
	_ context.Context,
	accountID int64,
	record *GPTDegradationRecord,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	acc, ok := f.accounts[accountID]
	if !ok {
		return errors.New("account not found")
	}
	f.updateExtraCalls++
	if acc.Extra == nil {
		acc.Extra = make(map[string]any)
	}
	for k, v := range record.ToExtraPatch() {
		acc.Extra[k] = v
	}
	return nil
}

func (f *fakeGPTDegradationStore) ListOpenAIOAuthDegradationCandidates(_ context.Context) ([]*Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*Account, 0, len(f.accounts))
	for _, acc := range f.accounts {
		out = append(out, cloneTestAccount(acc))
	}
	return out, nil
}

func (f *fakeGPTDegradationStore) ListDegradedOpenAIAccounts(_ context.Context) ([]*Account, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*Account, 0)
	for _, acc := range f.accounts {
		if acc.Platform == PlatformOpenAI && ParseGPTDegradationRecord(acc.Extra).IsDegraded() {
			out = append(out, cloneTestAccount(acc))
		}
	}
	return out, nil
}

func cloneTestAccount(acc *Account) *Account {
	if acc == nil {
		return nil
	}
	cp := *acc
	if acc.GroupIDs != nil {
		cp.GroupIDs = append([]int64(nil), acc.GroupIDs...)
	}
	if acc.Credentials != nil {
		cp.Credentials = make(map[string]any, len(acc.Credentials))
		for k, v := range acc.Credentials {
			cp.Credentials[k] = v
		}
	}
	if acc.Extra != nil {
		cp.Extra = make(map[string]any, len(acc.Extra))
		for k, v := range acc.Extra {
			cp.Extra[k] = v
		}
	}
	return &cp
}

type fakeGPTProbeExecutor struct {
	mu      sync.Mutex
	calls   []int64
	handler func(ctx context.Context, account *Account, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error)
}

func (e *fakeGPTProbeExecutor) ExecuteReasoningProbe(
	ctx context.Context,
	account *Account,
	req GPTDegradationProbeRequest,
) (*GPTDegradationProbeResponse, error) {
	e.mu.Lock()
	e.calls = append(e.calls, account.ID)
	h := e.handler
	e.mu.Unlock()
	if h == nil {
		return nil, errors.New("no probe handler configured")
	}
	return h(ctx, account, req)
}

func (e *fakeGPTProbeExecutor) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.calls)
}

func (e *fakeGPTProbeExecutor) callsFor(accountID int64) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, id := range e.calls {
		if id == accountID {
			n++
		}
	}
	return n
}

func makeOpenAIOAuthAccount(id int64, groupIDs []int64, planType string) *Account {
	return &Account{
		ID:          id,
		Name:        "oauth-acct",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		GroupIDs:    append([]int64(nil), groupIDs...),
		Credentials: map[string]any{
			"plan_type": planType,
		},
		Extra: make(map[string]any),
	}
}

// --- Tests ---

func TestGPTDegradationConfig_DefaultsNormalizeValidate(t *testing.T) {
	def := DefaultGPTDegradationConfig()
	require.False(t, def.Enabled)
	require.Equal(t, "gpt-5.4", def.ProbeModel)
	require.Equal(t, "high", def.ProbeReasoningEffort)
	require.Equal(t, 180, def.ProbeIntervalMinutes)
	require.Equal(t, 8, def.ProbeConcurrency)
	require.Equal(t, 60, def.ProbeTimeoutSeconds)
	require.Equal(t, 600, def.MinReasoningTokens)
	require.Equal(t, 2, def.DegradeThreshold)
	require.True(t, def.PassiveTriggerEnabled)
	require.Equal(t, 2000, def.PassiveTriggerMinInputTokens)
	require.Equal(t, 3, def.PassiveTriggerStreak)
	require.Equal(t, 30, def.PerAccountProbeCooldownMinutes)
	require.True(t, def.RequireTargetUltrafast)
	require.NoError(t, def.Validate())

	// Partial JSON preserves defaults.
	parsed, err := ParseGPTDegradationConfig(`{"enabled":true,"group_mappings":{"10":99},"probe_model":"gpt-5.4-codex"}`)
	require.NoError(t, err)
	require.True(t, parsed.Enabled)
	require.Equal(t, int64(99), parsed.GroupMappings[10])
	require.Equal(t, "gpt-5.4-codex", parsed.ProbeModel)
	require.Equal(t, 600, parsed.MinReasoningTokens)
	require.NoError(t, parsed.Validate())

	// Enabled without target group fails validation.
	noTarget := DefaultGPTDegradationConfig()
	noTarget.Enabled = true
	require.Error(t, noTarget.Validate())

	// Self-mapping fails validation.
	selfMap := DefaultGPTDegradationConfig()
	selfMap.GroupMappings[10] = 10
	require.Error(t, selfMap.Validate())

	// Invalid reasoning effort fails validation.
	badEffort := DefaultGPTDegradationConfig()
	badEffort.ProbeReasoningEffort = "low"
	require.Error(t, badEffort.Validate())

	// Normalize clamps out-of-range values into safe bounds.
	wild := &GPTDegradationConfig{
		ProbeModel:           "  ",
		ProbeReasoningEffort: "INVALID",
		ProbeIntervalMinutes: 5,
		ProbeConcurrency:     999,
		ProbeTimeoutSeconds:  500,
		MinReasoningTokens:   -10,
		DegradeThreshold:     50,
		PassiveTriggerStreak: 0,
	}
	wild.Normalize()
	require.Equal(t, "gpt-5.4", wild.ProbeModel)
	require.Equal(t, "high", wild.ProbeReasoningEffort)
	require.Equal(t, 15, wild.ProbeIntervalMinutes)
	require.Equal(t, 32, wild.ProbeConcurrency)
	require.Equal(t, 180, wild.ProbeTimeoutSeconds)
	require.Equal(t, 600, wild.MinReasoningTokens)
	require.Equal(t, 10, wild.DegradeThreshold)
	require.Equal(t, 3, wild.PassiveTriggerStreak)
	require.NoError(t, wild.Validate())
}

func TestGPTDegradationRecord_ParseAndRoundTrip(t *testing.T) {
	require.Nil(t, ParseGPTDegradationRecord(nil))
	require.Nil(t, ParseGPTDegradationRecord(map[string]any{}))

	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	rec := &GPTDegradationRecord{
		State:                 GPTDegradationStateDegraded,
		OriginGroupIDs:        []int64{10, 11},
		TargetDegradedGroupID: 99,
		DegradedAt:            &now,
		Reason:                "reasoning tokens truncated",
		Evidence:              "reasoning_tokens=516",
		ConsecutiveFailures:   2,
		LastProbeAt:           &now,
		LastProbeOutcome:      string(GPTDegradationProbeOutcomeFailReasoningTruncated),
		LastReasoningTokens:   516,
		LastAnswerMatched:     true,
		LastModel:             "gpt-5.4",
	}

	patch := rec.ToExtraPatch()
	got := ParseGPTDegradationRecord(patch)
	require.NotNil(t, got)
	require.True(t, got.IsDegraded())
	require.Equal(t, []int64{10, 11}, got.OriginGroupIDs)
	require.Equal(t, int64(99), got.TargetDegradedGroupID)
	require.Equal(t, 2, got.ConsecutiveFailures)
	require.Equal(t, 516, got.LastReasoningTokens)
	require.True(t, got.LastAnswerMatched)
	require.Equal(t, "gpt-5.4", got.LastModel)
}

// TestGPTDegradationChallenges_ExactMathAcross60Seeds independently parses each
// generated prompt and verifies exact mathematical ground truth across all 3
// clean-room challenge families.
func TestGPTDegradationChallenges_ExactMathAcross60Seeds(t *testing.T) {
	familyCounts := map[string]int{}
	uniqueAnswers := map[string]map[int64]struct{}{
		GPTDegradationChallengeFamilyPigeonhole: {},
		GPTDegradationChallengeFamilyLedger:     {},
		GPTDegradationChallengeFamilySchedule:   {},
	}

	intRE := regexp.MustCompile(`-?\d+`)

	for seed := int64(0); seed < 60; seed++ {
		ch := GenerateGPTDegradationChallenge(seed)
		require.NotEmpty(t, ch.Prompt)
		require.NotEmpty(t, ch.SystemPrompt)
		require.Contains(t, ch.Prompt, "FINAL_ANSWER: <integer>")
		familyCounts[ch.Family]++
		uniqueAnswers[ch.Family][ch.ExpectedAnswer] = struct{}{}

		// Deterministic regeneration check.
		chAgain := GenerateGPTDegradationChallenge(seed)
		require.Equal(t, ch, chAgain)

		numsRaw := intRE.FindAllString(ch.Prompt, -1)
		nums := make([]int, len(numsRaw))
		for i, s := range numsRaw {
			v, err := strconv.Atoi(s)
			require.NoError(t, err)
			nums[i] = v
		}

		switch ch.Family {
		case GPTDegradationChallengeFamilyPigeonhole:
			// Prompt integers order:
			// total, qA, qB, qC, qD, blanks,
			// "1.", rEach, rEach, "2.", rPair, "3.", rSingle
			require.Len(t, nums, 13, "seed=%d prompt=%s", seed, ch.Prompt)
			total, qA, qB, qC, qD, blanks := nums[0], nums[1], nums[2], nums[3], nums[4], nums[5]
			rEach, rEach2, rPair, rSingle := nums[7], nums[8], nums[10], nums[12]
			require.Equal(t, qA+qB+qC+qD+blanks, total)
			require.Equal(t, rEach, rEach2)

			// Independent mathematical verification:
			// Find exact maximum draw count M for which a valid adversarial draw
			// (a<=qA, b<=qB, c<=qC, d<=qD, u<=blanks) violates at least one condition.
			maxFailA := (total - qA) + (rEach - 1)
			maxFailB := (total - qB) + (rEach - 1)
			maxFailCD := (qA + qB + blanks) + (rPair - 1)
			maxFailSingle := blanks + min(qA, rSingle-1) + min(qB, rSingle-1) + min(qC, rSingle-1) + min(qD, rSingle-1)

			// Verify each adversarial witness is feasible (<= total).
			require.LessOrEqual(t, maxFailA, total)
			require.LessOrEqual(t, maxFailB, total)
			require.LessOrEqual(t, maxFailCD, total)
			require.LessOrEqual(t, maxFailSingle, total)

			expected := int64(max(max(maxFailA, maxFailB), max(maxFailCD, maxFailSingle)) + 1)
			require.Equal(t, expected, ch.ExpectedAnswer, "pigeonhole mismatch for seed=%d", seed)

		case GPTDegradationChallengeFamilyLedger:
			// Prompt integers order:
			// 6, x0, y0, z0,
			// Step 1: 1, c1, d1, d1, c1
			// Step 2: 2, 2(in 2*X), m2, t2, c2, d2
			// Step 3: 3, 2(in /2), c3, 2(in /2), c3
			// Step 4: 4, m4, k4, c4
			// Step 5: 5, c5, m5, d5
			// Step 6: 6, wX, wY, wZ
			require.Len(t, nums, 32, "seed=%d prompt=%s", seed, ch.Prompt)
			x, y, z := nums[1], nums[2], nums[3]
			c1, d1 := nums[5], nums[6]
			m2, t2, c2, d2 := nums[11], nums[12], nums[13], nums[14]
			c3 := nums[17]
			m4, k4, c4 := nums[21], nums[22], nums[23]
			c5, m5, d5 := nums[25], nums[26], nums[27]
			wX, wY, wZ := nums[29], nums[30], nums[31]

			if (x+y)%2 == 0 {
				x = x + z + c1
				y = y + d1
			} else {
				x = x + d1
				z = z + y + c1
			}
			r2 := (2*x + y) % m2
			if r2 >= t2 {
				y = y + r2 + c2
			} else {
				z = z + r2 + d2
			}
			if x > z {
				z = z + (x-z)/2
				x = x + c3
			} else {
				x = x + (z-x)/2
				z = z + c3
			}
			s4 := (x + y + z) % m4
			x = x + s4*k4
			y = y + c4
			if y >= x {
				x, y = y, x
				z = z + c5
			} else {
				y = y + (x-y)%m5
				z = z + d5
			}
			expected := int64(wX*x + wY*y + wZ*z)
			require.Equal(t, expected, ch.ExpectedAnswer, "ledger mismatch for seed=%d", seed)

		case GPTDegradationChallengeFamilySchedule:
			// Parse integers in order from prompt text:
			// 7, 1, 7 (header)
			// T1: 1, d1, 0
			// T2: 2, d2, r2
			// T3: 3, d3, 1, lag13, 2, 0
			// T4: 4, d4, 1, 0, 2, lag24
			// T5: 5, d5, 3, lag35, 4, 0
			// T6: 6, d6, 2, lag26, 4, lag46, 6, 4, cutoff, 6, bonus, 6
			// T7: 7, d7, 5, 0, 6, lag67, 3, lag37, 7
			require.Len(t, nums, 48, "seed=%d prompt=%s", seed, ch.Prompt)
			d1 := nums[4]
			d2, r2 := nums[7], nums[8]
			d3, lag13 := nums[10], nums[12]
			d4, lag24 := nums[16], nums[20]
			d5, lag35 := nums[22], nums[24]
			d6, lag26, lag46 := nums[28], nums[30], nums[32]
			cutoff, bonus := nums[35], nums[37]
			d7, lag67, lag37 := nums[40], nums[44], nums[46]

			f1 := d1
			f2 := r2 + d2
			f3 := max(f1+lag13, f2) + d3
			f4 := max(f1, f2+lag24) + d4
			d6Eff := d6
			if f4 <= cutoff {
				d6Eff -= bonus
			}
			f5 := max(f3+lag35, f4) + d5
			f6 := max(f2+lag26, f4+lag46) + d6Eff
			f7 := max(f5, max(f6+lag67, f3+lag37)) + d7
			require.Equal(t, int64(f7), ch.ExpectedAnswer, "schedule mismatch for seed=%d", seed)

		default:
			t.Fatalf("unexpected challenge family %q", ch.Family)
		}
	}

	require.Equal(t, 20, familyCounts[GPTDegradationChallengeFamilyPigeonhole])
	require.Equal(t, 20, familyCounts[GPTDegradationChallengeFamilyLedger])
	require.Equal(t, 20, familyCounts[GPTDegradationChallengeFamilySchedule])

	// Verify answers vary across seeds in every family (cannot be memorized).
	for fam, answers := range uniqueAnswers {
		require.GreaterOrEqual(t, len(answers), 10, "family %s should produce varied answers", fam)
	}
}

func TestEvaluateGPTDegradationProbe(t *testing.T) {
	ch := GPTDegradationChallenge{ExpectedAnswer: 147}

	// Exact FINAL_ANSWER + healthy reasoning tokens -> pass.
	outcome, matched, reason := EvaluateGPTDegradationProbe(ch, &GPTDegradationProbeResponse{
		OutputText:      "Step 1...\nFINAL_ANSWER: 147",
		ReasoningTokens: 1200,
	}, 600)
	require.Equal(t, GPTDegradationProbeOutcomePass, outcome)
	require.True(t, matched)
	require.Empty(t, reason)

	// Multiple FINAL_ANSWER lines (e.g. quoting format first) uses the last one.
	outcome, matched, _ = EvaluateGPTDegradationProbe(ch, &GPTDegradationProbeResponse{
		OutputText:      "Format is FINAL_ANSWER: 0\nFinal result:\nFINAL_ANSWER: **147**",
		ReasoningTokens: 700,
	}, 600)
	require.Equal(t, GPTDegradationProbeOutcomePass, outcome)
	require.True(t, matched)

	// Fallback standalone integer on final line -> pass.
	outcome, matched, _ = EvaluateGPTDegradationProbe(ch, &GPTDegradationProbeResponse{
		OutputText:      "After computing all steps, the result is:\n147",
		ReasoningTokens: 600,
	}, 600)
	require.Equal(t, GPTDegradationProbeOutcomePass, outcome)
	require.True(t, matched)

	// Correct answer BUT reasoning tokens truncated (~516 or 0) -> fail_reasoning_truncated.
	for _, lowTokens := range []int{0, 516, 599} {
		outcome, matched, reason = EvaluateGPTDegradationProbe(ch, &GPTDegradationProbeResponse{
			OutputText:      "FINAL_ANSWER: 147",
			ReasoningTokens: lowTokens,
		}, 600)
		require.Equal(t, GPTDegradationProbeOutcomeFailReasoningTruncated, outcome)
		require.True(t, matched)
		require.Contains(t, reason, "truncated")
	}

	// Wrong answer even with high reasoning tokens -> fail_answer.
	outcome, matched, reason = EvaluateGPTDegradationProbe(ch, &GPTDegradationProbeResponse{
		OutputText:      "FINAL_ANSWER: 146",
		ReasoningTokens: 1800,
	}, 600)
	require.Equal(t, GPTDegradationProbeOutcomeFailAnswer, outcome)
	require.False(t, matched)
	require.Contains(t, reason, "mismatch")

	// Ambiguous final line with two integers and no marker -> fail_answer.
	outcome, matched, _ = EvaluateGPTDegradationProbe(ch, &GPTDegradationProbeResponse{
		OutputText:      "It could be 146 or 147",
		ReasoningTokens: 1800,
	}, 600)
	require.Equal(t, GPTDegradationProbeOutcomeFailAnswer, outcome)
	require.False(t, matched)

	// Nil response -> error.
	outcome, matched, _ = EvaluateGPTDegradationProbe(ch, nil, 600)
	require.Equal(t, GPTDegradationProbeOutcomeError, outcome)
	require.False(t, matched)
}

func TestGPTDegradationService_IneligibleAndTargetGroupValidation(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 99, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIUltrafast: false, ForceOpenAIFast: false})
	store.putGroup(&Group{ID: 100, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIUltrafast: true})

	// Non-OpenAI account.
	store.putAccount(&Account{
		ID: 1, Platform: PlatformAnthropic, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10},
	})
	// OpenAI API-key account (not OAuth-like).
	store.putAccount(&Account{
		ID: 2, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, GroupIDs: []int64{10},
	})
	// Eligible OpenAI OAuth account mapped to non-ultrafast target group 99.
	store.putAccount(makeOpenAIOAuthAccount(3, []int64{10}, "plus"))

	exec := &fakeGPTProbeExecutor{}
	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.GroupMappings = map[int64]int64{10: 99}
	cfg.RequireTargetUltrafast = true

	svc := NewGPTDegradationService(
		store, store, store, exec,
		func(context.Context) *GPTDegradationConfig { return cfg },
		WithGPTDegradationProxyRateLimit(1000, 100),
	)

	_, err := svc.CheckAccount(context.Background(), 1, GPTDegradationTriggerManual)
	require.ErrorIs(t, err, ErrGPTDegradationAccountIneligible)

	_, err = svc.CheckAccount(context.Background(), 2, GPTDegradationTriggerManual)
	require.ErrorIs(t, err, ErrGPTDegradationAccountIneligible)

	_, err = svc.CheckAccount(context.Background(), 3, GPTDegradationTriggerManual)
	require.ErrorIs(t, err, ErrGPTDegradationTargetNotUltrafast)
	require.Equal(t, 0, exec.callCount())

	// Switch mapping to Ultrafast group 100 -> allowed.
	cfg.GroupMappings[10] = 100
	exec.handler = func(_ context.Context, _ *Account, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
		ch := GenerateGPTDegradationChallenge(7)
		return &GPTDegradationProbeResponse{
			OutputText:      "FINAL_ANSWER: " + strconv.FormatInt(ch.ExpectedAnswer, 10),
			ReasoningTokens: 900,
			Model:           "gpt-5.4",
		}, nil
	}
	svc = NewGPTDegradationService(
		store, store, store, exec,
		func(context.Context) *GPTDegradationConfig { return cfg },
		WithGPTDegradationProxyRateLimit(1000, 100),
		WithGPTDegradationSeedFunc(func(int64) int64 { return 7 }),
	)
	res, err := svc.CheckAccount(context.Background(), 3, GPTDegradationTriggerManual)
	require.NoError(t, err)
	require.Equal(t, GPTDegradationProbeOutcomePass, res.Outcome)
	require.Equal(t, GPTDegradationStateNormal, res.State)
}

func TestGPTDegradationService_TransientErrorsDoNotIncrementOrMigrate(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 99, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIUltrafast: true})

	acc := makeOpenAIOAuthAccount(11, []int64{10}, "team")
	// Start from suspect (1 failure) to prove transient errors preserve streak without incrementing.
	acc.Extra = (&GPTDegradationRecord{
		State:               GPTDegradationStateSuspect,
		ConsecutiveFailures: 1,
	}).ToExtraPatch()
	store.putAccount(acc)

	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.GroupMappings = map[int64]int64{10: 99}
	cfg.DegradeThreshold = 2

	exec := &fakeGPTProbeExecutor{
		handler: func(_ context.Context, _ *Account, _ GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			return nil, errors.New("upstream HTTP 429 rate limited")
		},
	}

	var checkMetrics []string
	var migMetrics []string
	svc := NewGPTDegradationService(
		store, store, store, exec,
		func(context.Context) *GPTDegradationConfig { return cfg },
		WithGPTDegradationProxyRateLimit(1000, 100),
	)
	svc.SetCheckHook(func(result string) { checkMetrics = append(checkMetrics, result) })
	svc.SetMigrationHook(func(direction, trigger string) { migMetrics = append(migMetrics, direction+":"+trigger) })

	for i := 0; i < 3; i++ {
		res, err := svc.CheckAccount(context.Background(), 11, GPTDegradationTriggerAutoProbe)
		require.NoError(t, err)
		require.Equal(t, GPTDegradationProbeOutcomeError, res.Outcome)
		require.Equal(t, GPTDegradationStateSuspect, res.State)
		require.Equal(t, 1, res.ConsecutiveFailures)
		require.False(t, res.Migrated)
	}

	snap := store.getAccountSnapshot(11)
	require.Equal(t, []int64{10}, snap.GroupIDs)
	rec := ParseGPTDegradationRecord(snap.Extra)
	require.NotNil(t, rec)
	require.Equal(t, GPTDegradationStateSuspect, rec.State)
	require.Equal(t, 1, rec.ConsecutiveFailures)
	require.Equal(t, string(GPTDegradationProbeOutcomeError), rec.LastProbeOutcome)
	require.Equal(t, 0, store.migrateCalls)
	require.Equal(t, []string{"error", "error", "error"}, checkMetrics)
	require.Empty(t, migMetrics)
}

func TestGPTDegradationService_SuspectThenOneWayMigrationAndManualRestore(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 12, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 99, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIUltrafast: true})

	store.putAccount(makeOpenAIOAuthAccount(21, []int64{10, 12}, "pro"))

	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.GroupMappings = map[int64]int64{10: 99}
	cfg.DegradeThreshold = 2
	cfg.MinReasoningTokens = 600

	baseTime := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	now := baseTime
	var seedSeq atomic.Int64

	var mode string
	exec := &fakeGPTProbeExecutor{
		handler: func(_ context.Context, _ *Account, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			seed := seedSeq.Load()
			ch := GenerateGPTDegradationChallenge(seed)
			switch mode {
			case "truncated":
				// Correct answer, but reasoning_tokens truncated to 516 (< 600).
				return &GPTDegradationProbeResponse{
					OutputText:      "FINAL_ANSWER: " + strconv.FormatInt(ch.ExpectedAnswer, 10),
					ReasoningTokens: 516,
					Model:           req.Model,
				}, nil
			case "wrong":
				return &GPTDegradationProbeResponse{
					OutputText:      "FINAL_ANSWER: " + strconv.FormatInt(ch.ExpectedAnswer+1, 10),
					ReasoningTokens: 900,
					Model:           req.Model,
				}, nil
			default:
				return &GPTDegradationProbeResponse{
					OutputText:      "FINAL_ANSWER: " + strconv.FormatInt(ch.ExpectedAnswer, 10),
					ReasoningTokens: 1100,
					Model:           req.Model,
				}, nil
			}
		},
	}

	var migrations []string
	svc := NewGPTDegradationService(
		store, store, store, exec,
		func(context.Context) *GPTDegradationConfig { return cfg },
		WithGPTDegradationProxyRateLimit(1000, 100),
		WithGPTDegradationNowFunc(func() time.Time { return now }),
		WithGPTDegradationSeedFunc(func(int64) int64 { return seedSeq.Add(1) }),
	)
	svc.SetMigrationHook(func(direction, trigger string) {
		migrations = append(migrations, direction+":"+trigger)
	})

	// 1st failure (truncated reasoning) -> suspect, NOT migrated.
	mode = "truncated"
	res1, err := svc.CheckAccount(context.Background(), 21, GPTDegradationTriggerAutoProbe)
	require.NoError(t, err)
	require.Equal(t, GPTDegradationProbeOutcomeFailReasoningTruncated, res1.Outcome)
	require.True(t, res1.AnswerMatched)
	require.Equal(t, GPTDegradationStateSuspect, res1.State)
	require.Equal(t, 1, res1.ConsecutiveFailures)
	require.False(t, res1.Migrated)
	require.Equal(t, []int64{10, 12}, store.getAccountSnapshot(21).GroupIDs)

	// Passing check resets suspect back to normal.
	mode = "pass"
	resPass, err := svc.CheckAccount(context.Background(), 21, GPTDegradationTriggerAutoProbe)
	require.NoError(t, err)
	require.Equal(t, GPTDegradationProbeOutcomePass, resPass.Outcome)
	require.Equal(t, GPTDegradationStateNormal, resPass.State)
	require.Equal(t, 0, resPass.ConsecutiveFailures)

	// Now 2 consecutive failures -> atomic one-way migration to Ultrafast group 99.
	mode = "truncated"
	resFail1, err := svc.CheckAccount(context.Background(), 21, GPTDegradationTriggerAutoProbe)
	require.NoError(t, err)
	require.Equal(t, GPTDegradationStateSuspect, resFail1.State)
	require.Equal(t, 1, resFail1.ConsecutiveFailures)

	mode = "wrong"
	now = now.Add(time.Hour)
	resFail2, err := svc.CheckAccount(context.Background(), 21, GPTDegradationTriggerAutoProbe)
	require.NoError(t, err)
	require.Equal(t, GPTDegradationProbeOutcomeFailAnswer, resFail2.Outcome)
	require.Equal(t, GPTDegradationStateDegraded, resFail2.State)
	require.Equal(t, 2, resFail2.ConsecutiveFailures)
	require.True(t, resFail2.Migrated)
	require.Equal(t, []int64{10, 12}, resFail2.OriginGroupIDs)
	require.Equal(t, int64(99), resFail2.TargetGroupID)

	// Verify persisted account groups & degradation record.
	degradedSnap := store.getAccountSnapshot(21)
	require.Equal(t, []int64{99}, degradedSnap.GroupIDs)
	rec := ParseGPTDegradationRecord(degradedSnap.Extra)
	require.NotNil(t, rec)
	require.True(t, rec.IsDegraded())
	require.Equal(t, []int64{10, 12}, rec.OriginGroupIDs)
	require.Equal(t, int64(99), rec.TargetDegradedGroupID)
	require.NotNil(t, rec.DegradedAt)
	require.NotEmpty(t, rec.Evidence)

	// STRICT ONE-WAY INVARIANT: Even if probe would now pass, RunSweepOnce NEVER
	// probes or auto-restores the already-degraded account!
	mode = "pass"
	now = now.Add(5 * time.Hour)
	callsBeforeSweep := exec.callCount()
	sweepSummary, err := svc.RunSweepOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 1, sweepSummary.Candidates)
	require.Equal(t, 0, sweepSummary.Probed)
	require.Equal(t, 1, sweepSummary.Skipped)
	require.Equal(t, callsBeforeSweep, exec.callCount())
	require.Equal(t, []int64{99}, store.getAccountSnapshot(21).GroupIDs)

	// Direct CheckAccount on already-degraded account is also rejected without probing.
	_, err = svc.CheckAccount(context.Background(), 21, GPTDegradationTriggerManual)
	require.ErrorIs(t, err, ErrGPTDegradationAlreadyDegraded)
	require.Equal(t, callsBeforeSweep, exec.callCount())

	// ONLY ManualRestoreAccount returns the account to its original groups.
	now = now.Add(time.Hour)
	restoreRes, err := svc.ManualRestoreAccount(context.Background(), 21, nil, "admin@example.com")
	require.NoError(t, err)
	require.Equal(t, GPTDegradationStateNormal, restoreRes.State)
	require.True(t, restoreRes.Migrated)
	require.Equal(t, []int64{10, 12}, restoreRes.OriginGroupIDs)

	restoredSnap := store.getAccountSnapshot(21)
	require.Equal(t, []int64{10, 12}, restoredSnap.GroupIDs)
	restoredRec := ParseGPTDegradationRecord(restoredSnap.Extra)
	require.NotNil(t, restoredRec)
	require.Equal(t, GPTDegradationStateNormal, restoredRec.State)
	require.Equal(t, 0, restoredRec.ConsecutiveFailures)
	require.Nil(t, restoredRec.DegradedAt)
	require.NotNil(t, restoredRec.RestoredAt)
	require.Equal(t, "admin@example.com", restoredRec.RestoredBy)

	require.Equal(t, []string{"to_degraded:auto_probe", "manual_restore:manual"}, migrations)

	// Restoring a non-degraded account fails cleanly.
	_, err = svc.ManualRestoreAccount(context.Background(), 21, nil, "admin@example.com")
	require.ErrorIs(t, err, ErrGPTDegradationNotDegraded)
}

func TestGPTDegradationService_ManualDegradeAndCustomRestoreGroups(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 20, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 99, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIFast: true})
	store.putAccount(makeOpenAIOAuthAccount(31, []int64{10}, "plus"))

	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.DefaultDegradedGroupID = 99

	svc := NewGPTDegradationService(
		store, store, store, &fakeGPTProbeExecutor{},
		func(context.Context) *GPTDegradationConfig { return cfg },
	)

	res, err := svc.ManualDegradeAccount(context.Background(), 31, 0, "ops-lead", "confirmed low quality")
	require.NoError(t, err)
	require.Equal(t, GPTDegradationStateDegraded, res.State)
	require.Equal(t, int64(99), res.TargetGroupID)
	require.Equal(t, []int64{10}, res.OriginGroupIDs)
	require.Equal(t, []int64{99}, store.getAccountSnapshot(31).GroupIDs)

	// Restore to a custom group [20] instead of origin [10].
	restoreRes, err := svc.ManualRestoreAccount(context.Background(), 31, []int64{20}, "ops-lead")
	require.NoError(t, err)
	require.Equal(t, GPTDegradationStateNormal, restoreRes.State)
	require.Equal(t, []int64{20}, restoreRes.OriginGroupIDs)
	require.Equal(t, []int64{20}, store.getAccountSnapshot(31).GroupIDs)
}

func TestGPTDegradationService_RunSweepOnceSkipsDegradedAndRefreshesMetrics(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 99, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIUltrafast: true})

	// Account 41: normal, eligible -> should be probed.
	store.putAccount(makeOpenAIOAuthAccount(41, []int64{10}, "plus"))
	// Account 42: already degraded -> MUST be skipped, NEVER probed or restored.
	degradedAcc := makeOpenAIOAuthAccount(42, []int64{99}, "team")
	degradedAcc.Extra = (&GPTDegradationRecord{
		State:                 GPTDegradationStateDegraded,
		OriginGroupIDs:        []int64{10},
		TargetDegradedGroupID: 99,
	}).ToExtraPatch()
	store.putAccount(degradedAcc)
	// Account 43: inactive/unschedulable -> skipped.
	unschedAcc := makeOpenAIOAuthAccount(43, []int64{10}, "pro")
	unschedAcc.Schedulable = false
	store.putAccount(unschedAcc)

	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.GroupMappings = map[int64]int64{10: 99}
	cfg.ProbeConcurrency = 4

	exec := &fakeGPTProbeExecutor{
		handler: func(_ context.Context, _ *Account, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			ch := GenerateGPTDegradationChallenge(5)
			return &GPTDegradationProbeResponse{
				OutputText:      "FINAL_ANSWER: " + strconv.FormatInt(ch.ExpectedAnswer, 10),
				ReasoningTokens: 900,
				Model:           req.Model,
			}, nil
		},
	}

	var snapshotCounts map[string]int
	svc := NewGPTDegradationService(
		store, store, store, exec,
		func(context.Context) *GPTDegradationConfig { return cfg },
		WithGPTDegradationProxyRateLimit(1000, 100),
		WithGPTDegradationSeedFunc(func(int64) int64 { return 5 }),
	)
	svc.SetSnapshotHook(func(counts map[string]int) {
		snapshotCounts = counts
	})

	summary, err := svc.RunSweepOnce(context.Background())
	require.NoError(t, err)
	require.Equal(t, 3, summary.Candidates)
	require.Equal(t, 1, summary.Probed)
	require.Equal(t, 1, summary.Passed)
	require.Equal(t, 2, summary.Skipped)
	require.Equal(t, 1, exec.callsFor(41))
	require.Equal(t, 0, exec.callsFor(42))
	require.Equal(t, 0, exec.callsFor(43))

	// Already degraded account 42 stayed untouched in group 99.
	require.Equal(t, []int64{99}, store.getAccountSnapshot(42).GroupIDs)
	require.True(t, ParseGPTDegradationRecord(store.getAccountSnapshot(42).Extra).IsDegraded())

	// Low-cardinality snapshot metric reflects 1 degraded "team" account.
	require.Equal(t, map[string]int{"plus": 0, "team": 1, "pro": 0, "unknown": 0}, snapshotCounts)
}

func TestGPTDegradationService_ObservePassiveUsageTriggersRateLimitedProbe(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 99, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIUltrafast: true})
	acc := makeOpenAIOAuthAccount(51, []int64{10}, "plus")
	store.putAccount(acc)

	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.GroupMappings = map[int64]int64{10: 99}
	cfg.PassiveTriggerEnabled = true
	cfg.PassiveTriggerMinInputTokens = 2000
	cfg.PassiveTriggerStreak = 3
	cfg.MinReasoningTokens = 600
	cfg.PerAccountProbeCooldownMinutes = 30
	cfg.DegradeThreshold = 2

	var nowMu sync.Mutex
	curTime := time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		nowMu.Lock()
		defer nowMu.Unlock()
		return curTime
	}
	advanceTime := func(d time.Duration) {
		nowMu.Lock()
		curTime = curTime.Add(d)
		nowMu.Unlock()
	}

	probeDone := make(chan struct{}, 4)
	exec := &fakeGPTProbeExecutor{
		handler: func(_ context.Context, _ *Account, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			defer func() { probeDone <- struct{}{} }()
			ch := GenerateGPTDegradationChallenge(9)
			return &GPTDegradationProbeResponse{
				OutputText:      "FINAL_ANSWER: " + strconv.FormatInt(ch.ExpectedAnswer, 10),
				ReasoningTokens: 516, // truncated -> suspect on 1st passive probe, NOT migrated directly
				Model:           req.Model,
			}, nil
		},
	}

	svc := NewGPTDegradationService(
		store, store, store, exec,
		func(context.Context) *GPTDegradationConfig { return cfg },
		WithGPTDegradationProxyRateLimit(1000, 100),
		WithGPTDegradationNowFunc(getNow),
		WithGPTDegradationSeedFunc(func(int64) int64 { return 9 }),
	)
	defer svc.Stop()

	// Ignored: medium reasoning effort and small inputTokens (< 2000).
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "medium", 5000, 100)
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 1500, 100)
	require.Equal(t, 0, exec.callCount())

	// 2 low reasoning_tokens responses followed by 1 healthy response -> streak resets!
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 2500, 516)
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "xhigh", 3000, 0)
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 2500, 900) // healthy reset
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 2500, 516) // streak=1
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 2500, 516) // streak=2
	require.Equal(t, 0, exec.callCount())

	// 3rd consecutive truncated response triggers async confirmation probe!
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 2500, 516)
	select {
	case <-probeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for passive-triggered confirmation probe")
	}

	// Wait briefly for CheckAccount post-probe persistence to finish.
	require.Eventually(t, func() bool {
		rec := ParseGPTDegradationRecord(store.getAccountSnapshot(51).Extra)
		return rec != nil && rec.State == GPTDegradationStateSuspect && rec.ConsecutiveFailures == 1
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, 1, exec.callsFor(51))
	require.Equal(t, []int64{10}, store.getAccountSnapshot(51).GroupIDs, "passive trigger must never migrate directly")

	// Another 3 truncated responses within 30m cooldown must NOT trigger a probe.
	advanceTime(10 * time.Minute)
	for i := 0; i < 4; i++ {
		svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 2500, 516)
	}
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, 1, exec.callsFor(51))

	// Advance past cooldown -> next truncated response triggers 2nd confirmation probe -> confirmed degraded!
	advanceTime(25 * time.Minute)
	svc.ObservePassiveUsage(context.Background(), acc, "gpt-5.4", "high", 2500, 516)
	select {
	case <-probeDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post-cooldown passive confirmation probe")
	}

	require.Eventually(t, func() bool {
		snap := store.getAccountSnapshot(51)
		return slices.Equal(snap.GroupIDs, []int64{99}) && ParseGPTDegradationRecord(snap.Extra).IsDegraded()
	}, 2*time.Second, 10*time.Millisecond)
	require.Equal(t, 2, exec.callsFor(51))
}

func TestGPTDegradationService_StartStopBackgroundLoop(t *testing.T) {
	store := newFakeGPTDegradationStore()
	store.putGroup(&Group{ID: 10, Platform: PlatformOpenAI, Status: StatusActive})
	store.putGroup(&Group{ID: 99, Platform: PlatformOpenAI, Status: StatusActive, ForceOpenAIUltrafast: true})
	store.putAccount(makeOpenAIOAuthAccount(61, []int64{10}, "plus"))

	cfg := DefaultGPTDegradationConfig()
	cfg.Enabled = true
	cfg.GroupMappings = map[int64]int64{10: 99}

	probed := make(chan struct{}, 2)
	exec := &fakeGPTProbeExecutor{
		handler: func(_ context.Context, _ *Account, req GPTDegradationProbeRequest) (*GPTDegradationProbeResponse, error) {
			select {
			case probed <- struct{}{}:
			default:
			}
			ch := GenerateGPTDegradationChallenge(3)
			return &GPTDegradationProbeResponse{
				OutputText:      "FINAL_ANSWER: " + strconv.FormatInt(ch.ExpectedAnswer, 10),
				ReasoningTokens: 1000,
				Model:           req.Model,
			}, nil
		},
	}

	svc := NewGPTDegradationService(
		store, store, store, exec,
		func(context.Context) *GPTDegradationConfig { return cfg },
		WithGPTDegradationProxyRateLimit(1000, 100),
		WithGPTDegradationSeedFunc(func(int64) int64 { return 3 }),
		WithGPTDegradationLoopTick(10*time.Millisecond),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	svc.Start(ctx)
	svc.Start(ctx) // idempotent

	select {
	case <-probed:
	case <-time.After(2 * time.Second):
		t.Fatal("background loop did not trigger initial sweep")
	}

	svc.Stop()
	svc.Stop() // idempotent
}
