package service

import (
	"fmt"
	"math/rand/v2"
	"regexp"
	"strconv"
	"strings"

	"golang.org/x/text/unicode/norm"
)

const (
	// GPTDegradationChallengeFamilyCandyPairing identifies the community-proven
	// candy-pairing benchmark challenge.
	GPTDegradationChallengeFamilyCandyPairing = "candy_pairing"
	// GPTDegradationChallengeFamilyBank identifies custom challenge bank items.
	GPTDegradationChallengeFamilyBank = "challenge_bank"
	// GPTDegradationChallengeFamilyPigeonhole identifies the worst-case
	// multi-constraint inventory draw challenge family.
	GPTDegradationChallengeFamilyPigeonhole = "pigeonhole_inventory"
	// GPTDegradationChallengeFamilyLedger identifies the conditional multi-step
	// stateful register execution challenge family.
	GPTDegradationChallengeFamilyLedger = "stateful_ledger"
	// GPTDegradationChallengeFamilySchedule identifies the weighted DAG
	// critical-path scheduling challenge family.
	GPTDegradationChallengeFamilySchedule = "dag_critical_path"

	gptDegradationSystemPrompt = "You are solving an exact discrete mathematics and deterministic logic problem. Verify every step carefully before answering. End your response with a final line in the exact format: FINAL_ANSWER: <integer>"

	candyPairingPrompt = `不使用任何外部工具回答以下问题：

在一个黑色的袋子里放有三种口味的糖果，每种糖果有两种不同的形状（圆形和五角星形，不同的形状靠手感可以分辨）。现已知不同口味的糖和不同形状的数量统计如下表。参赛者需要在活动前决定摸出的糖果数目，那么，最少取出多少个糖果才能保证手中同时拥有不同形状的苹果味和桃子味的糖？（同时手中有圆形苹果味匹配五角星桃子味糖果，或者有圆形桃子味匹配五角星苹果味糖果都满足要求）

        苹果味  桃子味  西瓜味
圆形       7      9      8
五角星形   7      6      4`
)

// GPTDegradationChallenge holds a selected or generated reasoning task together
// with its expected answer and matching rule.
type GPTDegradationChallenge struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	Seed           int64  `json:"seed"`
	Family         string `json:"family"`
	SystemPrompt   string `json:"system_prompt,omitempty"`
	Prompt         string `json:"prompt"`
	ExpectedAnswer string `json:"expected_answer"`
	MatchMode      string `json:"match_mode"`
}

var (
	finalAnswerMarkerRE = regexp.MustCompile(`(?i)FINAL_ANSWER\s*[:=]\s*[*_\x60\s]*(-?\d+)`)
	standaloneIntRE     = regexp.MustCompile(`(?:^|[^0-9A-Za-z_])(-?\d+)(?:[^0-9A-Za-z_]|$)`)
	codeFenceWrapRE     = regexp.MustCompile("(?s)^```[^\\n]*\\n?(.*?)\\n?```$")
	boldAsteriskRE      = regexp.MustCompile(`\*\*([^\n]+?)\*\*`)
	boldUnderscoreRE    = regexp.MustCompile(`__([^\n]+?)__`)
	strikeTildeRE       = regexp.MustCompile(`~~([^\n]+?)~~`)
	inlineCodeRE        = regexp.MustCompile("`+([^`\n]+?)`+")
	singleAsteriskRE    = regexp.MustCompile(`(^|[^\w*])\*([^*\s][^*]*?)\*([^\w*]|$)`)
)

// DefaultCandyPairingChallenge returns the community-verified candy-pairing
// reasoning benchmark (expected answer: "21", standalone integer matching).
func DefaultCandyPairingChallenge() GPTDegradationChallengeItem {
	return GPTDegradationChallengeItem{
		ID:             GPTDegradationChallengeFamilyCandyPairing,
		Name:           "糖果配对推理题",
		Prompt:         candyPairingPrompt,
		ExpectedAnswer: "21",
		MatchMode:      GPTDegradationMatchModeStandaloneInt,
		Enabled:        true,
	}
}

// DefaultGPTDegradationChallenges returns the default challenge bank containing
// the proven candy-pairing benchmark.
func DefaultGPTDegradationChallenges() []GPTDegradationChallengeItem {
	return []GPTDegradationChallengeItem{
		DefaultCandyPairingChallenge(),
	}
}

// SelectGPTDegradationChallenge chooses the next challenge from cfg:
//   - "bank" (default): round-robins across enabled cfg.Challenges (falling back
//     to DefaultCandyPairingChallenge when empty).
//   - "randomized": delegates to GenerateGPTDegradationChallenge(seq).
func SelectGPTDegradationChallenge(cfg *GPTDegradationConfig, seq int64) GPTDegradationChallenge {
	if cfg != nil && strings.EqualFold(strings.TrimSpace(cfg.ChallengeMode), GPTDegradationChallengeModeRandomized) {
		return GenerateGPTDegradationChallenge(seq)
	}

	var enabled []GPTDegradationChallengeItem
	if cfg != nil {
		for _, item := range cfg.Challenges {
			if item.Enabled && strings.TrimSpace(item.Prompt) != "" && strings.TrimSpace(item.ExpectedAnswer) != "" {
				enabled = append(enabled, item)
			}
		}
	}
	if len(enabled) == 0 {
		enabled = DefaultGPTDegradationChallenges()
	}

	idx := int(seq % int64(len(enabled)))
	if idx < 0 {
		idx += len(enabled)
	}
	item := enabled[idx]

	id := strings.TrimSpace(item.ID)
	if id == "" {
		id = fmt.Sprintf("challenge_%d", idx+1)
	}
	name := strings.TrimSpace(item.Name)
	if name == "" {
		name = id
	}
	family := GPTDegradationChallengeFamilyBank
	if id == GPTDegradationChallengeFamilyCandyPairing {
		family = GPTDegradationChallengeFamilyCandyPairing
	}
	matchMode := strings.ToLower(strings.TrimSpace(item.MatchMode))
	if matchMode == "" {
		matchMode = GPTDegradationMatchModeStandaloneInt
	}

	return GPTDegradationChallenge{
		ID:             id,
		Name:           name,
		Seed:           seq,
		Family:         family,
		Prompt:         item.Prompt,
		ExpectedAnswer: strings.TrimSpace(item.ExpectedAnswer),
		MatchMode:      matchMode,
	}
}

// GenerateGPTDegradationChallenge produces an original, parameterized multi-step
// reasoning challenge from seed. The family rotates deterministically across 3
// mathematically distinct templates so answers cannot be memorized across probes.
func GenerateGPTDegradationChallenge(seed int64) GPTDegradationChallenge {
	u := uint64(seed)
	// Mix seed bits deterministically via splitmix64-style constants so adjacent
	// seeds (e.g. timestamps or counters) spread evenly across families & params.
	s1 := mixSeed64(u ^ 0x9e3779b97f4a7c15)
	s2 := mixSeed64(s1 ^ 0xbf58476d1ce4e5b9)
	rng := rand.New(rand.NewPCG(s1, s2))

	familyIdx := int(u % 3)
	switch familyIdx {
	case 0:
		return generatePigeonholeInventoryChallenge(seed, rng)
	case 1:
		return generateStatefulLedgerChallenge(seed, rng)
	default:
		return generateDAGCriticalPathChallenge(seed, rng)
	}
}

func mixSeed64(z uint64) uint64 {
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// generatePigeonholeInventoryChallenge constructs a worst-case blind-draw
// problem with 4 labeled part types plus unlabeled blanks and 3 simultaneous
// guarantee constraints.
//
// Theorem: For a conjunction of conditions C1 AND C2 AND C3, the minimum number
// of draws needed to guarantee all three hold simultaneously is
// 1 + max(F1, F2, F3), where Fk is the maximum number of draws an adversary can
// produce while violating Ck.
func generatePigeonholeInventoryChallenge(seed int64, rng *rand.Rand) GPTDegradationChallenge {
	qA := 16 + rng.IntN(15)    // 16..30
	qB := 16 + rng.IntN(15)    // 16..30
	qC := 16 + rng.IntN(15)    // 16..30
	qD := 16 + rng.IntN(15)    // 16..30
	blanks := 5 + rng.IntN(10) // 5..14

	minAB := min(qA, qB)
	minAll := min(minAB, min(qC, qD))

	// Condition 1: at least rEach of BOTH Type A and Type B.
	rEach := 4 + rng.IntN(minAB-6) // 4 .. minAB-3
	// Condition 2: at least rPair combined from {Type C, Type D}.
	rPair := 10 + rng.IntN((qC+qD)-13) // 10 .. qC+qD-4
	// Condition 3: at least rSingle of at least one labeled type among {A, B, C, D}.
	// Keep rSingle <= minAll so adversary can always take (rSingle - 1) of each type.
	lowSingle := max(8, minAll-5)
	rSingle := lowSingle + rng.IntN(minAll-lowSingle+1)

	total := qA + qB + qC + qD + blanks
	failC1 := total - minAB + (rEach - 1)
	failC2 := total - (qC + qD) + (rPair - 1)
	failC3 := blanks + 4*(rSingle-1)

	worstFail := max(failC1, max(failC2, failC3))
	answer := int64(worstFail + 1)

	prompt := fmt.Sprintf(
		"A sealed supply crate contains exactly %d items:\n"+
			"- %d labeled Type A\n"+
			"- %d labeled Type B\n"+
			"- %d labeled Type C\n"+
			"- %d labeled Type D\n"+
			"- %d unlabeled blank spacers (which do not belong to any labeled type)\n\n"+
			"You draw items blindly one at a time without replacement.\n"+
			"What is the MINIMUM number of draws required to GUARANTEE that ALL THREE of the following conditions hold simultaneously?\n"+
			"1. You have drawn at least %d items of Type A AND at least %d items of Type B.\n"+
			"2. You have drawn at least %d items from {Type C, Type D} combined.\n"+
			"3. There is at least one labeled type (among A, B, C, or D) from which you have drawn at least %d items.\n\n"+
			"Show your reasoning briefly, and end with a single line:\n"+
			"FINAL_ANSWER: <integer>",
		total, qA, qB, qC, qD, blanks,
		rEach, rEach, rPair, rSingle,
	)

	return GPTDegradationChallenge{
		ID:             GPTDegradationChallengeFamilyPigeonhole,
		Name:           GPTDegradationChallengeFamilyPigeonhole,
		Seed:           seed,
		Family:         GPTDegradationChallengeFamilyPigeonhole,
		SystemPrompt:   gptDegradationSystemPrompt,
		Prompt:         prompt,
		ExpectedAnswer: strconv.FormatInt(answer, 10),
		MatchMode:      GPTDegradationMatchModeStandaloneInt,
	}
}

// generateStatefulLedgerChallenge constructs a 6-step deterministic conditional
// register execution problem over three non-negative integer registers (X, Y, Z).
// All division and modulo operands are guaranteed non-negative so floor and
// truncated integer arithmetic agree identically.
func generateStatefulLedgerChallenge(seed int64, rng *rand.Rand) GPTDegradationChallenge {
	x0 := 15 + rng.IntN(35) // 15..49
	y0 := 15 + rng.IntN(35) // 15..49
	z0 := 15 + rng.IntN(35) // 15..49

	c1 := 3 + rng.IntN(9) // 3..11
	d1 := 4 + rng.IntN(9) // 4..12
	m2 := 7 + rng.IntN(6) // 7..12
	t2 := 3 + rng.IntN(m2-4)
	c2 := 5 + rng.IntN(11) // 5..15
	d2 := 6 + rng.IntN(11) // 6..16
	c3 := 4 + rng.IntN(10) // 4..13
	m4 := 6 + rng.IntN(7)  // 6..12
	k4 := 2 + rng.IntN(4)  // 2..5
	c4 := 7 + rng.IntN(12) // 7..18
	m5 := 5 + rng.IntN(7)  // 5..11
	c5 := 9 + rng.IntN(13) // 9..21
	d5 := 8 + rng.IntN(13) // 8..20
	wX := 2 + rng.IntN(3)  // 2..4
	wY := 2 + rng.IntN(3)  // 2..4
	wZ := 1 + rng.IntN(3)  // 1..3

	// Simulate exact execution.
	x, y, z := x0, y0, z0

	// Step 1
	if (x+y)%2 == 0 {
		x = x + z + c1
		y = y + d1
	} else {
		x = x + d1
		z = z + y + c1
	}

	// Step 2
	r2 := (2*x + y) % m2
	if r2 >= t2 {
		y = y + r2 + c2
	} else {
		z = z + r2 + d2
	}

	// Step 3 (non-negative integer floor division)
	if x > z {
		z = z + (x-z)/2
		x = x + c3
	} else {
		x = x + (z-x)/2
		z = z + c3
	}

	// Step 4
	s4 := (x + y + z) % m4
	x = x + s4*k4
	y = y + c4

	// Step 5
	if y >= x {
		x, y = y, x
		z = z + c5
	} else {
		y = y + (x-y)%m5
		z = z + d5
	}

	// Step 6: weighted checksum
	answer := int64(wX*x + wY*y + wZ*z)

	prompt := fmt.Sprintf(
		"Execute the following 6-step deterministic procedure on three integer registers initialized to X = %d, Y = %d, Z = %d.\n"+
			"Apply each step strictly in order using the updated values from previous steps. All division uses floor integer division (discarding any remainder).\n\n"+
			"Step 1: If (X + Y) is even, set X = X + Z + %d and Y = Y + %d. Otherwise, set X = X + %d and Z = Z + Y + %d.\n"+
			"Step 2: Let r = (2*X + Y) mod %d. If r >= %d, set Y = Y + r + %d. Otherwise, set Z = Z + r + %d.\n"+
			"Step 3: If X > Z, set Z = Z + floor((X - Z) / 2) and then set X = X + %d. Otherwise, set X = X + floor((Z - X) / 2) and then set Z = Z + %d.\n"+
			"Step 4: Let s = (X + Y + Z) mod %d. Set X = X + s * %d and Y = Y + %d.\n"+
			"Step 5: If Y >= X, swap the values of X and Y, and then set Z = Z + %d. Otherwise, set Y = Y + ((X - Y) mod %d) and set Z = Z + %d.\n"+
			"Step 6: Compute the final checksum: %d*X + %d*Y + %d*Z.\n\n"+
			"What is the exact integer value of the final checksum? End with a single line:\n"+
			"FINAL_ANSWER: <integer>",
		x0, y0, z0,
		c1, d1, d1, c1,
		m2, t2, c2, d2,
		c3, c3,
		m4, k4, c4,
		c5, m5, d5,
		wX, wY, wZ,
	)

	return GPTDegradationChallenge{
		ID:             GPTDegradationChallengeFamilyLedger,
		Name:           GPTDegradationChallengeFamilyLedger,
		Seed:           seed,
		Family:         GPTDegradationChallengeFamilyLedger,
		SystemPrompt:   gptDegradationSystemPrompt,
		Prompt:         prompt,
		ExpectedAnswer: strconv.FormatInt(answer, 10),
		MatchMode:      GPTDegradationMatchModeStandaloneInt,
	}
}

// generateDAGCriticalPathChallenge constructs a 7-task weighted DAG scheduling
// problem with release time, edge handoff lags, and a conditional duration
// reduction rule.
func generateDAGCriticalPathChallenge(seed int64, rng *rand.Rand) GPTDegradationChallenge {
	dur := [8]int{
		0,
		4 + rng.IntN(12), // T1: 4..15
		4 + rng.IntN(12), // T2: 4..15
		5 + rng.IntN(13), // T3: 5..17
		5 + rng.IntN(13), // T4: 5..17
		6 + rng.IntN(14), // T5: 6..19
		8 + rng.IntN(13), // T6: 8..20 (always >= 8 so bonus <= 5 keeps dur >= 3)
		5 + rng.IntN(12), // T7: 5..16
	}
	r2 := 2 + rng.IntN(7)    // T2 release time: 2..8
	lag13 := 2 + rng.IntN(6) // 2..7
	lag24 := 1 + rng.IntN(6) // 1..6
	lag35 := 2 + rng.IntN(7) // 2..8
	lag26 := 4 + rng.IntN(8) // 4..11
	lag46 := 1 + rng.IntN(6) // 1..6
	lag67 := 2 + rng.IntN(7) // 2..8
	lag37 := 5 + rng.IntN(9) // 5..13

	start1 := 0
	finish1 := start1 + dur[1]

	start2 := r2
	finish2 := start2 + dur[2]

	start3 := max(finish1+lag13, finish2)
	finish3 := start3 + dur[3]

	start4 := max(finish1, finish2+lag24)
	finish4 := start4 + dur[4]

	// Place cutoff near finish4 (+/- 3) so the conditional branch cannot be guessed.
	offset := rng.IntN(7) - 3 // -3..+3
	cutoff := max(1, finish4+offset)
	bonus := 2 + rng.IntN(4) // 2..5

	dur6Eff := dur[6]
	if finish4 <= cutoff {
		dur6Eff -= bonus
	}

	start5 := max(finish3+lag35, finish4)
	finish5 := start5 + dur[5]

	start6 := max(finish2+lag26, finish4+lag46)
	finish6 := start6 + dur6Eff

	start7 := max(finish5, max(finish6+lag67, finish3+lag37))
	finish7 := start7 + dur[7]

	answer := int64(finish7)

	prompt := fmt.Sprintf(
		"A build pipeline has 7 tasks (T1 through T7) with unlimited parallel workers. "+
			"Each task starts as early as all its prerequisites, handoff lags, and release times allow, and runs without interruption.\n\n"+
			"Task specifications:\n"+
			"- T1: duration %d, no prerequisites, can start at time 0.\n"+
			"- T2: duration %d, no prerequisites, cannot start before time %d.\n"+
			"- T3: duration %d, requires T1 to finish plus a %d-unit handoff lag, AND requires T2 to finish (0 lag).\n"+
			"- T4: duration %d, requires T1 to finish (0 lag), AND requires T2 to finish plus a %d-unit handoff lag.\n"+
			"- T5: duration %d, requires T3 to finish plus a %d-unit handoff lag, AND requires T4 to finish (0 lag).\n"+
			"- T6: base duration %d, requires T2 to finish plus a %d-unit handoff lag, AND requires T4 to finish plus a %d-unit handoff lag.\n"+
			"  Conditional rule for T6: If T4 finishes at or before time %d, T6's duration is reduced by %d units; otherwise T6 takes its full base duration.\n"+
			"- T7: duration %d, requires T5 to finish (0 lag), T6 to finish plus a %d-unit handoff lag, AND T3 to finish plus a %d-unit handoff lag.\n\n"+
			"What is the EARLIEST possible completion time of T7 (and thus the entire pipeline)? End with a single line:\n"+
			"FINAL_ANSWER: <integer>",
		dur[1],
		dur[2], r2,
		dur[3], lag13,
		dur[4], lag24,
		dur[5], lag35,
		dur[6], lag26, lag46,
		cutoff, bonus,
		dur[7], lag67, lag37,
	)

	return GPTDegradationChallenge{
		ID:             GPTDegradationChallengeFamilySchedule,
		Name:           GPTDegradationChallengeFamilySchedule,
		Seed:           seed,
		Family:         GPTDegradationChallengeFamilySchedule,
		SystemPrompt:   gptDegradationSystemPrompt,
		Prompt:         prompt,
		ExpectedAnswer: strconv.FormatInt(answer, 10),
		MatchMode:      GPTDegradationMatchModeStandaloneInt,
	}
}

// EvaluateGPTDegradationProbe scores a probe response against the expected
// challenge answer, match mode, and optional minimum reasoning token budget.
//
// Evaluation priority:
//  1. Nil response -> outcome "error"
//  2. Answer mismatch or unparseable answer -> outcome "fail_answer"
//  3. minReasoningTokens > 0 && ReasoningTokens < minReasoningTokens -> outcome "fail_reasoning_truncated"
//  4. Otherwise -> outcome "pass"
func EvaluateGPTDegradationProbe(
	challenge GPTDegradationChallenge,
	resp *GPTDegradationProbeResponse,
	minReasoningTokens int,
) (outcome GPTDegradationProbeOutcome, answerMatched bool, reason string) {
	if resp == nil {
		return GPTDegradationProbeOutcomeError, false, "empty probe response"
	}

	normalized := normalizeProbeResponseText(resp.OutputText)
	matched, matchReason := matchProbeAnswer(challenge, normalized)
	if !matched {
		return GPTDegradationProbeOutcomeFailAnswer, false, matchReason
	}

	if minReasoningTokens > 0 && resp.ReasoningTokens < minReasoningTokens {
		return GPTDegradationProbeOutcomeFailReasoningTruncated, true, fmt.Sprintf(
			"reasoning tokens truncated: got %d < min %d (answer matched %q)",
			resp.ReasoningTokens, minReasoningTokens, challenge.ExpectedAnswer,
		)
	}

	return GPTDegradationProbeOutcomePass, true, ""
}

func normalizeProbeResponseText(text string) string {
	normalized := norm.NFKC.String(text)
	normalized = strings.ReplaceAll(normalized, "\r\n", "\n")
	normalized = strings.ReplaceAll(normalized, "\r", "\n")
	normalized = strings.TrimSpace(normalized)
	if normalized == "" {
		return ""
	}

	if m := codeFenceWrapRE.FindStringSubmatch(normalized); len(m) >= 2 {
		normalized = strings.TrimSpace(m[1])
	}

	// Strip common inline Markdown emphasis / backticks so "**21**" or "`21`"
	// normalizes cleanly while preserving surrounding punctuation/spacing.
	for i := 0; i < 3; i++ {
		next := boldAsteriskRE.ReplaceAllString(normalized, "$1")
		next = boldUnderscoreRE.ReplaceAllString(next, "$1")
		next = strikeTildeRE.ReplaceAllString(next, "$1")
		next = inlineCodeRE.ReplaceAllString(next, "$1")
		next = singleAsteriskRE.ReplaceAllString(next, "$1$2$3")
		if next == normalized {
			break
		}
		normalized = next
	}
	return strings.TrimSpace(normalized)
}

func matchProbeAnswer(challenge GPTDegradationChallenge, normalized string) (bool, string) {
	expected := strings.TrimSpace(norm.NFKC.String(challenge.ExpectedAnswer))
	if normalized == "" {
		return false, fmt.Sprintf("empty response (expected %q)", expected)
	}

	mode := strings.ToLower(strings.TrimSpace(challenge.MatchMode))
	if mode == "" {
		mode = GPTDegradationMatchModeStandaloneInt
	}

	switch mode {
	case GPTDegradationMatchModeExact:
		if normalized == expected {
			return true, ""
		}
		return false, fmt.Sprintf("answer mismatch: exact match failed (expected %q)", expected)

	case GPTDegradationMatchModeContains:
		if expected != "" && strings.Contains(normalized, expected) {
			return true, ""
		}
		return false, fmt.Sprintf("answer mismatch: expected substring %q not found", expected)

	case GPTDegradationMatchModeRegex:
		re, err := regexp.Compile(expected)
		if err != nil {
			return false, fmt.Sprintf("invalid regex expected answer %q: %v", expected, err)
		}
		if re.MatchString(normalized) {
			return true, ""
		}
		return false, fmt.Sprintf("answer mismatch: regex %q did not match", expected)

	default: // GPTDegradationMatchModeStandaloneInt
		// Priority 1: If explicit FINAL_ANSWER marker(s) are present, validate the last marker.
		if matches := finalAnswerMarkerRE.FindAllStringSubmatch(normalized, -1); len(matches) > 0 {
			last := matches[len(matches)-1]
			if len(last) >= 2 {
				if strings.TrimSpace(last[1]) == expected {
					return true, ""
				}
				return false, fmt.Sprintf("answer mismatch: got %q, expected %q", strings.TrimSpace(last[1]), expected)
			}
		}

		// Priority 2: If an entire final non-empty line contains two candidate integers
		// without a FINAL_ANSWER marker and does not appear to be natural prose, avoid
		// ambiguity when randomized integer prompts expect a single final value.
		if expectedInt, err := strconv.ParseInt(expected, 10, 64); err == nil &&
			(challenge.Family == GPTDegradationChallengeFamilyPigeonhole ||
				challenge.Family == GPTDegradationChallengeFamilyLedger ||
				challenge.Family == GPTDegradationChallengeFamilySchedule) {
			got, ok := extractProbeFinalInteger(normalized)
			if !ok {
				return false, fmt.Sprintf("unable to parse integer answer (expected %d)", expectedInt)
			}
			if got != expectedInt {
				return false, fmt.Sprintf("answer mismatch: got %d, expected %d", got, expectedInt)
			}
			return true, ""
		}

		// Priority 3: Standalone token matching (matching (?<!\d)<expected>(?!\d)
		// without Go regexp lookbehind), so "21" matches "**21**" or "答：21。"
		// but never matches "121" or "210".
		pattern := regexp.MustCompile(`(?:^|[^0-9])` + regexp.QuoteMeta(expected) + `(?:[^0-9]|$)`)
		if pattern.MatchString(normalized) {
			return true, ""
		}
		return false, fmt.Sprintf("answer mismatch: standalone %q not found", expected)
	}
}

func extractProbeFinalInteger(text string) (int64, bool) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" {
		return 0, false
	}

	// Priority 1: Explicit FINAL_ANSWER marker (use last occurrence in case the
	// model quotes the format instruction earlier in its explanation).
	if matches := finalAnswerMarkerRE.FindAllStringSubmatch(trimmed, -1); len(matches) > 0 {
		last := matches[len(matches)-1]
		if len(last) >= 2 {
			if v, err := strconv.ParseInt(last[1], 10, 64); err == nil {
				return v, true
			}
		}
	}

	// Priority 2: Fallback to a single standalone integer on the final non-empty line.
	lines := strings.Split(trimmed, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		if line == "" {
			continue
		}
		matches := standaloneIntRE.FindAllStringSubmatch(line, -1)
		if len(matches) == 1 && len(matches[0]) >= 2 {
			if v, err := strconv.ParseInt(matches[0][1], 10, 64); err == nil {
				return v, true
			}
		}
		break
	}

	return 0, false
}
