//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/stretchr/testify/require"
)

type stubGPTDegradationTokenGetter struct {
	token string
	err   error
	calls int
}

func (s *stubGPTDegradationTokenGetter) GetAccessToken(_ context.Context, _ *Account) (string, error) {
	s.calls++
	if s.err != nil {
		return "", s.err
	}
	return s.token, nil
}

type recordedDoWithTLSCall struct {
	req                *http.Request
	body               string
	proxyURL           string
	accountID          int64
	accountConcurrency int
	profile            *tlsfingerprint.Profile
}

type stubGPTDegradationHTTPUpstream struct {
	mu          sync.Mutex
	doCalls     int
	doWithCalls []recordedDoWithTLSCall
	respStatus  int
	respBody    string
	respHeader  http.Header
	returnErr   error
}

func (u *stubGPTDegradationHTTPUpstream) Do(_ *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.mu.Lock()
	u.doCalls++
	u.mu.Unlock()
	return nil, errors.New("unexpected Do call; probe must use DoWithTLS")
}

func (u *stubGPTDegradationHTTPUpstream) DoWithTLS(
	req *http.Request,
	proxyURL string,
	accountID int64,
	accountConcurrency int,
	profile *tlsfingerprint.Profile,
) (*http.Response, error) {
	var bodyBytes []byte
	if req.Body != nil {
		bodyBytes, _ = io.ReadAll(req.Body)
	}
	u.mu.Lock()
	u.doWithCalls = append(u.doWithCalls, recordedDoWithTLSCall{
		req:                req,
		body:               string(bodyBytes),
		proxyURL:           proxyURL,
		accountID:          accountID,
		accountConcurrency: accountConcurrency,
		profile:            profile,
	})
	status := u.respStatus
	if status == 0 {
		status = http.StatusOK
	}
	body := u.respBody
	hdr := u.respHeader.Clone()
	if hdr == nil {
		hdr = http.Header{"Content-Type": []string{"text/event-stream"}}
	}
	err := u.returnErr
	u.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return &http.Response{
		StatusCode: status,
		Header:     hdr,
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    req,
	}, nil
}

func TestGPTDegradationExecutor_SSEParsingAndDoWithTLSEgress(t *testing.T) {
	proxyID := int64(77)
	account := &Account{
		ID:          42,
		Name:        "oauth-plus-1",
		Platform:    PlatformOpenAI,
		Type:        AccountTypeOAuth,
		Status:      StatusActive,
		Schedulable: true,
		Concurrency: 5,
		ProxyID:     &proxyID,
		Proxy: &Proxy{
			ID:       proxyID,
			Protocol: "http",
			Host:     "10.0.0.5",
			Port:     8080,
		},
		Credentials: map[string]any{
			"chatgpt_account_id": "acct_12345",
			"plan_type":          "plus",
		},
	}

	sseStream := strings.Join([]string{
		"event: response.output_text.delta",
		`data: {"type":"response.output_text.delta","delta":"Step 1... "}`,
		"",
		"event: response.output_text.delta",
		`data: {"type":"response.output_text.delta","delta":"FINAL_ANSWER: 97"}`,
		"",
		"event: response.completed",
		`data: {"type":"response.completed","response":{"id":"resp_1","status":"completed","model":"gpt-5.4-2026-03-01","service_tier":"default","usage":{"input_tokens":2400,"output_tokens":980,"output_tokens_details":{"reasoning_tokens":840}}}}`,
		"",
		"data: [DONE]",
		"",
	}, "\n")

	tokenGetter := &stubGPTDegradationTokenGetter{token: "fresh-access-token"}
	upstream := &stubGPTDegradationHTTPUpstream{
		respStatus: http.StatusOK,
		respBody:   sseStream,
	}
	exec := newOpenAICodexDegradationProbeExecutorWithTokenGetter(tokenGetter, upstream, nil)

	resp, err := exec.ExecuteReasoningProbe(context.Background(), account, GPTDegradationProbeRequest{
		Model:           "gpt-5.4",
		ReasoningEffort: "high",
		Prompt:          "Solve the discrete logic problem.",
		Timeout:         15 * time.Second,
	})
	require.NoError(t, err)
	require.NotNil(t, resp)

	// Verify parsed SSE response fields
	require.Equal(t, "Step 1... FINAL_ANSWER: 97", resp.OutputText)
	require.Equal(t, 840, resp.ReasoningTokens)
	require.Equal(t, 2400, resp.InputTokens)
	require.Equal(t, 980, resp.OutputTokens)
	require.Equal(t, "gpt-5.4-2026-03-01", resp.Model)
	require.Equal(t, "default", resp.ServiceTier)
	require.GreaterOrEqual(t, resp.Duration, time.Duration(0))

	// Verify DoWithTLS called (never Do), with exact proxy URL and account metadata
	require.Equal(t, 0, upstream.doCalls)
	require.Len(t, upstream.doWithCalls, 1)
	call := upstream.doWithCalls[0]
	require.Equal(t, "http://10.0.0.5:8080", call.proxyURL)
	require.Equal(t, int64(42), call.accountID)
	require.Equal(t, 5, call.accountConcurrency)
	require.Equal(t, 1, tokenGetter.calls)

	// Verify URL, host, profile, and headers
	require.Equal(t, chatgptCodexURL, call.req.URL.String())
	require.Equal(t, "chatgpt.com", call.req.Host)
	require.Equal(t, HTTPUpstreamProfileOpenAI, HTTPUpstreamProfileFromContext(call.req.Context()))
	require.Equal(t, "Bearer fresh-access-token", call.req.Header.Get("Authorization"))
	require.Equal(t, "application/json", call.req.Header.Get("Content-Type"))
	require.Equal(t, "text/event-stream", call.req.Header.Get("Accept"))
	require.Equal(t, "responses=experimental", call.req.Header.Get("OpenAI-Beta"))
	require.Equal(t, "acct_12345", call.req.Header.Get("chatgpt-account-id"))
	require.NotEmpty(t, call.req.Header.Get("Originator"))
	require.NotEmpty(t, call.req.Header.Get("User-Agent"))

	// Verify Codex payload shape
	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(call.body), &payload))
	require.Equal(t, true, payload["stream"])
	require.Equal(t, false, payload["store"])
	require.Equal(t, openai.DefaultInstructions, payload["instructions"])
	require.Equal(t, normalizeOpenAIModelForUpstream(account, "gpt-5.4"), payload["model"])
	reasoning, ok := payload["reasoning"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "high", reasoning["effort"])
}

func TestGPTDegradationExecutor_CompletionTokensDetailsAndResponseDoneFallback(t *testing.T) {
	account := &Account{
		ID:       43,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Status:   StatusActive,
	}

	sseStream := strings.Join([]string{
		`data: {"type":"response.done","response":{"model":"gpt-5.4","output":[{"type":"message","content":[{"type":"output_text","text":"FINAL_ANSWER: 128"}]}],"usage":{"prompt_tokens":1500,"completion_tokens":720,"completion_tokens_details":{"reasoning_tokens":690}}}}`,
		"",
	}, "\n")

	exec := newOpenAICodexDegradationProbeExecutorWithTokenGetter(
		&stubGPTDegradationTokenGetter{token: "tok"},
		&stubGPTDegradationHTTPUpstream{respStatus: http.StatusOK, respBody: sseStream},
		nil,
	)

	resp, err := exec.ExecuteReasoningProbe(context.Background(), account, GPTDegradationProbeRequest{
		Model:           "gpt-5.4",
		ReasoningEffort: "xhigh",
		Prompt:          "compute",
	})
	require.NoError(t, err)
	require.Equal(t, "FINAL_ANSWER: 128", resp.OutputText)
	require.Equal(t, 690, resp.ReasoningTokens)
	require.Equal(t, 1500, resp.InputTokens)
	require.Equal(t, 720, resp.OutputTokens)
	require.Equal(t, "gpt-5.4", resp.Model)
}

func TestGPTDegradationExecutor_FailClosedWhenProxyIDWithoutProxy(t *testing.T) {
	proxyID := int64(99)
	account := &Account{
		ID:       44,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Status:   StatusActive,
		ProxyID:  &proxyID,
		Proxy:    nil, // missing preloaded proxy -> MUST fail closed!
	}

	tokenGetter := &stubGPTDegradationTokenGetter{token: "tok"}
	upstream := &stubGPTDegradationHTTPUpstream{respStatus: http.StatusOK}
	exec := newOpenAICodexDegradationProbeExecutorWithTokenGetter(tokenGetter, upstream, nil)

	resp, err := exec.ExecuteReasoningProbe(context.Background(), account, GPTDegradationProbeRequest{
		Model:           "gpt-5.4",
		ReasoningEffort: "high",
		Prompt:          "test",
	})
	require.Error(t, err)
	require.Nil(t, resp)
	require.Contains(t, err.Error(), "refusing direct egress")
	require.Empty(t, upstream.doWithCalls)
	require.Equal(t, 0, upstream.doCalls)
	require.Equal(t, 0, tokenGetter.calls)
}

func TestGPTDegradationExecutor_Non2xxAndStreamErrorReturnError(t *testing.T) {
	account := &Account{
		ID:       45,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Status:   StatusActive,
	}

	t.Run("HTTP 429 returns error so CheckAccount treats it as transient error", func(t *testing.T) {
		exec := newOpenAICodexDegradationProbeExecutorWithTokenGetter(
			&stubGPTDegradationTokenGetter{token: "tok"},
			&stubGPTDegradationHTTPUpstream{
				respStatus: http.StatusTooManyRequests,
				respBody:   `{"error":{"message":"rate limit exceeded"}}`,
			},
			nil,
		)
		resp, err := exec.ExecuteReasoningProbe(context.Background(), account, GPTDegradationProbeRequest{
			Model:           "gpt-5.4",
			ReasoningEffort: "high",
			Prompt:          "test",
		})
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "429")
	})

	t.Run("SSE error event returns error", func(t *testing.T) {
		exec := newOpenAICodexDegradationProbeExecutorWithTokenGetter(
			&stubGPTDegradationTokenGetter{token: "tok"},
			&stubGPTDegradationHTTPUpstream{
				respStatus: http.StatusOK,
				respBody:   "data: {\"type\":\"error\",\"error\":{\"message\":\"upstream overloaded\"}}\n\n",
			},
			nil,
		)
		resp, err := exec.ExecuteReasoningProbe(context.Background(), account, GPTDegradationProbeRequest{
			Model:           "gpt-5.4",
			ReasoningEffort: "high",
			Prompt:          "test",
		})
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "upstream overloaded")
	})

	t.Run("ineligible API key account rejected", func(t *testing.T) {
		apiKeyAcc := &Account{
			ID:       46,
			Platform: PlatformOpenAI,
			Type:     AccountTypeAPIKey,
			Status:   StatusActive,
		}
		exec := newOpenAICodexDegradationProbeExecutorWithTokenGetter(
			&stubGPTDegradationTokenGetter{token: "tok"},
			&stubGPTDegradationHTTPUpstream{},
			nil,
		)
		resp, err := exec.ExecuteReasoningProbe(context.Background(), apiKeyAcc, GPTDegradationProbeRequest{})
		require.ErrorIs(t, err, ErrGPTDegradationAccountIneligible)
		require.Nil(t, resp)
	})
}

func TestGPTDegradationExecutor_ReasoningEffortDefaultAndNoneOmitted(t *testing.T) {
	account := &Account{
		ID:       47,
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Status:   StatusActive,
	}

	for _, effort := range []string{"none", "default"} {
		t.Run("effort="+effort, func(t *testing.T) {
			upstream := &stubGPTDegradationHTTPUpstream{
				respStatus: http.StatusOK,
				respBody:   "data: {\"type\":\"response.completed\",\"response\":{\"model\":\"gpt-5.4\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"1 2 3\"}]}]}}\n\n",
			}
			exec := newOpenAICodexDegradationProbeExecutorWithTokenGetter(
				&stubGPTDegradationTokenGetter{token: "tok"},
				upstream,
				nil,
			)
			_, err := exec.ExecuteReasoningProbe(context.Background(), account, GPTDegradationProbeRequest{
				Model:           "gpt-5.4",
				ReasoningEffort: effort,
				Prompt:          "pick random numbers",
			})
			require.NoError(t, err)
			require.Len(t, upstream.doWithCalls, 1)

			var payload map[string]any
			require.NoError(t, json.Unmarshal([]byte(upstream.doWithCalls[0].body), &payload))
			_, hasReasoning := payload["reasoning"]
			require.False(t, hasReasoning)
		})
	}
}
