package service

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/openai"
	"github.com/Wei-Shaw/sub2api/internal/pkg/tlsfingerprint"
	"github.com/tidwall/gjson"
)

const (
	gptDegradationProbeMaxBodyBytes  = 8 * 1024 * 1024 // 8 MiB safety cap for SSE stream
	gptDegradationProbeErrSnippetLen = 512
)

type gptDegradationTokenGetter interface {
	GetAccessToken(ctx context.Context, account *Account) (string, error)
}

// OpenAICodexDegradationProbeExecutor executes reasoning degradation probes
// against ChatGPT OAuth accounts via the Codex Responses SSE endpoint using
// HTTPUpstream.DoWithTLS + per-account proxy + TLS fingerprint profile.
type OpenAICodexDegradationProbeExecutor struct {
	tokenGetter         gptDegradationTokenGetter
	httpUpstream        HTTPUpstream
	tlsFPProfileService *TLSFingerprintProfileService
}

// NewOpenAICodexDegradationProbeExecutor constructs the production Codex OAuth
// probe executor. Every outbound request is routed strictly through
// httpUpstream.DoWithTLS (never http.DefaultClient).
func NewOpenAICodexDegradationProbeExecutor(
	tokenProvider *OpenAITokenProvider,
	httpUpstream HTTPUpstream,
	tlsFPProfileService *TLSFingerprintProfileService,
) GPTDegradationProbeExecutor {
	var getter gptDegradationTokenGetter
	if tokenProvider != nil {
		getter = tokenProvider
	}
	return newOpenAICodexDegradationProbeExecutorWithTokenGetter(getter, httpUpstream, tlsFPProfileService)
}

func newOpenAICodexDegradationProbeExecutorWithTokenGetter(
	tokenGetter gptDegradationTokenGetter,
	httpUpstream HTTPUpstream,
	tlsFPProfileService *TLSFingerprintProfileService,
) *OpenAICodexDegradationProbeExecutor {
	return &OpenAICodexDegradationProbeExecutor{
		tokenGetter:         tokenGetter,
		httpUpstream:        httpUpstream,
		tlsFPProfileService: tlsFPProfileService,
	}
}

// ExecuteReasoningProbe sends a streaming reasoning probe to chatgptCodexURL
// using a refreshed OAuth token, Codex outbound headers, per-account proxy URL
// (fail-closed when ProxyID is set without a preloaded Proxy), and TLS profile.
func (e *OpenAICodexDegradationProbeExecutor) ExecuteReasoningProbe(
	ctx context.Context,
	account *Account,
	req GPTDegradationProbeRequest,
) (*GPTDegradationProbeResponse, error) {
	if e == nil || e.httpUpstream == nil || e.tokenGetter == nil {
		return nil, ErrGPTDegradationNotConfigured
	}
	if account == nil {
		return nil, errors.New("gpt degradation probe: account is nil")
	}
	if account.Platform != PlatformOpenAI || account.Type != AccountTypeOAuth || account.IsShadow() || account.IsOpenAIAgentIdentity() {
		return nil, ErrGPTDegradationAccountIneligible
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.Timeout)
		defer cancel()
	}

	// Fail closed: if the account is bound to a proxy ID, we MUST have a resolved
	// proxy URL and NEVER fall back to direct egress.
	proxyURL := ""
	if account.ProxyID != nil {
		if account.Proxy == nil {
			return nil, fmt.Errorf("gpt degradation probe: account %d has proxy_id %d without preloaded proxy (refusing direct egress)", account.ID, *account.ProxyID)
		}
		proxyURL = strings.TrimSpace(account.Proxy.URL())
		if proxyURL == "" {
			return nil, fmt.Errorf("gpt degradation probe: account %d proxy %d resolved empty url (refusing direct egress)", account.ID, *account.ProxyID)
		}
	}

	accessToken, err := e.tokenGetter.GetAccessToken(ctx, account)
	if err != nil {
		return nil, fmt.Errorf("gpt degradation probe: get access token for account %d: %w", account.ID, err)
	}
	accessToken = strings.TrimSpace(accessToken)
	if accessToken == "" {
		return nil, fmt.Errorf("gpt degradation probe: empty access token for account %d", account.ID)
	}

	requestedModel := strings.TrimSpace(req.Model)
	if requestedModel == "" {
		requestedModel = defaultGPTDegradationProbeModel
	}
	upstreamModel := normalizeOpenAIModelForUpstream(account, requestedModel)
	if strings.TrimSpace(upstreamModel) == "" {
		upstreamModel = requestedModel
	}

	effort := strings.ToLower(strings.TrimSpace(req.ReasoningEffort))
	if effort == "" {
		effort = defaultGPTDegradationReasoningEffort
	}

	payload := map[string]any{
		"model":        upstreamModel,
		"instructions": openai.DefaultInstructions,
		"input": []map[string]any{
			{
				"role": "user",
				"content": []map[string]any{
					{
						"type": "input_text",
						"text": req.Prompt,
					},
				},
			},
		},
		"stream": true,
		"store":  false,
	}
	if !strings.EqualFold(effort, "default") && !strings.EqualFold(effort, "none") {
		payload["reasoning"] = map[string]any{
			"effort": effort,
		}
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("gpt degradation probe: marshal payload: %w", err)
	}

	reqCtx := WithHTTPUpstreamProfile(ctx, HTTPUpstreamProfileOpenAI)
	reqCtx = WithEgressCaller(reqCtx, PlatformOpenAI, "gpt_degradation_probe")
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, chatgptCodexURL, bytes.NewReader(payloadBytes))
	if err != nil {
		return nil, fmt.Errorf("gpt degradation probe: create request: %w", err)
	}

	httpReq.Host = "chatgpt.com"
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "text/event-stream")
	httpReq.Header.Set("Authorization", "Bearer "+accessToken)
	httpReq.Header.Set("OpenAI-Beta", "responses=experimental")

	canonical := resolveCodexOutboundIdentity("")
	httpReq.Header.Set("Originator", canonical.originator)
	if customUA := strings.TrimSpace(account.GetOpenAIUserAgent()); customUA != "" {
		httpReq.Header.Set("User-Agent", customUA)
	} else {
		httpReq.Header.Set("User-Agent", canonical.userAgent)
	}

	setOpenAIChatGPTAccountHeaders(httpReq.Header, account)
	if fpIDs := resolveCodexFingerprintIDsFromRequest(account, nil); fpIDs != nil {
		applyCodexFingerprintHeaders(httpReq.Header, fpIDs)
	}
	enforceCodexIdentityHeadersWithUA(httpReq.Header, account.GetOpenAIUserAgent())
	account.ApplyHeaderOverrides(httpReq.Context(), httpReq.Header)

	var tlsProfile *tlsfingerprint.Profile
	if e.tlsFPProfileService != nil {
		tlsProfile = e.tlsFPProfileService.ResolveTLSProfile(account)
	}

	start := time.Now()
	resp, err := e.httpUpstream.DoWithTLS(httpReq, proxyURL, account.ID, account.Concurrency, tlsProfile)
	if err != nil {
		return nil, fmt.Errorf("gpt degradation probe: upstream request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		snippetBytes, _ := io.ReadAll(io.LimitReader(resp.Body, gptDegradationProbeErrSnippetLen))
		snippet := strings.TrimSpace(string(snippetBytes))
		if snippet == "" {
			snippet = http.StatusText(resp.StatusCode)
		}
		return nil, fmt.Errorf("gpt degradation probe: upstream status %d: %s", resp.StatusCode, snippet)
	}

	probeResp, err := parseOpenAICodexProbeStream(resp.Body, upstreamModel)
	if err != nil {
		return nil, err
	}
	probeResp.Duration = time.Since(start)
	return probeResp, nil
}

func parseOpenAICodexProbeStream(body io.Reader, fallbackModel string) (*GPTDegradationProbeResponse, error) {
	limited := io.LimitReader(body, gptDegradationProbeMaxBodyBytes)
	reader := bufio.NewReaderSize(limited, 64*1024)

	result := &GPTDegradationProbeResponse{
		Model: fallbackModel,
	}
	var (
		textBuf   strings.Builder
		sawEvent  bool
		rawBuffer bytes.Buffer
		sawSSE    bool
	)

	for {
		line, readErr := reader.ReadString('\n')
		if len(line) > 0 {
			trimmed := strings.TrimSpace(line)
			if trimmed != "" && !strings.HasPrefix(trimmed, ":") {
				if strings.HasPrefix(trimmed, "data:") {
					sawSSE = true
					data := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
					if data != "" && data != "[DONE]" {
						if err := consumeOpenAICodexProbeEvent(data, result, &textBuf); err != nil {
							return nil, err
						}
						sawEvent = true
					}
				} else if !sawSSE && !strings.HasPrefix(trimmed, "event:") && !strings.HasPrefix(trimmed, "id:") && !strings.HasPrefix(trimmed, "retry:") {
					rawBuffer.WriteString(line)
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return nil, fmt.Errorf("gpt degradation probe: read sse stream: %w", readErr)
		}
	}

	// Fallback for non-SSE JSON response if upstream returned a single JSON object.
	if !sawEvent && rawBuffer.Len() > 0 {
		raw := strings.TrimSpace(rawBuffer.String())
		if strings.HasPrefix(raw, "{") {
			if err := consumeOpenAICodexProbeEvent(raw, result, &textBuf); err != nil {
				return nil, err
			}
			sawEvent = true
		}
	}

	if !sawEvent {
		return nil, errors.New("gpt degradation probe: upstream returned empty SSE stream")
	}

	result.OutputText = textBuf.String()
	return result, nil
}

func consumeOpenAICodexProbeEvent(data string, result *GPTDegradationProbeResponse, textBuf *strings.Builder) error {
	if !gjson.Valid(data) {
		return nil
	}
	parsed := gjson.Parse(data)
	eventType := strings.TrimSpace(parsed.Get("type").String())

	switch eventType {
	case "error":
		msg := strings.TrimSpace(parsed.Get("error.message").String())
		if msg == "" {
			msg = strings.TrimSpace(parsed.Get("message").String())
		}
		if msg == "" {
			msg = "upstream sse error event"
		}
		return fmt.Errorf("gpt degradation probe: %s", msg)
	case "response.failed":
		msg := strings.TrimSpace(parsed.Get("response.error.message").String())
		if msg == "" {
			msg = "upstream response.failed event"
		}
		return fmt.Errorf("gpt degradation probe: %s", msg)
	case "response.output_text.delta":
		if delta := parsed.Get("delta").String(); delta != "" {
			textBuf.WriteString(delta)
		}
		return nil
	case "response.output_text.done":
		if textBuf.Len() == 0 {
			if text := parsed.Get("text").String(); text != "" {
				textBuf.WriteString(text)
			}
		}
		return nil
	}

	// Terminal or response-bearing events: response.completed, response.done,
	// or a direct JSON response payload.
	respObj := parsed.Get("response")
	if !respObj.Exists() {
		if eventType == "response.completed" || eventType == "response.done" || parsed.Get("usage").Exists() || parsed.Get("output").Exists() {
			respObj = parsed
		} else {
			return nil
		}
	}

	if strings.EqualFold(strings.TrimSpace(respObj.Get("status").String()), "failed") {
		msg := strings.TrimSpace(respObj.Get("error.message").String())
		if msg == "" {
			msg = "upstream response status failed"
		}
		return fmt.Errorf("gpt degradation probe: %s", msg)
	}

	if m := strings.TrimSpace(respObj.Get("model").String()); m != "" {
		result.Model = m
	}
	if tier := strings.TrimSpace(respObj.Get("service_tier").String()); tier != "" {
		result.ServiceTier = tier
	}

	if textBuf.Len() == 0 {
		if output := respObj.Get("output"); output.IsArray() {
			output.ForEach(func(_, item gjson.Result) bool {
				if item.Get("type").String() != "message" {
					return true
				}
				if content := item.Get("content"); content.IsArray() {
					content.ForEach(func(_, part gjson.Result) bool {
						partType := part.Get("type").String()
						if partType == "output_text" || partType == "text" {
							if txt := part.Get("text").String(); txt != "" {
								textBuf.WriteString(txt)
							}
						}
						return true
					})
				}
				return true
			})
		}
	}

	if usageObj := respObj.Get("usage"); usageObj.Exists() && usageObj.IsObject() {
		inputTokens := usageObj.Get("input_tokens").Int()
		if inputTokens == 0 {
			inputTokens = usageObj.Get("prompt_tokens").Int()
		}
		outputTokens := usageObj.Get("output_tokens").Int()
		if outputTokens == 0 {
			outputTokens = usageObj.Get("completion_tokens").Int()
		}
		reasoningTokens := max(firstPositiveGJSONInt(
			usageObj.Get("output_tokens_details.reasoning_tokens"),
			usageObj.Get("completion_tokens_details.reasoning_tokens"),
		), 0)

		if inputTokens > 0 {
			result.InputTokens = int(inputTokens)
		}
		if outputTokens > 0 {
			result.OutputTokens = int(outputTokens)
		}
		if reasoningTokens > 0 {
			result.ReasoningTokens = reasoningTokens
		}
	}

	return nil
}
