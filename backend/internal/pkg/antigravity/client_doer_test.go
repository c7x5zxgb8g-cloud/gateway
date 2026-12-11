//go:build unit

package antigravity

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
)

type recordingDoer struct {
	mu      sync.Mutex
	reqs    []*http.Request
	bodies  []string
	handler func(req *http.Request) (*http.Response, error)
}

func (d *recordingDoer) Do(req *http.Request) (*http.Response, error) {
	var body string
	if req.Body != nil {
		b, _ := io.ReadAll(req.Body)
		body = string(b)
	}
	d.mu.Lock()
	d.reqs = append(d.reqs, req)
	d.bodies = append(d.bodies, body)
	d.mu.Unlock()
	return d.handler(req)
}

func jsonResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestNewClientWithDoer_DoesNotCreateStandaloneHTTPClient(t *testing.T) {
	doer := RequestDoerFunc(func(req *http.Request) (*http.Response, error) {
		return jsonResponse(http.StatusOK, `{}`), nil
	})

	client := NewClientWithDoer(doer)
	if client == nil {
		t.Fatal("NewClientWithDoer returned nil")
	}
	if client.httpClient != nil {
		t.Fatal("NewClientWithDoer must not allocate a standalone *http.Client")
	}
	if client.doer == nil {
		t.Fatal("NewClientWithDoer must retain injected RequestDoer")
	}
}

func TestNewClientWithDoer_RoutesOAuthRequestsThroughDoer(t *testing.T) {
	oldSecret := defaultClientSecret
	defaultClientSecret = "test-secret"
	t.Cleanup(func() { defaultClientSecret = oldSecret })

	doer := &recordingDoer{
		handler: func(req *http.Request) (*http.Response, error) {
			switch req.URL.String() {
			case TokenURL:
				return jsonResponse(http.StatusOK, `{"access_token":"tok-1","expires_in":3600,"token_type":"Bearer","refresh_token":"ref-1"}`), nil
			case UserInfoURL:
				return jsonResponse(http.StatusOK, `{"email":"user@example.com","name":"Test User"}`), nil
			default:
				return jsonResponse(http.StatusNotFound, `{"error":"unexpected url"}`), nil
			}
		},
	}

	client := NewClientWithDoer(doer)
	if client.httpClient != nil {
		t.Fatal("expected nil httpClient")
	}

	ctx := context.Background()

	tok, err := client.ExchangeCode(ctx, "auth-code", "pkce-verifier")
	if err != nil {
		t.Fatalf("ExchangeCode failed: %v", err)
	}
	if tok.AccessToken != "tok-1" || tok.RefreshToken != "ref-1" {
		t.Fatalf("unexpected token response: %+v", tok)
	}

	refreshed, err := client.RefreshToken(ctx, "ref-1")
	if err != nil {
		t.Fatalf("RefreshToken failed: %v", err)
	}
	if refreshed.AccessToken != "tok-1" {
		t.Fatalf("unexpected refreshed token: %+v", refreshed)
	}

	userInfo, err := client.GetUserInfo(ctx, "tok-1")
	if err != nil {
		t.Fatalf("GetUserInfo failed: %v", err)
	}
	if userInfo.Email != "user@example.com" {
		t.Fatalf("unexpected user info: %+v", userInfo)
	}

	if len(doer.reqs) != 3 {
		t.Fatalf("expected 3 routed requests, got %d", len(doer.reqs))
	}
	if doer.reqs[0].URL.String() != TokenURL || !strings.Contains(doer.bodies[0], "grant_type=authorization_code") {
		t.Errorf("ExchangeCode request mismatch: url=%s body=%s", doer.reqs[0].URL, doer.bodies[0])
	}
	if doer.reqs[1].URL.String() != TokenURL || !strings.Contains(doer.bodies[1], "grant_type=refresh_token") {
		t.Errorf("RefreshToken request mismatch: url=%s body=%s", doer.reqs[1].URL, doer.bodies[1])
	}
	if doer.reqs[2].URL.String() != UserInfoURL || doer.reqs[2].Header.Get("Authorization") != "Bearer tok-1" {
		t.Errorf("GetUserInfo request mismatch: url=%s auth=%s", doer.reqs[2].URL, doer.reqs[2].Header.Get("Authorization"))
	}
}

func TestNewClientWithDoer_RoutesQuotaAndAPIRequestsThroughDoer(t *testing.T) {
	withMockBaseURLs(t, []string{"https://mock-prod.example.com", "https://mock-daily.example.com"})

	var calls []string
	client := NewClientWithDoer(RequestDoerFunc(func(req *http.Request) (*http.Response, error) {
		calls = append(calls, req.URL.String())
		switch req.URL.Path {
		case "/v1internal:loadCodeAssist":
			return jsonResponse(http.StatusOK, `{"cloudaicompanionProject":"proj-1","paidTier":{"id":"g1-pro-tier"}}`), nil
		case "/v1internal:onboardUser":
			return jsonResponse(http.StatusOK, `{"done":true,"response":{"cloudaicompanionProject":"proj-onboarded"}}`), nil
		case "/v1internal:fetchAvailableModels":
			return jsonResponse(http.StatusOK, `{"models":{"gemini-2.5-pro":{"quotaInfo":{"remainingFraction":0.75}}}}`), nil
		case "/v1internal:retrieveUserQuotaSummary":
			return jsonResponse(http.StatusOK, `{"groups":[{"displayName":"Gemini","buckets":[{"bucketId":"gemini-5h","window":"5h","remainingFraction":0.8}]}]}`), nil
		case "/v1internal:setUserSettings":
			return jsonResponse(http.StatusOK, `{"userSettings":{}}`), nil
		case "/v1internal:fetchUserInfo":
			return jsonResponse(http.StatusOK, `{"userSettings":{},"regionCode":"US"}`), nil
		default:
			return jsonResponse(http.StatusNotFound, `{"error":"not found"}`), nil
		}
	}))
	if client.httpClient != nil {
		t.Fatal("expected nil httpClient")
	}

	ctx := context.Background()

	loadResp, _, err := client.LoadCodeAssist(ctx, "tok")
	if err != nil {
		t.Fatalf("LoadCodeAssist failed: %v", err)
	}
	if loadResp.CloudAICompanionProject != "proj-1" || loadResp.GetTier() != "g1-pro-tier" {
		t.Fatalf("unexpected LoadCodeAssist response: %+v", loadResp)
	}

	projID, err := client.OnboardUser(ctx, "tok", "free-tier")
	if err != nil {
		t.Fatalf("OnboardUser failed: %v", err)
	}
	if projID != "proj-onboarded" {
		t.Fatalf("unexpected OnboardUser projectID: %q", projID)
	}

	modelsResp, _, err := client.FetchAvailableModels(ctx, "tok", "proj-1", 1<<20)
	if err != nil {
		t.Fatalf("FetchAvailableModels failed: %v", err)
	}
	if m, ok := modelsResp.Models["gemini-2.5-pro"]; !ok || m.QuotaInfo == nil || m.QuotaInfo.RemainingFraction == nil || *m.QuotaInfo.RemainingFraction != 0.75 {
		t.Fatalf("unexpected FetchAvailableModels response: %+v", modelsResp)
	}

	fixedModelsResp, _, err := client.FetchAvailableModelsFromURL(ctx, "https://mock-daily.example.com", "tok", "proj-1", 1<<20)
	if err != nil {
		t.Fatalf("FetchAvailableModelsFromURL failed: %v", err)
	}
	if _, ok := fixedModelsResp.Models["gemini-2.5-pro"]; !ok {
		t.Fatalf("unexpected FetchAvailableModelsFromURL response: %+v", fixedModelsResp)
	}

	quotaSummary, err := client.RetrieveUserQuotaSummary(ctx, "tok", "proj-1")
	if err != nil {
		t.Fatalf("RetrieveUserQuotaSummary failed: %v", err)
	}
	if len(quotaSummary.Groups) != 1 || quotaSummary.Groups[0].DisplayName != "Gemini" {
		t.Fatalf("unexpected RetrieveUserQuotaSummary response: %+v", quotaSummary)
	}

	fixedQuotaSummary, err := client.RetrieveUserQuotaSummaryFromURL(ctx, "https://mock-daily.example.com", "tok", "proj-1")
	if err != nil {
		t.Fatalf("RetrieveUserQuotaSummaryFromURL failed: %v", err)
	}
	if len(fixedQuotaSummary.Groups) != 1 || len(fixedQuotaSummary.Groups[0].Buckets) != 1 {
		t.Fatalf("unexpected RetrieveUserQuotaSummaryFromURL response: %+v", fixedQuotaSummary)
	}

	settingsResp, err := client.SetUserSettings(ctx, "tok")
	if err != nil {
		t.Fatalf("SetUserSettings failed: %v", err)
	}
	if !settingsResp.IsSuccess() {
		t.Fatalf("expected SetUserSettings success: %+v", settingsResp)
	}

	privacyInfo, err := client.FetchUserInfo(ctx, "tok", "proj-1")
	if err != nil {
		t.Fatalf("FetchUserInfo failed: %v", err)
	}
	if !privacyInfo.IsPrivate() || privacyInfo.RegionCode != "US" {
		t.Fatalf("unexpected FetchUserInfo response: %+v", privacyInfo)
	}

	if len(calls) != 8 {
		t.Fatalf("expected 8 routed API calls, got %d: %v", len(calls), calls)
	}
	if calls[3] != "https://mock-daily.example.com/v1internal:fetchAvailableModels" {
		t.Errorf("FetchAvailableModelsFromURL routed to unexpected URL: %s", calls[3])
	}
	if calls[5] != "https://mock-daily.example.com/v1internal:retrieveUserQuotaSummary" {
		t.Errorf("RetrieveUserQuotaSummaryFromURL routed to unexpected URL: %s", calls[5])
	}
}

func TestNewClientWithDoer_NilSafeFailClosed(t *testing.T) {
	oldSecret := defaultClientSecret
	defaultClientSecret = "test-secret"
	t.Cleanup(func() { defaultClientSecret = oldSecret })

	withMockBaseURLs(t, []string{"https://mock-prod.example.com"})

	var nilFunc RequestDoerFunc
	var nilHTTPClient *http.Client
	var nilClient *Client

	cases := []struct {
		name   string
		client *Client
	}{
		{name: "nil interface doer", client: NewClientWithDoer(nil)},
		{name: "typed-nil RequestDoerFunc", client: NewClientWithDoer(nilFunc)},
		{name: "typed-nil *http.Client", client: NewClientWithDoer(nilHTTPClient)},
		{name: "zero Client", client: &Client{}},
		{name: "nil *Client", client: nilClient},
	}

	ctx := context.Background()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.client.ExchangeCode(ctx, "code", "ver"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("ExchangeCode error = %v, want ErrClientNotConfigured", err)
			}
			if _, err := tc.client.RefreshToken(ctx, "ref"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("RefreshToken error = %v, want ErrClientNotConfigured", err)
			}
			if _, err := tc.client.GetUserInfo(ctx, "tok"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("GetUserInfo error = %v, want ErrClientNotConfigured", err)
			}
			if _, _, err := tc.client.LoadCodeAssist(ctx, "tok"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("LoadCodeAssist error = %v, want ErrClientNotConfigured", err)
			}
			if _, err := tc.client.OnboardUser(ctx, "tok", "free-tier"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("OnboardUser error = %v, want ErrClientNotConfigured", err)
			}
			if _, _, err := tc.client.FetchAvailableModels(ctx, "tok", "proj", 1<<20); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("FetchAvailableModels error = %v, want ErrClientNotConfigured", err)
			}
			if _, _, err := tc.client.FetchAvailableModelsFromURL(ctx, "https://mock-prod.example.com", "tok", "proj", 1<<20); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("FetchAvailableModelsFromURL error = %v, want ErrClientNotConfigured", err)
			}
			if _, err := tc.client.RetrieveUserQuotaSummary(ctx, "tok", "proj"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("RetrieveUserQuotaSummary error = %v, want ErrClientNotConfigured", err)
			}
			if _, err := tc.client.RetrieveUserQuotaSummaryFromURL(ctx, "https://mock-prod.example.com", "tok", "proj"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("RetrieveUserQuotaSummaryFromURL error = %v, want ErrClientNotConfigured", err)
			}
			if _, err := tc.client.SetUserSettings(ctx, "tok"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("SetUserSettings error = %v, want ErrClientNotConfigured", err)
			}
			if _, err := tc.client.FetchUserInfo(ctx, "tok", "proj"); !errors.Is(err, ErrClientNotConfigured) {
				t.Errorf("FetchUserInfo error = %v, want ErrClientNotConfigured", err)
			}
		})
	}
}

func TestRequestDoerFunc_NilReturnsError(t *testing.T) {
	var fn RequestDoerFunc
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://example.com", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fn.Do(req); !errors.Is(err, ErrClientNotConfigured) {
		t.Fatalf("nil RequestDoerFunc.Do error = %v, want ErrClientNotConfigured", err)
	}
}

func TestNewClient_WrapsInternalHTTPClientAsDoer(t *testing.T) {
	client, err := NewClient("")
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	if client.httpClient == nil {
		t.Fatal("deprecated NewClient should populate httpClient for backwards compatibility")
	}
	if client.doer != client.httpClient {
		t.Fatal("deprecated NewClient should wrap its internal *http.Client as doer")
	}
}
