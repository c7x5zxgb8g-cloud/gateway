//go:build unit

package antigravity

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
)

// The shape Google returned for a consumer Ultra account on 2026-11-04.
const quotaSummaryBody = `{
  "groups": [
    {"buckets": [
       {"bucketId": "gemini-weekly", "displayName": "Weekly Limit Remaining", "window": "weekly",
        "resetTime": "2026-11-11T15:52:48Z", "remainingFraction": 0.75},
       {"bucketId": "gemini-5h", "displayName": "Five Hour Limit Remaining", "window": "5h",
        "resetTime": "2026-11-04T20:52:48Z", "remainingFraction": 0.4}],
     "displayName": "Gemini Models", "description": "Models within this group: Gemini Flash, Gemini Pro"},
    {"buckets": [
       {"bucketId": "3p-weekly", "window": "weekly", "resetTime": "2026-11-11T15:52:48Z", "remainingFraction": 1},
       {"bucketId": "3p-5h", "window": "5h", "remainingFraction": 1}],
     "displayName": "Claude and GPT models"}
  ],
  "description": "Within each group, models share a weekly limit and a 5-hour limit."
}`

func TestClient_RetrieveUserQuotaSummaryFromURL(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1internal:retrieveUserQuotaSummary" || r.Method != http.MethodPost {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer tok" {
			t.Errorf("unexpected authorization header")
		}
		var body FetchAvailableModelsRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Project != "proj" {
			t.Errorf("unexpected project: %+v, %v", body, err)
		}
		_, _ = w.Write([]byte(quotaSummaryBody))
	}))
	defer server.Close()

	client := mustNewClient(t, "")
	summary, err := client.RetrieveUserQuotaSummaryFromURL(context.Background(), server.URL, "tok", "proj")
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	if len(summary.Groups) != 2 || summary.Groups[0].DisplayName != "Gemini Models" {
		t.Fatalf("groups: %+v", summary.Groups)
	}
	weekly := summary.Groups[0].Buckets[0]
	if weekly.BucketID != "gemini-weekly" || weekly.Window != "weekly" || weekly.RemainingFraction == nil || *weekly.RemainingFraction != 0.75 ||
		weekly.ResetTime != "2026-11-11T15:52:48Z" {
		t.Fatalf("weekly bucket: %+v", weekly)
	}
	if summary.Groups[1].Buckets[1].ResetTime != "" {
		t.Fatalf("a bucket without resetTime keeps it empty")
	}
}

func TestClient_RetrieveUserQuotaSummaryFromURL_Errors(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
	}{{http.StatusForbidden, `{"error":{"code":403}}`}, {http.StatusInternalServerError, `{}`}, {http.StatusOK, `not json`}} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		client := mustNewClient(t, "")
		if _, err := client.RetrieveUserQuotaSummaryFromURL(context.Background(), server.URL, "tok", "proj"); err == nil {
			t.Errorf("status %d body %q must be an error", tc.status, tc.body)
		}
		server.Close()
	}
}

func TestResolveProto3RemainingFraction(t *testing.T) {
	fPtr := func(v float64) *float64 { return &v }

	tests := []struct {
		name      string
		rf        *float64
		resetTime string
		wantFrac  float64
		wantKnown bool
	}{
		{
			name:      "explicit normal fraction",
			rf:        fPtr(0.65),
			resetTime: "2026-11-04T20:52:48Z",
			wantFrac:  0.65,
			wantKnown: true,
		},
		{
			name:      "explicit zero fraction without resetTime",
			rf:        fPtr(0.0),
			resetTime: "",
			wantFrac:  0.0,
			wantKnown: true,
		},
		{
			name:      "proto3 omitted zero with resetTime proves exhaustion",
			rf:        nil,
			resetTime: "2026-11-04T20:52:48Z",
			wantFrac:  0.0,
			wantKnown: true,
		},
		{
			name:      "proto3 omitted without resetTime is genuinely unknown",
			rf:        nil,
			resetTime: "",
			wantFrac:  0.0,
			wantKnown: false,
		},
		{
			name:      "proto3 omitted with whitespace resetTime is genuinely unknown",
			rf:        nil,
			resetTime: "   \t\n ",
			wantFrac:  0.0,
			wantKnown: false,
		},
		{
			name:      "negative fraction clamped to 0",
			rf:        fPtr(-0.25),
			resetTime: "",
			wantFrac:  0.0,
			wantKnown: true,
		},
		{
			name:      "fraction above 1 clamped to 1",
			rf:        fPtr(1.5),
			resetTime: "",
			wantFrac:  1.0,
			wantKnown: true,
		},
		{
			name:      "NaN fraction treated as unknown",
			rf:        fPtr(math.NaN()),
			resetTime: "2026-11-04T20:52:48Z",
			wantFrac:  0.0,
			wantKnown: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotFrac, gotKnown := ResolveProto3RemainingFraction(tc.rf, tc.resetTime)
			if gotKnown != tc.wantKnown || gotFrac != tc.wantFrac {
				t.Fatalf("ResolveProto3RemainingFraction(%v, %q) = (%v, %v), want (%v, %v)",
					tc.rf, tc.resetTime, gotFrac, gotKnown, tc.wantFrac, tc.wantKnown)
			}
		})
	}
}

func TestProto3RemainingFraction_JSONUnmarshalSemantics(t *testing.T) {
	// ModelQuotaInfo: omitted remainingFraction with resetTime vs without resetTime vs explicit 0.0
	rawModels := `{
		"models": {
			"exhausted-omitted": {"quotaInfo": {"resetTime": "2026-12-12T10:00:00Z"}},
			"unknown-omitted":   {"quotaInfo": {}},
			"explicit-zero":     {"quotaInfo": {"remainingFraction": 0}},
			"partial":           {"quotaInfo": {"remainingFraction": 0.4, "resetTime": "2026-12-12T10:00:00Z"}}
		}
	}`
	var modelsResp FetchAvailableModelsResponse
	if err := json.Unmarshal([]byte(rawModels), &modelsResp); err != nil {
		t.Fatalf("unmarshal models: %v", err)
	}

	if q := modelsResp.Models["exhausted-omitted"].QuotaInfo; q == nil || q.RemainingFraction != nil {
		t.Fatalf("exhausted-omitted expected nil pointer, got %+v", q)
	} else if f, known := ResolveProto3RemainingFraction(q.RemainingFraction, q.ResetTime); !known || f != 0.0 {
		t.Fatalf("exhausted-omitted expected (0, true), got (%v, %v)", f, known)
	}

	if q := modelsResp.Models["unknown-omitted"].QuotaInfo; q == nil || q.RemainingFraction != nil {
		t.Fatalf("unknown-omitted expected nil pointer, got %+v", q)
	} else if f, known := ResolveProto3RemainingFraction(q.RemainingFraction, q.ResetTime); known || f != 0.0 {
		t.Fatalf("unknown-omitted expected (0, false), got (%v, %v)", f, known)
	}

	if q := modelsResp.Models["explicit-zero"].QuotaInfo; q == nil || q.RemainingFraction == nil || *q.RemainingFraction != 0.0 {
		t.Fatalf("explicit-zero expected non-nil 0.0 pointer, got %+v", q)
	} else if f, known := ResolveProto3RemainingFraction(q.RemainingFraction, q.ResetTime); !known || f != 0.0 {
		t.Fatalf("explicit-zero expected (0, true), got (%v, %v)", f, known)
	}

	if q := modelsResp.Models["partial"].QuotaInfo; q == nil || q.RemainingFraction == nil || *q.RemainingFraction != 0.4 {
		t.Fatalf("partial expected non-nil 0.4 pointer, got %+v", q)
	}

	// QuotaSummaryBucket: Proto3 omitted zero with resetTime vs unknown without resetTime
	rawSummary := `{
		"groups": [{
			"displayName": "Gemini Models",
			"buckets": [
				{"bucketId": "gemini-5h", "window": "5h", "resetTime": "2026-12-12T10:00:00Z"},
				{"bucketId": "gemini-weekly", "window": "weekly"}
			]
		}]
	}`
	var summary QuotaSummaryResponse
	if err := json.Unmarshal([]byte(rawSummary), &summary); err != nil {
		t.Fatalf("unmarshal summary: %v", err)
	}
	b5h := summary.Groups[0].Buckets[0]
	if b5h.RemainingFraction != nil {
		t.Fatalf("expected nil RemainingFraction for omitted 5h bucket, got %v", *b5h.RemainingFraction)
	}
	if f, known := ResolveProto3RemainingFraction(b5h.RemainingFraction, b5h.ResetTime); !known || f != 0.0 {
		t.Fatalf("5h omitted with resetTime expected (0, true), got (%v, %v)", f, known)
	}

	bWeekly := summary.Groups[0].Buckets[1]
	if bWeekly.RemainingFraction != nil {
		t.Fatalf("expected nil RemainingFraction for unknown weekly bucket, got %v", *bWeekly.RemainingFraction)
	}
	if f, known := ResolveProto3RemainingFraction(bWeekly.RemainingFraction, bWeekly.ResetTime); known || f != 0.0 {
		t.Fatalf("weekly omitted without resetTime expected (0, false), got (%v, %v)", f, known)
	}
}
