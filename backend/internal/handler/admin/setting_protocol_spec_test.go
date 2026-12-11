//go:build unit

package admin

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

func newProtocolSpecSettingHandler(t *testing.T, initial map[string]string) (*SettingHandler, *settingHandlerRepoStub) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	values := make(map[string]string, len(initial)+1)
	values[service.SettingKeyPromoCodeEnabled] = "true"
	for k, v := range initial {
		values[k] = v
	}
	repo := &settingHandlerRepoStub{values: values}
	svc := service.NewSettingService(repo, &config.Config{Default: config.DefaultConfig{UserConcurrency: 5}})
	return NewSettingHandler(svc, nil, nil, nil, nil, nil, nil), repo
}

func doProtocolSpecPut(t *testing.T, h *SettingHandler, body map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(body)
	require.NoError(t, err)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPut, "/api/v1/admin/settings", bytes.NewReader(raw))
	c.Request.Header.Set("Content-Type", "application/json")
	h.UpdateSettings(c)
	return rec
}

func doProtocolSpecGet(t *testing.T, h *SettingHandler) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodGet, "/api/v1/admin/settings", nil)
	h.GetSettings(c)
	return rec
}

func TestSettingHandler_AntigravityProtocolSpec_AcceptsPersistsAndReturns(t *testing.T) {
	h, repo := newProtocolSpecSettingHandler(t, nil)

	specJSON := `{"endpoints":{"default_mode":"daily"},"client_identity":{"hub_version":"2.39.0"}}`
	rec := doProtocolSpecPut(t, h, map[string]any{
		"antigravity_protocol_spec": specJSON,
	})
	require.Equal(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	require.Equal(t, specJSON, repo.values[service.SettingKeyAntigravityProtocolSpec])

	var putResp struct {
		Data struct {
			AntigravityProtocolSpec string `json:"antigravity_protocol_spec"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &putResp))
	require.Equal(t, specJSON, putResp.Data.AntigravityProtocolSpec)

	// GET returns persisted antigravity_protocol_spec
	getRec := doProtocolSpecGet(t, h)
	require.Equal(t, http.StatusOK, getRec.Code)
	var getResp struct {
		Data struct {
			AntigravityProtocolSpec string `json:"antigravity_protocol_spec"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(getRec.Body.Bytes(), &getResp))
	require.Equal(t, specJSON, getResp.Data.AntigravityProtocolSpec)
}

func TestSettingHandler_AntigravityProtocolSpec_RejectsInvalidJSON(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{name: "malformed json", raw: `{broken`},
		{name: "invalid default mode", raw: `{"endpoints":{"default_mode":"invalid_mode"}}`},
		{name: "invalid prod url", raw: `{"endpoints":{"prod_url":"not-a-url"}}`},
		{name: "invalid hub version", raw: `{"client_identity":{"hub_version":"abc"}}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, repo := newProtocolSpecSettingHandler(t, nil)
			rec := doProtocolSpecPut(t, h, map[string]any{
				"antigravity_protocol_spec": tc.raw,
			})
			require.Equal(t, http.StatusBadRequest, rec.Code)
			require.Contains(t, rec.Body.String(), "invalid antigravity_protocol_spec")
			require.Empty(t, repo.values[service.SettingKeyAntigravityProtocolSpec])
		})
	}
}

func TestSettingHandler_AntigravityProtocolSpec_PartialOmitAndClear(t *testing.T) {
	initialSpec := `{"client_identity":{"hub_version":"2.38.0"}}`
	h, repo := newProtocolSpecSettingHandler(t, map[string]string{
		service.SettingKeyAntigravityProtocolSpec: initialSpec,
	})

	// Omitting field preserves existing protocol spec
	rec := doProtocolSpecPut(t, h, map[string]any{
		"risk_control_enabled": true,
	})
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, initialSpec, repo.values[service.SettingKeyAntigravityProtocolSpec])

	// Explicit empty string clears protocol spec back to default
	rec = doProtocolSpecPut(t, h, map[string]any{
		"antigravity_protocol_spec": "",
	})
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "", repo.values[service.SettingKeyAntigravityProtocolSpec])
}
