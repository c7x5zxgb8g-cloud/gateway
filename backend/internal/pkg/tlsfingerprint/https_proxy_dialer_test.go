//go:build unit

package tlsfingerprint

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"

	utls "github.com/refraction-networking/utls"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
)

func TestProfileFingerprintDigest_DeterminismAndDifferentiation(t *testing.T) {
	var nilProfile *Profile
	require.Equal(t, "default", nilProfile.FingerprintDigest())

	base := &Profile{
		Name:                "profile-a",
		EnableGREASE:        true,
		CipherSuites:        []uint16{0x1301, 0x1302, 0x1303},
		Curves:              []uint16{0x001d, 0x0017},
		PointFormats:        []uint16{0},
		SignatureAlgorithms: []uint16{0x0403, 0x0804},
		ALPNProtocols:       []string{"h2", "http/1.1"},
		SupportedVersions:   []uint16{0x0304, 0x0303},
		KeyShareGroups:      []uint16{0x001d},
		PSKModes:            []uint16{1},
		Extensions:          []uint16{0, 10, 11, 13, 16, 43, 45, 51},
	}

	d1 := base.FingerprintDigest()
	require.Len(t, d1, 16)
	require.Equal(t, d1, base.FingerprintDigest(), "digest must be deterministic across calls")

	// Same wire parameters with different Name must produce identical digest.
	sameWire := *base
	sameWire.Name = "profile-b"
	require.Equal(t, d1, sameWire.FingerprintDigest())

	// Modifying any TLS wire parameter must yield a distinct digest.
	mutations := []struct {
		name   string
		mutate func(p *Profile)
	}{
		{"grease", func(p *Profile) { p.EnableGREASE = false }},
		{"cipher_suites", func(p *Profile) { p.CipherSuites = []uint16{0x1301, 0x1303} }},
		{"curves", func(p *Profile) { p.Curves = []uint16{0x001d, 0x0018} }},
		{"point_formats", func(p *Profile) { p.PointFormats = []uint16{0, 1} }},
		{"sig_algs", func(p *Profile) { p.SignatureAlgorithms = []uint16{0x0403} }},
		{"alpn", func(p *Profile) { p.ALPNProtocols = []string{"http/1.1"} }},
		{"versions", func(p *Profile) { p.SupportedVersions = []uint16{0x0304} }},
		{"key_share", func(p *Profile) { p.KeyShareGroups = []uint16{0x0017} }},
		{"psk_modes", func(p *Profile) { p.PSKModes = []uint16{0} }},
		{"extensions", func(p *Profile) { p.Extensions = []uint16{0, 16, 10, 11, 13, 43, 45, 51} }},
	}

	seen := map[string]string{d1: "base"}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			cp := *base
			tc.mutate(&cp)
			got := cp.FingerprintDigest()
			require.NotEqual(t, d1, got, "mutation %s must change FingerprintDigest", tc.name)
			if prev, dup := seen[got]; dup {
				t.Fatalf("unexpected digest collision between %s and %s: %s", prev, tc.name, got)
			}
			seen[got] = tc.name
		})
	}

	require.True(t, base.SupportsHTTP2())
	h1Only := base.CloneWithALPN([]string{"http/1.1"})
	require.False(t, h1Only.SupportsHTTP2())
	require.True(t, base.SupportsHTTP2(), "CloneWithALPN must not mutate original profile")
}

// startTestHTTPSConnectProxy launches a local TLS server that accepts HTTP CONNECT
// over TLS, verifies optional Proxy-Authorization, and pipes bytes to the requested target.
func startTestHTTPSConnectProxy(t *testing.T, expectedAuth string, rejectStatus int) (*url.URL, *x509.CertPool, func() (string, string, int)) {
	t.Helper()

	// Use httptest.NewTLSServer's generated loopback certificate for the proxy listener.
	certHelper := httptest.NewTLSServer(http.NewServeMux())
	proxyCert := certHelper.TLS.Certificates[0]
	proxyRootPool := x509.NewCertPool()
	proxyRootPool.AddCert(certHelper.Certificate())
	certHelper.Close()

	tlsListener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{proxyCert},
		NextProtos:   []string{"http/1.1"},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = tlsListener.Close() })

	var (
		mu              sync.Mutex
		lastTarget      string
		lastProxyAuth   string
		connectAttempts int
	)

	go func() {
		for {
			conn, acceptErr := tlsListener.Accept()
			if acceptErr != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				br := bufio.NewReader(c)
				req, err := http.ReadRequest(br)
				if err != nil {
					return
				}
				mu.Lock()
				connectAttempts++
				lastTarget = req.Host
				lastProxyAuth = req.Header.Get("Proxy-Authorization")
				mu.Unlock()

				if req.Method != http.MethodConnect {
					_, _ = io.WriteString(c, "HTTP/1.1 405 Method Not Allowed\r\n\r\n")
					return
				}
				if rejectStatus != 0 {
					_, _ = io.WriteString(c, "HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
					return
				}
				if expectedAuth != "" && req.Header.Get("Proxy-Authorization") != expectedAuth {
					_, _ = io.WriteString(c, "HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
					return
				}
				targetConn, err := net.DialTimeout("tcp", req.Host, 5*time.Second)
				if err != nil {
					_, _ = io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
					return
				}
				defer func() { _ = targetConn.Close() }()

				_, _ = io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")

				var wg sync.WaitGroup
				wg.Add(2)
				go func() {
					defer wg.Done()
					_, _ = io.Copy(targetConn, br)
					if tc, ok := targetConn.(*net.TCPConn); ok {
						_ = tc.CloseWrite()
					}
				}()
				go func() {
					defer wg.Done()
					_, _ = io.Copy(c, targetConn)
				}()
				wg.Wait()
			}(conn)
		}
	}()

	proxyURL, err := url.Parse("https://alice:s3cret@" + tlsListener.Addr().String())
	require.NoError(t, err)

	stats := func() (string, string, int) {
		mu.Lock()
		defer mu.Unlock()
		return lastTarget, lastProxyAuth, connectAttempts
	}
	return proxyURL, proxyRootPool, stats
}

func TestHTTPSProxyDialer_ConnectAndInnerUTLSHandshakeH2(t *testing.T) {
	// Target HTTPS server with HTTP/2 enabled.
	target := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Proto", r.Proto)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "hello-via-https-proxy-utls")
	}))
	target.EnableHTTP2 = true
	target.StartTLS()
	t.Cleanup(target.Close)

	targetRootPool := x509.NewCertPool()
	targetRootPool.AddCert(target.Certificate())

	expectedAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte("alice:s3cret"))
	proxyURL, proxyRootPool, stats := startTestHTTPSConnectProxy(t, expectedAuth, 0)

	profile := &Profile{
		Name:              "test-h2-chromium",
		EnableGREASE:      true,
		ALPNProtocols:     []string{"h2", "http/1.1"},
		SupportedVersions: []uint16{0x0a0a, 0x0304, 0x0303},
		KeyShareGroups:    []uint16{0x0a0a, 0x001d},
	}

	dialer := NewHTTPSProxyDialerWithConfig(profile, proxyURL, &tls.Config{
		RootCAs:    proxyRootPool,
		ServerName: "127.0.0.1",
	})
	dialer.targetTLSConfig = &utls.Config{
		RootCAs:    targetRootPool,
		ServerName: "127.0.0.1",
	}

	var negotiatedALPN string
	h2Transport := &http2.Transport{
		DialTLSContext: func(ctx context.Context, network, addr string, _ *tls.Config) (net.Conn, error) {
			conn, err := dialer.DialTLSContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if uconn, ok := conn.(*utls.UConn); ok {
				negotiatedALPN = uconn.ConnectionState().NegotiatedProtocol
			}
			return conn, nil
		},
		ReadIdleTimeout: 10 * time.Second,
		PingTimeout:     5 * time.Second,
	}
	t.Cleanup(h2Transport.CloseIdleConnections)

	client := &http.Client{Transport: h2Transport, Timeout: 10 * time.Second}
	resp, err := client.Get(target.URL)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "hello-via-https-proxy-utls", string(body))
	require.Equal(t, 2, resp.ProtoMajor)
	require.Equal(t, "h2", negotiatedALPN)

	parsedTarget, err := url.Parse(target.URL)
	require.NoError(t, err)
	gotTarget, gotAuth, attempts := stats()
	require.Equal(t, 1, attempts)
	require.Equal(t, parsedTarget.Host, gotTarget)
	require.Equal(t, expectedAuth, gotAuth)
}

func TestHTTPSProxyDialer_RejectsNon200Connect(t *testing.T) {
	proxyURL, proxyRootPool, _ := startTestHTTPSConnectProxy(t, "", http.StatusProxyAuthRequired)

	dialer := NewHTTPSProxyDialerWithConfig(&Profile{Name: "test"}, proxyURL, &tls.Config{
		RootCAs:    proxyRootPool,
		ServerName: "127.0.0.1",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.DialTLSContext(ctx, "tcp", "example.com:443")
	require.Nil(t, conn)
	require.Error(t, err)
	require.Contains(t, err.Error(), "407")
}

func TestDialer_NegotiatesALPNHTTP2Directly(t *testing.T) {
	target := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, r.Proto)
	}))
	target.EnableHTTP2 = true
	target.StartTLS()
	t.Cleanup(target.Close)

	rootPool := x509.NewCertPool()
	rootPool.AddCert(target.Certificate())

	profile := &Profile{
		Name:              "direct-h2-grease",
		EnableGREASE:      true,
		ALPNProtocols:     []string{"h2", "http/1.1"},
		SupportedVersions: []uint16{0x0a0a, 0x0304, 0x0303},
		KeyShareGroups:    []uint16{0x0a0a, 0x001d},
	}

	dialer := NewDialer(profile, nil)
	dialer.targetTLSConfig = &utls.Config{
		RootCAs:    rootPool,
		ServerName: "127.0.0.1",
	}

	parsedTarget, err := url.Parse(target.URL)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	conn, err := dialer.DialTLSContext(ctx, "tcp", parsedTarget.Host)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()

	uconn, ok := conn.(*utls.UConn)
	require.True(t, ok)
	require.Equal(t, "h2", uconn.ConnectionState().NegotiatedProtocol)
}
