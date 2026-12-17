package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"

	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool { return true },
}

func IsWhitelistedDesktopAction(action string) bool {
	switch action {
	case "vnc", "vnc-credentials", "resize", "clipboard", "input":
		return true
	default:
		return false
	}
}

func (s *Server) handleDesktopPassthrough(w http.ResponseWriter, r *http.Request) {
	desktopID := r.PathValue("id")
	action := r.PathValue("action")
	if !desktopIDPattern.MatchString(desktopID) || !IsWhitelistedDesktopAction(action) {
		http.NotFound(w, r)
		return
	}
	s.onboard.TouchBrowser(desktopID)

	port, cookies, err := s.cage.SessionDetails(r.Context())
	if err != nil {
		http.Error(w, "Cage session unavailable: "+err.Error(), http.StatusBadGateway)
		return
	}

	if action == "vnc" || action == "clipboard" || action == "input" {
		if websocket.IsWebSocketUpgrade(r) {
			s.proxyDesktopWS(w, r, port, cookies, desktopID, action)
			return
		}
	}

	// HTTP proxy for vnc-credentials (GET) or resize (POST)
	targetURL := fmt.Sprintf("http://127.0.0.1:%d/api/desktop-instances/%s/%s", port, desktopID, action)
	req, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	req.Host = fmt.Sprintf("localhost:%d", port)
	req.Header.Set("Origin", fmt.Sprintf("http://localhost:%d", port))
	if ct := r.Header.Get("Content-Type"); ct != "" {
		req.Header.Set("Content-Type", ct)
	}
	for _, ck := range cookies {
		req.AddCookie(ck)
	}

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vals := range resp.Header {
		if strings.EqualFold(k, "Set-Cookie") {
			continue
		}
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func (s *Server) proxyDesktopWS(w http.ResponseWriter, r *http.Request, port int, cookies []*http.Cookie, desktopID, action string) {
	reqHeaders := http.Header{}
	reqHeaders.Set("Host", fmt.Sprintf("localhost:%d", port))
	reqHeaders.Set("Origin", fmt.Sprintf("http://localhost:%d", port))
	var cookieParts []string
	for _, ck := range cookies {
		cookieParts = append(cookieParts, ck.Name+"="+ck.Value)
	}
	if len(cookieParts) > 0 {
		reqHeaders.Set("Cookie", strings.Join(cookieParts, "; "))
	}

	dialer := websocket.Dialer{
		Subprotocols: websocket.Subprotocols(r),
	}
	upstreamURL := fmt.Sprintf("ws://127.0.0.1:%d/api/desktop-instances/%s/%s", port, desktopID, action)
	upstreamConn, resp, err := dialer.DialContext(r.Context(), upstreamURL, reqHeaders)
	if err != nil {
		log.Printf("vnc proxy dial %s failed: %v", upstreamURL, err)
		status := http.StatusBadGateway
		if resp != nil {
			status = resp.StatusCode
		}
		http.Error(w, "upstream websocket error: "+err.Error(), status)
		return
	}
	defer upstreamConn.Close()

	reqUpgrader := upgrader
	if sp := upstreamConn.Subprotocol(); sp != "" {
		reqUpgrader.Subprotocols = []string{sp}
	}
	clientConn, err := reqUpgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("vnc proxy upgrade %s failed: %v", desktopID, err)
		return
	}
	defer clientConn.Close()

	errCh := make(chan error, 2)
	pump := func(dst, src *websocket.Conn) {
		for {
			msgType, payload, err := src.ReadMessage()
			if err != nil {
				errCh <- err
				return
			}
			s.onboard.TouchBrowser(desktopID)
			if err := dst.WriteMessage(msgType, payload); err != nil {
				errCh <- err
				return
			}
		}
	}
	go pump(upstreamConn, clientConn)
	go pump(clientConn, upstreamConn)
	<-errCh
}
