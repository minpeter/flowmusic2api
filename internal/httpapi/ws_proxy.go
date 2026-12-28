package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	wsMaxReadBytes    = 4 << 20 // 4 MiB per frame
	wsReadPongTimeout = 65 * time.Second
	wsPingInterval    = 25 * time.Second
	wsWriteTimeout    = 30 * time.Second
)

func (s *Server) wsUpgrader() websocket.Upgrader {
	return websocket.Upgrader{
		ReadBufferSize:  16 * 1024,
		WriteBufferSize: 64 * 1024,
		CheckOrigin:     s.isAllowedOrigin,
	}
}

func (s *Server) registerWSConn(conn *websocket.Conn) {
	if conn == nil {
		return
	}
	s.wsMu.Lock()
	if s.activeWS == nil {
		s.activeWS = make(map[*websocket.Conn]struct{})
	}
	s.activeWS[conn] = struct{}{}
	s.wsMu.Unlock()
}

func (s *Server) unregisterWSConn(conn *websocket.Conn) {
	if conn == nil {
		return
	}
	s.wsMu.Lock()
	delete(s.activeWS, conn)
	s.wsMu.Unlock()
}

// CloseActiveWebSockets sends GoingAway close frames and closes all tracked
// active WebSocket proxy connections during graceful server shutdown.
func (s *Server) CloseActiveWebSockets() {
	s.wsMu.Lock()
	conns := make([]*websocket.Conn, 0, len(s.activeWS))
	for conn := range s.activeWS {
		conns = append(conns, conn)
	}
	s.wsMu.Unlock()

	closeMsg := websocket.FormatCloseMessage(websocket.CloseGoingAway, "server shutting down")
	for _, conn := range conns {
		_ = conn.WriteControl(websocket.CloseMessage, closeMsg, time.Now().Add(2*time.Second))
		_ = conn.Close()
	}
}

// handleRealtimeMusicWS bridges browser WebSocket clients to FlowMusic's
// Lyria RealTime music stream (wss://wb.flowmusic.app/ws/realtime).
func (s *Server) handleRealtimeMusicWS(w http.ResponseWriter, r *http.Request) {
	spaceVersionID := strings.TrimSpace(r.URL.Query().Get("space_version_id"))
	s.bridgeUpstreamWS(w, r, "/ws/realtime", func(bearer string) map[string]any {
		msg := map[string]any{
			"type":  "authenticate",
			"token": bearer,
		}
		if spaceVersionID != "" {
			msg["space_version_id"] = spaceVersionID
		}
		return msg
	})
}

// handleRealtimeVoiceWS bridges browser WebSocket clients to FlowMusic's
// Voice Producer bidirectional audio channel (wss://wb.flowmusic.app/ws).
func (s *Server) handleRealtimeVoiceWS(w http.ResponseWriter, r *http.Request) {
	conversationID := strings.TrimSpace(r.URL.Query().Get("conversation_id"))
	s.bridgeUpstreamWS(w, r, "/ws", func(bearer string) map[string]any {
		msg := map[string]any{
			"type":  "authenticate",
			"token": bearer,
		}
		if conversationID != "" {
			msg["conversation_id"] = conversationID
		}
		return msg
	})
}

func configureWSReadBounds(conn *websocket.Conn) {
	conn.SetReadLimit(wsMaxReadBytes)
	_ = conn.SetReadDeadline(time.Now().Add(wsReadPongTimeout))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(wsReadPongTimeout))
	})
}

func (s *Server) bridgeUpstreamWS(w http.ResponseWriter, r *http.Request, upstreamPath string, authFrame func(bearer string) map[string]any) {
	if !s.isAllowedOrigin(r) {
		writeOpenAIError(w, http.StatusForbidden, fmt.Errorf("websocket origin not allowed"))
		return
	}

	account, release, err := s.studio.AcquireRealtimeAccount(r.Context())
	if err != nil {
		writeOpenAIError(w, http.StatusServiceUnavailable, err)
		return
	}
	defer release()

	upstream, err := s.studio.Client().DialUpstreamWebSocket(r.Context(), *account, upstreamPath)
	if err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}
	defer upstream.Close()
	configureWSReadBounds(upstream)

	bearer := s.studio.Client().ResolveAccountBearer(*account)
	if err := upstream.WriteJSON(authFrame(bearer)); err != nil {
		writeOpenAIError(w, http.StatusBadGateway, err)
		return
	}

	upgrader := s.wsUpgrader()
	client, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer client.Close()
	configureWSReadBounds(client)

	s.registerWSConn(client)
	s.registerWSConn(upstream)
	defer s.unregisterWSConn(client)
	defer s.unregisterWSConn(upstream)

	var (
		clientMu   sync.Mutex
		upstreamMu sync.Mutex
		done       = make(chan struct{})
		once       sync.Once
	)
	finish := func() {
		once.Do(func() {
			close(done)
			_ = client.Close()
			_ = upstream.Close()
		})
	}

	writeClient := func(msgType int, data []byte) error {
		clientMu.Lock()
		defer clientMu.Unlock()
		_ = client.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
		return client.WriteMessage(msgType, data)
	}
	writeUpstream := func(msgType int, data []byte) error {
		upstreamMu.Lock()
		defer upstreamMu.Unlock()
		_ = upstream.SetWriteDeadline(time.Now().Add(wsWriteTimeout))
		return upstream.WriteMessage(msgType, data)
	}

	// Keepalive pings for both connections; break and tear down on write failure.
	go func() {
		ticker := time.NewTicker(wsPingInterval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				clientMu.Lock()
				clientErr := client.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				clientMu.Unlock()
				if clientErr != nil {
					finish()
					return
				}
				upstreamMu.Lock()
				upstreamErr := upstream.WriteControl(websocket.PingMessage, nil, time.Now().Add(5*time.Second))
				upstreamMu.Unlock()
				if upstreamErr != nil {
					finish()
					return
				}
			}
		}
	}()

	// Upstream -> Client pump
	go func() {
		defer finish()
		for {
			msgType, data, err := upstream.ReadMessage()
			if err != nil {
				return
			}
			_ = upstream.SetReadDeadline(time.Now().Add(wsReadPongTimeout))
			if err := writeClient(msgType, data); err != nil {
				return
			}
		}
	}()

	// Client -> Upstream pump (filters duplicate raw authenticate frames to keep token server-side)
	defer finish()
	for {
		msgType, data, err := client.ReadMessage()
		if err != nil {
			return
		}
		_ = client.SetReadDeadline(time.Now().Add(wsReadPongTimeout))
		if msgType == websocket.TextMessage {
			var probe struct {
				Type string `json:"type"`
			}
			if json.Unmarshal(data, &probe) == nil && probe.Type == "authenticate" {
				continue
			}
		}
		if err := writeUpstream(msgType, data); err != nil {
			return
		}
	}
}
