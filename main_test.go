package main

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWebSocketMessageLimitMatchesHostedRelay(t *testing.T) {
	const hostedRelayWebSocketMessageLimit = 32 * 1024 * 1024

	if maxMessageBytes != hostedRelayWebSocketMessageLimit {
		t.Fatalf("maxMessageBytes = %d, want %d", maxMessageBytes, hostedRelayWebSocketMessageLimit)
	}
}

func TestPendingBufferCanHoldOneMaxSizeMessage(t *testing.T) {
	if maxPendingBytes != maxMessageBytes+1 {
		t.Fatalf("maxPendingBytes = %d, want maxMessageBytes + 1 (%d)", maxPendingBytes, maxMessageBytes+1)
	}

	buf := newFrameBuffer(1)
	payload := make([]byte, maxMessageBytes)
	buf.push(websocket.BinaryMessage, payload)

	frames := buf.flush()
	if len(frames) != 1 {
		t.Fatalf("flushed %d frames, want 1", len(frames))
	}
	if got := len(frames[0]); got != maxMessageBytes+1 {
		t.Fatalf("frame size = %d, want %d", got, maxMessageBytes+1)
	}
	if got := frames[0][0]; got != byte(websocket.BinaryMessage) {
		t.Fatalf("message type prefix = %d, want %d", got, websocket.BinaryMessage)
	}
}

func TestServerDataSocketClosedAfterPeerCloseFrame(t *testing.T) {
	srv := httptest.NewServer(&relayHandler{reg: newRegistry(10)})
	defer srv.Close()

	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?serverId=srv&role=server&connectionId=conn_1&v=2"
	ws, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer ws.Close()

	if err := ws.WriteMessage(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")); err != nil {
		t.Fatalf("write close frame: %v", err)
	}
	if _, _, err := ws.ReadMessage(); !websocket.IsCloseError(err, websocket.CloseNormalClosure) {
		t.Fatalf("read close reply: %v", err)
	}

	raw := ws.UnderlyingConn()
	_ = raw.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := raw.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("relay kept the TCP connection open after the close handshake: read err = %v, want EOF", err)
	}
}
