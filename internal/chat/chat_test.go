package chat

import (
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func newChatTestServer(t *testing.T, hub *Hub) *httptest.Server {
	t.Helper()

	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		roomName := r.URL.Query().Get("room")
		if roomName == "" {
			roomName = "default"
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("websocket upgrade failed: %v", err)
			return
		}

		room := hub.GetRoom(roomName)
		client := NewClient(conn, room, func(c *Client, payload []byte) {
			c.Room().Broadcast(payload)
		})
		room.Register(client)
		client.Start()
	})

	return httptest.NewServer(handler)
}

func connectWebSocketClient(t *testing.T, server *httptest.Server, room string) *websocket.Conn {
	t.Helper()

	u, err := url.Parse(server.URL)
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}
	u.Scheme = strings.Replace(u.Scheme, "http", "ws", 1)
	u.Path = "/ws"
	q := u.Query()
	q.Set("room", room)
	u.RawQuery = q.Encode()

	conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	return conn
}

func readWithTimeout(conn *websocket.Conn, timeout time.Duration) (string, error) {
	conn.SetReadDeadline(time.Now().Add(timeout))
	_, payload, err := conn.ReadMessage()
	if err != nil {
		return "", err
	}
	return string(payload), nil
}

func isTimeoutError(err error) bool {
	errNet, ok := err.(net.Error)
	return ok && errNet.Timeout()
}

func waitFor(timeout time.Duration, condition func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return false
}

func TestRoomBroadcastIsolated(t *testing.T) {
	hub := NewHub()
	server := newChatTestServer(t, hub)
	defer server.Close()

	roomA1 := connectWebSocketClient(t, server, "alpha")
	defer roomA1.Close()
	roomA2 := connectWebSocketClient(t, server, "alpha")
	defer roomA2.Close()
	roomB := connectWebSocketClient(t, server, "beta")
	defer roomB.Close()

	payload := []byte("hello-room-alpha")
	if err := roomA1.WriteMessage(websocket.TextMessage, payload); err != nil {
		t.Fatalf("write message: %v", err)
	}

	msg, err := readWithTimeout(roomA1, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("alpha client1 did not receive own message: %v", err)
	}
	if msg != string(payload) {
		t.Fatalf("unexpected payload for client1: %q", msg)
	}

	msg, err = readWithTimeout(roomA2, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("alpha client2 did not receive broadcast: %v", err)
	}
	if msg != string(payload) {
		t.Fatalf("unexpected payload for client2: %q", msg)
	}

	if _, err := readWithTimeout(roomB, 300*time.Millisecond); !isTimeoutError(err) {
		t.Fatalf("beta client should not receive alpha room message")
	}
}

func TestClientUnregisterAndRoomCleanup(t *testing.T) {
	hub := NewHub()
	server := newChatTestServer(t, hub)
	defer server.Close()

	roomName := "cleanup"
	c1 := connectWebSocketClient(t, server, roomName)
	c2 := connectWebSocketClient(t, server, roomName)
	c3 := connectWebSocketClient(t, server, roomName)
	defer c1.Close()
	defer c2.Close()
	defer c3.Close()

	if err := c2.WriteMessage(websocket.TextMessage, []byte("warmup")); err != nil {
		t.Fatalf("write message: %v", err)
	}

	if _, err := readWithTimeout(c1, 1*time.Second); err != nil {
		t.Fatalf("c1 missed warmup: %v", err)
	}
	if _, err := readWithTimeout(c3, 1*time.Second); err != nil {
		t.Fatalf("c3 missed warmup: %v", err)
	}

	c1.Close()

	if err := c2.WriteMessage(websocket.TextMessage, []byte("still-here")); err != nil {
		t.Fatalf("write message: %v", err)
	}
	if _, err := readWithTimeout(c3, 1*time.Second); err != nil {
		t.Fatalf("c3 should still receive broadcast after c1 close: %v", err)
	}

	c2.Close()
	c3.Close()

	if !waitFor(2*time.Second, func() bool { return !hub.HasRoom(roomName) }) {
		t.Fatalf("room was not removed after final clients closed")
	}
}
