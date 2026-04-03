package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"chatrunner/internal/chat"
	"chatrunner/internal/task"

	"github.com/gorilla/websocket"
)

func wsTestURL(server *httptest.Server, room string) string {
	u, _ := url.Parse(server.URL)
	u.Scheme = strings.Replace(u.Scheme, "http", "ws", 1)
	u.Path = "/ws"
	q := u.Query()
	q.Set("room", room)
	u.RawQuery = q.Encode()
	return u.String()
}

func dialWS(t *testing.T, server *httptest.Server, room string) (*websocket.Conn, *http.Response) {
	t.Helper()

	conn, resp, err := websocket.DefaultDialer.Dial(wsTestURL(server, room), nil)
	if err != nil {
		t.Fatalf("dial websocket: %v", err)
	}
	return conn, resp
}

func readTextMessage(t *testing.T, conn *websocket.Conn, timeout time.Duration) string {
	t.Helper()

	conn.SetReadDeadline(time.Now().Add(timeout))
	_, payload, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read websocket message: %v", err)
	}
	return string(payload)
}

func writeTextMessage(t *testing.T, conn *websocket.Conn, message string) {
	t.Helper()
	if err := conn.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
		t.Fatalf("write websocket message: %v", err)
	}
}

func TestWebSocketBroadcastAndRunUsesTaskRunner(t *testing.T) {
	hub := chat.NewHub()
	tasks := map[string]task.Task{
		"build": {Name: "build"},
		"check": {
			Name:      "check",
			DependsOn: []string{"build"},
		},
	}

	server := NewServer(hub, tasks, func(_ context.Context, taskObj task.Task) (string, error) {
		switch taskObj.Name {
		case "build":
			return "built", nil
		case "check":
			return "checked", nil
		default:
			return "", nil
		}
	})

	mux := http.NewServeMux()
	mux.Handle("/ws", server)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	httpHandler := LoggingMiddleware(mux)
	testServer := httptest.NewServer(httpHandler)
	defer testServer.Close()

	resp, err := http.Get(testServer.URL + "/health")
	if err != nil {
		t.Fatalf("health request failed: %v", err)
	}
	resp.Body.Close()
	if resp.Header.Get(middlewareMarkerHeader) == "" {
		t.Fatalf("expected middleware marker header on non-websocket requests")
	}

	clientA, respA := dialWS(t, testServer, "room-a")
	defer clientA.Close()
	clientB, respB := dialWS(t, testServer, "room-a")
	defer clientB.Close()

	if got := respA.Header.Get(middlewareMarkerHeader); got != "" {
		t.Fatalf("expected websocket requests to bypass middleware wrapper, got header %q", got)
	}
	if got := respB.Header.Get(middlewareMarkerHeader); got != "" {
		t.Fatalf("expected websocket requests to bypass middleware wrapper, got header %q", got)
	}

	writeTextMessage(t, clientA, `{"text":"hello room-a"}`)

	first := readTextMessage(t, clientA, time.Second)
	second := readTextMessage(t, clientB, time.Second)
	if first != "hello room-a" {
		t.Fatalf("unexpected message on sender client: %q", first)
	}
	if second != "hello room-a" {
		t.Fatalf("unexpected message on receiver client: %q", second)
	}

	writeTextMessage(t, clientA, `{"text":"/run check"}`)

	runResponseA := readTextMessage(t, clientA, 2*time.Second)
	runResponseB := readTextMessage(t, clientB, 2*time.Second)

	if !strings.Contains(runResponseA, "task check output: checked") {
		t.Fatalf("sender did not receive check task output: %q", runResponseA)
	}
	if !strings.Contains(runResponseB, "task check output: checked") {
		t.Fatalf("receiver did not receive check task output: %q", runResponseB)
	}
}
