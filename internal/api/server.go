package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"chatrunner/internal/chat"
	"chatrunner/internal/task"

	"github.com/gorilla/websocket"
)

const defaultRoomName = "default"

type Server struct {
	hub      *chat.Hub
	tasks    map[string]task.Task
	run      task.TaskRunner
	upgrader websocket.Upgrader
}

type clientMessage struct {
	Text string `json:"text"`
}

func NewServer(hub *chat.Hub, tasks map[string]task.Task, run task.TaskRunner) *Server {
	copied := make(map[string]task.Task, len(tasks))
	for name, taskObj := range tasks {
		if taskObj.Name == "" {
			taskObj.Name = name
		}
		copied[name] = taskObj
	}

	if hub == nil {
		hub = chat.NewHub()
	}

	return &Server{
		hub:   hub,
		tasks: copied,
		run:   run,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(_ *http.Request) bool { return true },
		},
	}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}

	if r.URL.Path != "/ws" {
		http.NotFound(w, r)
		return
	}

	s.handleWebSocket(w, r)
}

func (s *Server) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		http.Error(w, "upgrade failed", http.StatusBadRequest)
		return
	}

	roomName := r.URL.Query().Get("room")
	if strings.TrimSpace(roomName) == "" {
		roomName = defaultRoomName
	}

	room := s.hub.GetRoom(roomName)
	baseCtx := context.WithoutCancel(r.Context())
	ctx, cancel := context.WithCancel(baseCtx)
	origCloseHandler := conn.CloseHandler()
	conn.SetCloseHandler(func(code int, text string) error {
		cancel()
		return origCloseHandler(code, text)
	})

	client := chat.NewClient(conn, room, func(_ *chat.Client, payload []byte) {
		s.handleClientMessage(ctx, room, payload)
	})

	room.Register(client)
	client.Start()
}

func (s *Server) handleClientMessage(ctx context.Context, room *chat.Room, payload []byte) {
	var msg clientMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		return
	}

	text := strings.TrimSpace(msg.Text)
	if text == "" {
		return
	}

	if !strings.HasPrefix(text, "/run ") {
		room.Broadcast([]byte(text))
		return
	}

	taskName := strings.TrimSpace(strings.TrimPrefix(text, "/run "))
	if taskName == "" {
		room.Broadcast([]byte("missing task name"))
		return
	}

	go s.runTask(ctx, room, taskName)
}

func (s *Server) runTask(ctx context.Context, room *chat.Room, taskName string) {
	if s.run == nil {
		room.Broadcast([]byte("task runner is not configured"))
		return
	}

	targets, err := taskSubsetForRun(s.tasks, taskName)
	if err != nil {
		room.Broadcast([]byte(err.Error()))
		return
	}

	results, execErr := task.ExecuteTasks(ctx, targets, s.run)
	room.Broadcast([]byte(formatTaskResult(taskName, results, execErr)))
}

func taskSubsetForRun(tasks map[string]task.Task, taskName string) (map[string]task.Task, error) {
	if _, ok := tasks[taskName]; !ok {
		return nil, fmt.Errorf("task %q was not found", taskName)
	}

	selected := map[string]task.Task{}
	seen := map[string]bool{}

	var collect func(name string) error
	collect = func(name string) error {
		if seen[name] {
			return nil
		}

		seen[name] = true

		t := tasks[name]
		for _, dep := range t.DependsOn {
			_, ok := tasks[dep]
			if !ok {
				return fmt.Errorf("task %q depends on missing %q", name, dep)
			}
			if err := collect(dep); err != nil {
				return err
			}
		}

		t.Name = name
		selected[name] = t
		return nil
	}

	if err := collect(taskName); err != nil {
		return nil, err
	}

	return selected, nil
}

func formatTaskResult(taskName string, results map[string]task.TaskResult, execErr error) string {
	targetResult, found := results[taskName]

	if !found {
		if execErr != nil {
			return fmt.Sprintf("task %s failed: %v", taskName, execErr)
		}
		return fmt.Sprintf("task %s has no result", taskName)
	}

	if targetResult.Error != "" {
		return fmt.Sprintf("task %s failed: %s", taskName, targetResult.Error)
	}

	lines := []string{
		fmt.Sprintf("task %s output: %s", taskName, targetResult.Output),
	}

	otherTasks := make([]string, 0, len(results))
	for name := range results {
		if name != taskName {
			otherTasks = append(otherTasks, name)
		}
	}

	if len(otherTasks) > 0 {
		sort.Strings(otherTasks)
		lines = append(lines, "also ran: "+strings.Join(otherTasks, ", "))
	}

	if execErr != nil {
		lines = append(lines, "first_error: "+execErr.Error())
	}

	return strings.Join(lines, "; ")
}
