package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/gorilla/websocket"

	"chatrunner/internal/chat"
	task "chatrunner/internal/task"
)

var wsUpgrader = websocket.Upgrader{
	CheckOrigin: func(r *http.Request) bool {
		return true
	},
}

func main() {
	if err := run(); err != nil {
		log.Printf("startup failed: %v", err)
		os.Exit(1)
	}
}

func run() error {
	port := flag.Int("port", 8080, "listen port")
	taskPath := flag.String("tasks", "configs/tasks.sample.yaml", "path to task YAML file")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	tasks, err := task.ParseTasksFromFile(*taskPath)
	if err != nil {
		return fmt.Errorf("load tasks from %q: %w", *taskPath, err)
	}
	if len(tasks) == 0 {
		return fmt.Errorf("no tasks loaded from %q", *taskPath)
	}

	hub := chat.NewHub()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.Handle("/ws", loggingMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		roomName := strings.TrimSpace(r.URL.Query().Get("room"))
		if roomName == "" {
			roomName = "default"
		}
		room := hub.GetRoom(roomName)
		serveWebSocket(w, r, room, tasks)
	})))

	server := &http.Server{
		Addr:              fmt.Sprintf(":%d", *port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
		BaseContext:       func(_ net.Listener) context.Context { return ctx },
	}

	serverErrCh := make(chan error, 1)
	go func() {
		if err := server.ListenAndServe(); err != nil {
			serverErrCh <- err
		}
	}()

	log.Printf("server listening on :%d", *port)

	select {
	case err := <-serverErrCh:
		if err == http.ErrServerClosed {
			return nil
		}
		return fmt.Errorf("http server error: %w", err)
	case <-ctx.Done():
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("server shutdown failed: %w", err)
		}
		if err := <-serverErrCh; err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("http server error: %w", err)
		}
		return nil
	}
}

func serveWebSocket(w http.ResponseWriter, r *http.Request, room *chat.Room, taskRegistry map[string]task.Task) {
	conn, err := wsUpgrader.Upgrade(w, r, nil)
	if err != nil {
		http.Error(w, "upgrade failed", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	var c *chat.Client
	c = chat.NewClient(conn, room, func(_ *chat.Client, payload []byte) {
		var msg struct {
			Text string `json:"text"`
		}
		if err := json.Unmarshal(payload, &msg); err != nil {
			return
		}

		text := strings.TrimSpace(msg.Text)
		if text == "" {
			return
		}

		if strings.HasPrefix(text, "/run") {
			fields := strings.Fields(text)
			if len(fields) < 2 {
				broadcastTaskStatus(room, "", nil, fmt.Errorf("run command requires task name"))
				return
			}
			taskName := fields[1]
			go executeTaskCommand(ctx, room, taskRegistry, taskName)
			return
		}

		if c != nil {
			c.Room().Broadcast(payload)
		}
	})

	c.Start()
	room.Register(c)
	defer c.Close()

	<-ctx.Done()
}

func executeTaskCommand(ctx context.Context, room *chat.Room, taskRegistry map[string]task.Task, taskName string) {
	targets, err := dependencySubgraph(taskRegistry, taskName)
	if err != nil {
		broadcastTaskStatus(room, taskName, nil, err)
		return
	}

	results, err := task.ExecuteTasks(ctx, targets, runTaskCommand)
	broadcastTaskStatus(room, taskName, results, err)
}

func runTaskCommand(ctx context.Context, taskDef task.Task) (string, error) {
	var command *exec.Cmd
	if runtime.GOOS == "windows" {
		command = exec.CommandContext(ctx, "cmd", "/C", taskDef.Command)
	} else {
		command = exec.CommandContext(ctx, "sh", "-c", taskDef.Command)
	}

	var output bytes.Buffer
	command.Stdout = &output
	command.Stderr = &output

	err := command.Run()
	return output.String(), err
}

func broadcastTaskStatus(room *chat.Room, requested string, results map[string]task.TaskResult, err error) {
	if room == nil {
		return
	}

	if err != nil && len(results) == 0 {
		room.Broadcast(encodeMessage(fmt.Sprintf("run %q failed: %v", requested, err)))
		return
	}

	taskNames := make([]string, 0, len(results))
	for name := range results {
		taskNames = append(taskNames, name)
	}
	sort.Strings(taskNames)

	var lines []string
	if err != nil {
		lines = append(lines, fmt.Sprintf("run %q completed with error: %v", requested, err))
	}

	for _, name := range taskNames {
		res := results[name]
		status := "ok"
		if res.Error != "" {
			status = "error"
		}

		if strings.TrimSpace(res.Output) == "" {
			lines = append(lines, fmt.Sprintf("%s: %s", name, status))
			continue
		}

		lines = append(lines, fmt.Sprintf("%s: %s\n%s", name, status, res.Output))
	}

	room.Broadcast(encodeMessage(strings.Join(lines, "\n")))
}

func encodeMessage(text string) []byte {
	payload, _ := json.Marshal(struct {
		Text string `json:"text"`
	}{Text: text})
	return payload
}

func dependencySubgraph(tasks map[string]task.Task, root string) (map[string]task.Task, error) {
	rootTask, ok := tasks[root]
	if !ok {
		return nil, fmt.Errorf("unknown task %q", root)
	}

	result := make(map[string]task.Task)
	seen := make(map[string]bool)
	onStack := make(map[string]bool)
	stack := []string{}
	index := make(map[string]int)

	var visit func(name string) error
	visit = func(name string) error {
		if seen[name] {
			return nil
		}
		if onStack[name] {
			start, ok := index[name]
			if !ok {
				return fmt.Errorf("dependency cycle detected")
			}
			cycle := append([]string{}, stack[start:]...)
			cycle = append(cycle, name)
			return fmt.Errorf("dependency cycle detected: %s", strings.Join(cycle, " -> "))
		}

		taskObj, ok := tasks[name]
		if !ok {
			return fmt.Errorf("unknown dependency %q for task %q", name, root)
		}

		onStack[name] = true
		index[name] = len(stack)
		stack = append(stack, name)

		for _, dep := range taskObj.DependsOn {
			if err := visit(dep); err != nil {
				return err
			}
		}

		stack = stack[:len(stack)-1]
		delete(index, name)
		delete(onStack, name)
		seen[name] = true
		result[name] = taskObj
		return nil
	}

	if err := visit(rootTask.Name); err != nil {
		return nil, err
	}

	if _, err := task.TopologicalSort(result); err != nil {
		return nil, err
	}

	return result, nil
}

func isUpgradeRequest(r *http.Request) bool {
	if !strings.EqualFold(r.Header.Get("Connection"), "upgrade") &&
		!strings.Contains(strings.ToLower(r.Header.Get("Connection")), "upgrade") {
		return false
	}
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}

type responseRecorder struct {
	http.ResponseWriter
	status int
}

func (rw *responseRecorder) WriteHeader(status int) {
	rw.status = status
	rw.ResponseWriter.WriteHeader(status)
}

func (rw *responseRecorder) Write(b []byte) (int, error) {
	if rw.status == 0 {
		rw.status = http.StatusOK
	}
	return rw.ResponseWriter.Write(b)
}

func loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isUpgradeRequest(r) {
			next.ServeHTTP(w, r)
			return
		}

		rw := &responseRecorder{ResponseWriter: w}
		start := time.Now()
		next.ServeHTTP(rw, r)
		duration := time.Since(start)
		status := rw.status
		if status == 0 {
			status = http.StatusOK
		}

		log.Printf("%s %s status=%d duration=%s", r.Method, r.URL.Path, status, duration)
	})
}
