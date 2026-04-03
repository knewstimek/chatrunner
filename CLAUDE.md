# chatrunner

Go WebSocket n:n chat server with built-in task runner.

## Build & Verify

```bash
go build ./...
go test ./...
```

## Architecture

- `cmd/chatrunner/main.go` -- CLI entry point (server start, port/config flags)
- `internal/chat/` -- WebSocket hub, client, room management, n:n broadcast
- `internal/task/` -- YAML task definition, DAG dependency resolution, parallel execution
- `internal/api/` -- HTTP + WebSocket handlers, middleware

## Key Features

- n:n chat rooms via WebSocket
- `/run <taskname>` command in chat triggers task execution
- Task results broadcast to the room
- YAML-based task definitions with dependency graph
- Cycle detection in DAG
- Parallel task execution with goroutine + channel

## Rules

- `go build ./...` && `go test ./...` after every code change
- ASCII only in code/output
- Comment intent on non-obvious logic
