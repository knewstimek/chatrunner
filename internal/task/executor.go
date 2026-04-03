package task

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

type TaskRunner func(context.Context, Task) (string, error)

type Executor struct {
	tasks map[string]Task
	run   TaskRunner
}

func NewExecutor(tasks map[string]Task, run TaskRunner) *Executor {
	copied := make(map[string]Task, len(tasks))
	for name, taskObj := range tasks {
		copied[name] = taskObj
	}

	return &Executor{tasks: copied, run: run}
}

func ExecuteTasks(ctx context.Context, tasks map[string]Task, run TaskRunner) (map[string]TaskResult, error) {
	exec := NewExecutor(tasks, run)
	return exec.Run(ctx)
}

func (e *Executor) Run(ctx context.Context) (map[string]TaskResult, error) {
	if e.run == nil {
		return nil, errors.New("task runner is nil")
	}

	if len(e.tasks) == 0 {
		return map[string]TaskResult{}, nil
	}

	if _, err := TopologicalSort(e.tasks); err != nil {
		return nil, err
	}

	graph := BuildGraph(e.tasks)
	indegree := make(map[string]int, len(graph.InDegree))
	for name, count := range graph.InDegree {
		indegree[name] = count
	}

	type executorState struct {
		started   map[string]bool
		results   map[string]TaskResult
		running   int
		completed int
		firstErr  error
	}

	state := executorState{
		started: make(map[string]bool, len(e.tasks)),
		results: make(map[string]TaskResult, len(e.tasks)),
	}

	total := len(e.tasks)
	ready := make([]string, 0, total)
	for _, taskName := range graph.TaskNames {
		if indegree[taskName] == 0 {
			ready = append(ready, taskName)
		}
	}

	mu := sync.Mutex{}
	execCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan string, total)
	var wg sync.WaitGroup

	runTask := func(taskName string) {
		defer wg.Done()
		taskObj := e.tasks[taskName]

		startedAt := time.Now()
		output, err := e.run(execCtx, taskObj)
		duration := time.Since(startedAt)

		res := TaskResult{
			Output:   output,
			Duration: duration,
		}
		if err != nil {
			res.Error = err.Error()
		}

		mu.Lock()
		state.results[taskName] = res
		state.running--
		state.completed++
		if err != nil && state.firstErr == nil {
			state.firstErr = err
		}
		mu.Unlock()

		if err != nil {
			cancel()
		}

		select {
		case done <- taskName:
		default:
			// fallback should never happen due buffered channel size, but keep a non-blocking send path
			done <- taskName
		}
	}

	for {
		mu.Lock()
		if state.completed == total {
			mu.Unlock()
			break
		}

		if execCtx.Err() != nil && state.running == 0 {
			mu.Unlock()
			break
		}

		if execCtx.Err() == nil && len(ready) > 0 {
			sort.Strings(ready)
			taskName := ready[0]
			ready = ready[1:]
			if !state.started[taskName] {
				state.started[taskName] = true
				state.running++
				wg.Add(1)
				go runTask(taskName)
			}
			mu.Unlock()
			continue
		}

		if state.running == 0 {
			mu.Unlock()
			break
		}

		mu.Unlock()

		select {
		case taskName := <-done:
			mu.Lock()
			for _, dependent := range graph.Dependents[taskName] {
				if indegree[dependent] > 0 {
					indegree[dependent]--
				}
				if indegree[dependent] == 0 {
					ready = append(ready, dependent)
				}
			}
			mu.Unlock()
		case <-execCtx.Done():
			// Wait for running tasks to finish, but do not start any new tasks.
		}
	}

	wg.Wait()

	mu.Lock()
	defer mu.Unlock()

	if execCtx.Err() != nil && state.firstErr == nil {
		state.firstErr = fmt.Errorf("execution canceled: %w", execCtx.Err())
	}

	results := make(map[string]TaskResult, len(state.results))
	for name, taskResult := range state.results {
		results[name] = taskResult
	}

	return results, state.firstErr
}
