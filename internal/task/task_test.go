package task

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestTopologicalSortReportsCyclePath(t *testing.T) {
	tasks := map[string]Task{
		"a": {Name: "a", DependsOn: []string{"b"}},
		"b": {Name: "b", DependsOn: []string{"c"}},
		"c": {Name: "c", DependsOn: []string{"a"}},
	}

	_, err := TopologicalSort(tasks)
	if err == nil {
		t.Fatalf("expected cycle error")
	}
	if !strings.Contains(err.Error(), "a -> b -> c -> a") {
		t.Fatalf("expected explicit cycle path, got %q", err.Error())
	}
}

func TestTopologicalSortRespectsDependencies(t *testing.T) {
	tasks := map[string]Task{
		"build": {
			Name:    "build",
			Command: "go build",
		},
		"test": {
			Name:     "test",
			DependsOn: []string{"build"},
		},
		"lint": {
			Name: "lint",
		},
		"check": {
			Name:     "check",
			DependsOn: []string{"build", "lint", "test"},
		},
	}

	order, err := TopologicalSort(tasks)
	if err != nil {
		t.Fatalf("expected valid topo order, got %v", err)
	}

	pos := make(map[string]int, len(order))
	for idx, name := range order {
		pos[name] = idx
	}

	for _, taskObj := range tasks {
		for _, dep := range taskObj.DependsOn {
			if pos[dep] >= pos[taskObj.Name] {
				t.Fatalf("expected %s to come after %s", taskObj.Name, dep)
			}
		}
	}
}

func TestExecuteTasksSuccess(t *testing.T) {
	tasks := map[string]Task{
		"build": {
			Name: "build",
		},
		"test": {
			Name:     "test",
			DependsOn: []string{"build"},
		},
		"lint": {
			Name:     "lint",
			DependsOn: []string{"build"},
		},
	}

	startTimes := make(map[string]time.Time)
	var mu sync.Mutex

	results, err := ExecuteTasks(context.Background(), tasks, func(_ context.Context, taskObj Task) (string, error) {
		mu.Lock()
		startTimes[taskObj.Name] = time.Now()
		mu.Unlock()

		switch taskObj.Name {
		case "build":
			time.Sleep(10 * time.Millisecond)
			return "build", nil
		case "test":
			time.Sleep(5 * time.Millisecond)
			return "test", nil
		default:
			time.Sleep(5 * time.Millisecond)
			return "lint", nil
		}
	})

	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if len(results) != 3 {
		t.Fatalf("expected all tasks to run, got %d", len(results))
	}
	if _, ok := results["build"]; !ok {
		t.Fatalf("missing build result")
	}
	if _, ok := results["test"]; !ok {
		t.Fatalf("missing test result")
	}
	if _, ok := results["lint"]; !ok {
		t.Fatalf("missing lint result")
	}
	if results["test"].Error != "" {
		t.Fatalf("unexpected test error: %s", results["test"].Error)
	}
	if results["lint"].Error != "" {
		t.Fatalf("unexpected lint error: %s", results["lint"].Error)
	}

	if !startTimes["build"].Before(startTimes["test"]) {
		t.Fatalf("expected build to start before test")
	}
	if !startTimes["build"].Before(startTimes["lint"]) {
		t.Fatalf("expected build to start before lint")
	}
}

func TestExecuteTasksFailureAndPartialCompletion(t *testing.T) {
	tasks := map[string]Task{
		"prepare": {
			Name: "prepare",
		},
		"run": {
			Name:     "run",
			DependsOn: []string{"prepare"},
		},
		"after": {
			Name:     "after",
			DependsOn: []string{"run"},
		},
	}

	results, err := ExecuteTasks(context.Background(), tasks, func(_ context.Context, taskObj Task) (string, error) {
		switch taskObj.Name {
		case "prepare":
			time.Sleep(5 * time.Millisecond)
			return "prepared", nil
		case "run":
			time.Sleep(10 * time.Millisecond)
			return "", errors.New("run command failed")
		default:
			return "should not run", nil
		}
	})

	if err == nil {
		t.Fatalf("expected failure")
	}
	if !strings.Contains(err.Error(), "run command failed") {
		t.Fatalf("expected first error from run task, got %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected partial results for failed run, got %d", len(results))
	}
	if _, ok := results["after"]; ok {
		t.Fatalf("expected dependency of failed task not to complete")
	}
	if results["prepare"].Error != "" {
		t.Fatalf("expected prepare to succeed, got %s", results["prepare"].Error)
	}
	if results["run"].Error != "run command failed" {
		t.Fatalf("expected run error in results, got %q", results["run"].Error)
	}
}
