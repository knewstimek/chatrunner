package task

import (
	"fmt"
	"sort"
	"strings"
)

type Graph struct {
	Dependencies map[string][]string
	Dependents   map[string][]string
	InDegree     map[string]int
	TaskNames    []string
}

func BuildGraph(tasks map[string]Task) *Graph {
	dependencies := make(map[string][]string, len(tasks))
	dependents := make(map[string][]string, len(tasks))
	indegree := make(map[string]int, len(tasks))
	order := make([]string, 0, len(tasks))

	for name, taskObj := range tasks {
		order = append(order, name)
		deps := append([]string(nil), taskObj.DependsOn...)
		dependencies[name] = deps
		indegree[name] = len(deps)
		for _, dep := range deps {
			dependents[dep] = append(dependents[dep], name)
		}
	}

	sort.Strings(order)
	for _, name := range order {
		if _, ok := dependents[name]; !ok {
			dependents[name] = []string{}
		}
		if _, ok := dependencies[name]; !ok {
			dependencies[name] = []string{}
		}
		if _, ok := indegree[name]; !ok {
			indegree[name] = 0
		}
	}

	return &Graph{
		Dependencies: dependencies,
		Dependents:   dependents,
		InDegree:     indegree,
		TaskNames:    order,
	}
}

func TopologicalSort(tasks map[string]Task) ([]string, error) {
	graph := BuildGraph(tasks)

	indegree := make(map[string]int, len(graph.InDegree))
	for taskName, d := range graph.InDegree {
		indegree[taskName] = d
	}

	ready := make([]string, 0, len(tasks))
	for _, name := range graph.TaskNames {
		if indegree[name] == 0 {
			ready = append(ready, name)
		}
	}

	order := make([]string, 0, len(tasks))

	for len(ready) > 0 {
		sort.Strings(ready)
		taskName := ready[0]
		ready = ready[1:]

		order = append(order, taskName)

		for _, child := range graph.Dependents[taskName] {
			indegree[child]--
			if indegree[child] == 0 {
				ready = append(ready, child)
			}
		}
	}

	if len(order) != len(tasks) {
		cycle := findCyclePath(graph.Dependencies)
		if len(cycle) == 0 {
			return nil, fmt.Errorf("dependency cycle detected but path could not be reconstructed")
		}
		return nil, fmt.Errorf("dependency cycle detected: %s", strings.Join(cycle, " -> "))
	}

	return order, nil
}

func findCyclePath(dependencies map[string][]string) []string {
	state := make(map[string]int, len(dependencies))
	var order []string
	for name := range dependencies {
		order = append(order, name)
	}
	sort.Strings(order)

	stack := make([]string, 0, len(dependencies))
	index := make(map[string]int, len(dependencies))

	var dfs func(string) []string
	dfs = func(name string) []string {
		state[name] = 1
		index[name] = len(stack)
		stack = append(stack, name)

		for _, dep := range dependencies[name] {
			if state[dep] == 0 {
				if cycle := dfs(dep); len(cycle) > 0 {
					return cycle
				}
				continue
			}

			if state[dep] == 1 {
				start := index[dep]
				cycle := append([]string{}, stack[start:]...)
				cycle = append(cycle, dep)
				return cycle
			}
		}

		delete(index, name)
		stack = stack[:len(stack)-1]
		state[name] = 2
		return nil
	}

	for _, name := range order {
		if state[name] == 0 {
			if cycle := dfs(name); len(cycle) > 0 {
				return cycle
			}
		}
	}

	return nil
}
