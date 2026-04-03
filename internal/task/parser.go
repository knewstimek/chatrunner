package task

import (
	"bytes"
	"fmt"
	"io"
	"os"

	"gopkg.in/yaml.v3"
)

func ParseTasks(data []byte) (map[string]Task, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, err
	}

	if root.Kind != yaml.DocumentNode {
		return nil, fmt.Errorf("invalid task file: expected document node")
	}
	if len(root.Content) == 0 {
		return nil, fmt.Errorf("invalid task file: missing document content")
	}

	tasksNode, err := locateTasksNode(root.Content[0])
	if err != nil {
		return nil, err
	}
	if tasksNode.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("invalid task file: tasks section must be a map")
	}

	tasks := make(map[string]Task, len(tasksNode.Content)/2)
	seen := make(map[string]struct{}, len(tasksNode.Content)/2)

	for i := 0; i < len(tasksNode.Content); i += 2 {
		nameNode := tasksNode.Content[i]
		valueNode := tasksNode.Content[i+1]
		name := nameNode.Value

		if _, exists := seen[name]; exists {
			return nil, fmt.Errorf("duplicate task name: %s", name)
		}
		seen[name] = struct{}{}

		var taskObj Task
		if err := valueNode.Decode(&taskObj); err != nil {
			return nil, fmt.Errorf("invalid task definition for %s: %w", name, err)
		}

		taskObj.Name = name
		tasks[name] = taskObj
	}

	for _, taskObj := range tasks {
		for _, dep := range taskObj.DependsOn {
			if _, exists := tasks[dep]; !exists {
				return nil, fmt.Errorf("unknown dependency %s for task %s", dep, taskObj.Name)
			}
		}
	}

	return tasks, nil
}

func ParseTasksFromReader(r io.Reader) (map[string]Task, error) {
	buf := &bytes.Buffer{}
	if _, err := buf.ReadFrom(r); err != nil {
		return nil, err
	}
	return ParseTasks(buf.Bytes())
}

func ParseTasksFromFile(path string) (map[string]Task, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	return ParseTasksFromReader(f)
}

func locateTasksNode(root *yaml.Node) (*yaml.Node, error) {
	if root.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("invalid task file: root must be a map")
	}

	for i := 0; i < len(root.Content); i += 2 {
		if root.Content[i].Value == "tasks" {
			return root.Content[i+1], nil
		}
	}

	return nil, fmt.Errorf("invalid task file: missing tasks section")
}
