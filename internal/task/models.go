package task

import "time"

type Task struct {
	Name        string
	Command     string   `yaml:"command"`
	DependsOn   []string `yaml:"depends_on"`
	Description string   `yaml:"description"`
}

type TaskResult struct {
	Output   string
	Duration time.Duration
	Error    string
}
