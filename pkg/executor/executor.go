package executor

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"minigrid/pkg/model"
)

// ErrTaskMigrated indicates execution was halted cleanly for migration after saving a checkpoint.
var ErrTaskMigrated = errors.New("task execution paused for migration")

// ExecutionRequest carries mobile code, input payload, parameters, and optional resume checkpoint.
type ExecutionRequest struct {
	TaskID     string
	Code       string
	InputData  []byte
	Params     map[string]string
	Checkpoint *model.Checkpoint
	WorkerID   string
	WorkerArch string
	WorkerVirt string

	OnCheckpoint func(ctx context.Context, cp model.Checkpoint) error
}

// ExecutionResult holds the final output produced by a worker's virtualized runtime.
type ExecutionResult struct {
	OutputData []byte
	Summary    string
}

// Executor runs a task inside a specific virtualization/execution runtime.
type Executor interface {
	Execute(ctx context.Context, req ExecutionRequest) (ExecutionResult, error)
}

type checkpointLine struct {
	Step       int32  `json:"step"`
	TotalSteps int32  `json:"total_steps"`
	StateJSON  string `json:"state_json"`
}

const checkpointPrefix = "__CHECKPOINT__ "

func parseCheckpointLine(line string, workerID string) (model.Checkpoint, bool) {
	if !strings.HasPrefix(line, checkpointPrefix) {
		return model.Checkpoint{}, false
	}
	raw := strings.TrimSpace(strings.TrimPrefix(line, checkpointPrefix))
	var parsed checkpointLine
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return model.Checkpoint{}, false
	}
	return model.Checkpoint{
		Step:          parsed.Step,
		TotalSteps:    parsed.TotalSteps,
		StateJSON:     parsed.StateJSON,
		SavedByWorker: workerID,
		TimestampUnix: model.NowUnix(),
	}, true
}
