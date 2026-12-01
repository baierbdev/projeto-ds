package model

import (
	"time"
)

// TaskType represents the target execution runtime / virtualization layer.
type TaskType string

const (
	TaskTypePortable  TaskType = "PORTABLE"
	TaskTypeJVM       TaskType = "JVM"
	TaskTypeLegacyCLI TaskType = "LEGACY_CLI"
)

// TaskStatus represents the lifecycle state of a MiniGrid task.
type TaskStatus string

const (
	StatusReceived     TaskStatus = "RECEIVED"
	StatusQueued       TaskStatus = "QUEUED"
	StatusRunning      TaskStatus = "RUNNING"
	StatusCheckpointed TaskStatus = "CHECKPOINTED"
	StatusMigrated     TaskStatus = "MIGRATED"
	StatusCompleted    TaskStatus = "COMPLETED"
	StatusFailed       TaskStatus = "FAILED"
)

// Checkpoint stores portable execution state for weak-mobility resumption across heterogeneous nodes.
type Checkpoint struct {
	Step          int32  `json:"step"`
	TotalSteps    int32  `json:"total_steps"`
	StateJSON     string `json:"state_json"`
	SavedByWorker string `json:"saved_by_worker"`
	TimestampUnix int64  `json:"timestamp_unix"`
}

// Task represents a computational job submitted to the MiniGrid middleware.
type Task struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	Type          TaskType          `json:"type"`
	Code          string            `json:"code"`
	InputData     []byte            `json:"input_data"`
	Params        map[string]string `json:"params,omitempty"`
	TargetHint    string            `json:"target_hint,omitempty"`
	Status        TaskStatus        `json:"status"`
	WorkerID      string            `json:"worker_id,omitempty"`
	WorkerArch    string            `json:"worker_arch,omitempty"`
	WorkerVirt    string            `json:"worker_virt,omitempty"`
	Attempt       int32             `json:"attempt"`
	Migrations    int32             `json:"migrations"`
	Checkpoint    *Checkpoint       `json:"checkpoint,omitempty"`
	OutputData    []byte            `json:"output_data,omitempty"`
	Summary       string            `json:"summary,omitempty"`
	ErrorMessage  string            `json:"error_message,omitempty"`
	ExecutionMs   int64             `json:"execution_ms,omitempty"`
	CreatedAtUnix int64             `json:"created_at_unix"`
	UpdatedAtUnix int64             `json:"updated_at_unix"`
}

// TaskMessage is the persistent payload sent through RabbitMQ task queues.
type TaskMessage struct {
	TaskID     string            `json:"task_id"`
	Name       string            `json:"name"`
	Type       TaskType          `json:"type"`
	Code       string            `json:"code"`
	InputData  []byte            `json:"input_data"`
	Params     map[string]string `json:"params,omitempty"`
	TargetHint string            `json:"target_hint,omitempty"`
	Attempt    int32             `json:"attempt"`
	EnqueuedAt int64             `json:"enqueued_at"`
}

// TaskEvent is published to the Pub/Sub event exchange on every state transition.
type TaskEvent struct {
	EventID       string     `json:"event_id"`
	TaskID        string     `json:"task_id"`
	Status        TaskStatus `json:"status"`
	WorkerID      string     `json:"worker_id,omitempty"`
	WorkerArch    string     `json:"worker_arch,omitempty"`
	WorkerVirt    string     `json:"worker_virt,omitempty"`
	Step          int32      `json:"step,omitempty"`
	TotalSteps    int32      `json:"total_steps,omitempty"`
	Message       string     `json:"message"`
	TimestampUnix int64      `json:"timestamp_unix"`
	OutputData    []byte     `json:"output_data,omitempty"`
}

// WorkerInfo describes a worker node registered dynamically in the naming service.
type WorkerInfo struct {
	ID                string   `json:"id"`
	Arch              string   `json:"arch"`
	VirtType          string   `json:"virt_type"`
	VMRuntime         string   `json:"vm_runtime"`
	Capabilities      []string `json:"capabilities"`
	Address           string   `json:"address"`
	MaxTasks          int32    `json:"max_tasks"`
	ActiveTasks       int32    `json:"active_tasks"`
	LoadPercent       float64  `json:"load_percent"`
	ActiveTaskID      string   `json:"active_task_id,omitempty"`
	RegisteredAtUnix  int64    `json:"registered_at_unix"`
	LastHeartbeatUnix int64    `json:"last_heartbeat_unix"`
}

// AuditLogEntry captures middleware interceptor telemetry (response time and caller origin).
type AuditLogEntry struct {
	Method        string `json:"method"`
	Origin        string `json:"origin"`
	DurationUs    int64  `json:"duration_us"`
	Status        string `json:"status"`
	CoordinatorID string `json:"coordinator_id"`
	TimestampUnix int64  `json:"timestamp_unix"`
}

// NowUnix returns current UTC Unix seconds.
func NowUnix() int64 {
	return time.Now().UTC().Unix()
}
