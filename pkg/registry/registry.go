package registry

import (
	"context"

	"minigrid/pkg/model"
)

// WorkerEventType indicates whether a worker joined, updated, or left the naming service.
type WorkerEventType string

const (
	WorkerPut    WorkerEventType = "PUT"
	WorkerDelete WorkerEventType = "DELETE"
)

// WorkerWatchEvent represents a dynamic membership change in /minigrid/workers/.
type WorkerWatchEvent struct {
	Type   WorkerEventType
	Worker model.WorkerInfo
	ID     string
}

// LeaderInfo identifies the currently elected active coordinator replica.
type LeaderInfo struct {
	CoordinatorID string `json:"coordinator_id"`
	GRPCAddr      string `json:"grpc_addr"`
}

// Registry abstracts service discovery, leader election, task state persistence, and checkpoint storage.
type Registry interface {
	// RegisterWorker registers a worker under a TTL lease and keeps it alive until ctx is cancelled.
	RegisterWorker(ctx context.Context, info model.WorkerInfo, ttlSeconds int64) error

	// UpdateWorker refreshes a worker's metadata/load under its active lease.
	UpdateWorker(ctx context.Context, info model.WorkerInfo) error

	// DeregisterWorker explicitly removes the worker and revokes its lease on graceful shutdown.
	DeregisterWorker(ctx context.Context, workerID string) error

	// ListWorkers returns all currently alive workers registered in the naming service.
	ListWorkers(ctx context.Context) ([]model.WorkerInfo, error)

	// WatchWorkers streams worker registration/expiration events for dynamic node absorption and failure detection.
	WatchWorkers(ctx context.Context) (<-chan WorkerWatchEvent, error)

	// CampaignLeader participates in distributed leader election and blocks until elected or ctx cancelled.
	// When elected, it calls onElected(leaderCtx) which is cancelled if leadership is lost.
	CampaignLeader(ctx context.Context, leader LeaderInfo, ttlSeconds int, onElected func(leaderCtx context.Context)) error

	// CurrentLeader returns the currently elected coordinator leader.
	CurrentLeader(ctx context.Context) (LeaderInfo, error)

	// SaveTask persists or updates a task record in the shared store.
	SaveTask(ctx context.Context, task model.Task) error

	// GetTask retrieves a task record by ID.
	GetTask(ctx context.Context, taskID string) (model.Task, error)

	// ListTasks returns all known tasks.
	ListTasks(ctx context.Context) ([]model.Task, error)

	// ClaimTask atomically claims exclusive execution of a task bound to the worker's lease.
	ClaimTask(ctx context.Context, taskID string, workerID string, attempt int32) (bool, error)

	// ReleaseClaim releases a worker's execution lock on a task (e.g., on graceful migration).
	ReleaseClaim(ctx context.Context, taskID string, workerID string) error

	// SaveCheckpoint persists a portable execution checkpoint for weak-mobility migration.
	SaveCheckpoint(ctx context.Context, taskID string, cp model.Checkpoint) error

	// GetCheckpoint retrieves the latest checkpoint for a task (returns nil if none exists).
	GetCheckpoint(ctx context.Context, taskID string) (*model.Checkpoint, error)

	Close() error
}
