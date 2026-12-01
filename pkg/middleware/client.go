package middleware

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"minigrid/gen/minigridpb"
	"minigrid/pkg/model"
)

// ClientConfig configures the MiniGrid middleware client SDK.
type ClientConfig struct {
	Endpoints []string
	Origin    string
	OnCall    func(model.AuditLogEntry)
}

// Client is the MiniGrid middleware layer used by client applications.
// It provides access, location, migration, and failure transparency over gRPC/TCP.
type Client struct {
	endpoints []string
	origin    string
	onCall    func(model.AuditLogEntry)

	mu     sync.Mutex
	idx    int
	conns  map[string]*grpc.ClientConn
	closed bool
}

// NewClient initializes a MiniGrid middleware client connected to one or more coordinator replicas.
func NewClient(cfg ClientConfig) (*Client, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("at least one coordinator endpoint is required")
	}
	c := &Client{
		endpoints: append([]string(nil), cfg.Endpoints...),
		origin:    cfg.Origin,
		onCall:    cfg.OnCall,
		conns:     make(map[string]*grpc.ClientConn),
	}
	return c, nil
}

func (c *Client) getConn(endpoint string) (*grpc.ClientConn, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, errors.New("middleware client closed")
	}
	if cc, ok := c.conns[endpoint]; ok {
		return cc, nil
	}
	cc, err := grpc.NewClient(
		endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(UnaryClientInterceptor(c.origin, c.onCall)),
		grpc.WithStreamInterceptor(StreamClientInterceptor(c.origin)),
	)
	if err != nil {
		return nil, err
	}
	c.conns[endpoint] = cc
	return cc, nil
}

func (c *Client) withFailover(ctx context.Context, fn func(client minigridpb.MiniGridServiceClient) error) error {
	var lastErr error
	maxRounds := len(c.endpoints) * 3
	if maxRounds < 3 {
		maxRounds = 3
	}

	for attempt := 0; attempt < maxRounds; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		c.mu.Lock()
		ep := c.endpoints[c.idx%len(c.endpoints)]
		c.mu.Unlock()

		cc, err := c.getConn(ep)
		if err != nil {
			lastErr = err
			c.rotateEndpoint()
			continue
		}

		svc := minigridpb.NewMiniGridServiceClient(cc)
		err = fn(svc)
		if err == nil {
			return nil
		}

		code := status.Code(err)
		if code == codes.Unavailable || code == codes.DeadlineExceeded || code == codes.FailedPrecondition {
			lastErr = err
			c.rotateEndpoint()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(300 * time.Millisecond):
			}
			continue
		}
		return err
	}
	if lastErr == nil {
		lastErr = errors.New("no coordinator endpoints available")
	}
	return fmt.Errorf("all coordinator endpoints failed: %w", lastErr)
}

func (c *Client) rotateEndpoint() {
	c.mu.Lock()
	c.idx = (c.idx + 1) % len(c.endpoints)
	c.mu.Unlock()
}

// SubmitRequest describes a computational task submitted through the uniform middleware API.
type SubmitRequest struct {
	Name       string
	Type       model.TaskType
	Code       string
	InputData  []byte
	Params     map[string]string
	TargetHint string
}

func toProtoTaskType(t model.TaskType) minigridpb.TaskType {
	switch t {
	case model.TaskTypeJVM:
		return minigridpb.TaskType_TASK_TYPE_JVM
	case model.TaskTypeLegacyCLI:
		return minigridpb.TaskType_TASK_TYPE_LEGACY_CLI
	default:
		return minigridpb.TaskType_TASK_TYPE_PORTABLE
	}
}

// FromProtoTaskStatus converts protobuf TaskStatus to domain model.TaskStatus.
func FromProtoTaskStatus(s minigridpb.TaskStatus) model.TaskStatus {
	switch s {
	case minigridpb.TaskStatus_TASK_STATUS_RECEIVED:
		return model.StatusReceived
	case minigridpb.TaskStatus_TASK_STATUS_QUEUED:
		return model.StatusQueued
	case minigridpb.TaskStatus_TASK_STATUS_RUNNING:
		return model.StatusRunning
	case minigridpb.TaskStatus_TASK_STATUS_CHECKPOINTED:
		return model.StatusCheckpointed
	case minigridpb.TaskStatus_TASK_STATUS_MIGRATED:
		return model.StatusMigrated
	case minigridpb.TaskStatus_TASK_STATUS_COMPLETED:
		return model.StatusCompleted
	case minigridpb.TaskStatus_TASK_STATUS_FAILED:
		return model.StatusFailed
	default:
		return model.StatusReceived
	}
}

// ToProtoTaskStatus converts domain model.TaskStatus to protobuf TaskStatus.
func ToProtoTaskStatus(s model.TaskStatus) minigridpb.TaskStatus {
	switch s {
	case model.StatusReceived:
		return minigridpb.TaskStatus_TASK_STATUS_RECEIVED
	case model.StatusQueued:
		return minigridpb.TaskStatus_TASK_STATUS_QUEUED
	case model.StatusRunning:
		return minigridpb.TaskStatus_TASK_STATUS_RUNNING
	case model.StatusCheckpointed:
		return minigridpb.TaskStatus_TASK_STATUS_CHECKPOINTED
	case model.StatusMigrated:
		return minigridpb.TaskStatus_TASK_STATUS_MIGRATED
	case model.StatusCompleted:
		return minigridpb.TaskStatus_TASK_STATUS_COMPLETED
	case model.StatusFailed:
		return minigridpb.TaskStatus_TASK_STATUS_FAILED
	default:
		return minigridpb.TaskStatus_TASK_STATUS_UNSPECIFIED
	}
}

func fromProtoEvent(ev *minigridpb.TaskEvent) model.TaskEvent {
	return model.TaskEvent{
		EventID:       ev.GetEventId(),
		TaskID:        ev.GetTaskId(),
		Status:        FromProtoTaskStatus(ev.GetStatus()),
		WorkerID:      ev.GetWorkerId(),
		WorkerArch:    ev.GetWorkerArch(),
		WorkerVirt:    ev.GetWorkerVirt(),
		Step:          ev.GetStep(),
		TotalSteps:    ev.GetTotalSteps(),
		Message:       ev.GetMessage(),
		TimestampUnix: ev.GetTimestampUnix(),
		OutputData:    ev.GetOutputData(),
	}
}

// SubmitTask submits a task asynchronously and returns the assigned task ID immediately.
func (c *Client) SubmitTask(ctx context.Context, req SubmitRequest) (*minigridpb.SubmitTaskResponse, error) {
	var resp *minigridpb.SubmitTaskResponse
	err := c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
		var err error
		resp, err = svc.SubmitTask(ctx, &minigridpb.SubmitTaskRequest{
			Name:       req.Name,
			Type:       toProtoTaskType(req.Type),
			Code:       req.Code,
			InputData:  req.InputData,
			Params:     req.Params,
			TargetHint: req.TargetHint,
		})
		return err
	})
	return resp, err
}

// SubmitTaskAsync submits a task, returns its ID immediately, and streams lifecycle notifications until completion.
func (c *Client) SubmitTaskAsync(ctx context.Context, req SubmitRequest) (string, <-chan model.TaskEvent, error) {
	resp, err := c.SubmitTask(ctx, req)
	if err != nil {
		return "", nil, err
	}
	taskID := resp.GetTaskId()
	eventsCh, err := c.WatchTask(ctx, taskID)
	if err != nil {
		return taskID, nil, err
	}
	return taskID, eventsCh, nil
}

// WatchTask streams state transitions for a specific task with automatic coordinator failover.
func (c *Client) WatchTask(ctx context.Context, taskID string) (<-chan model.TaskEvent, error) {
	out := make(chan model.TaskEvent, 32)
	go func() {
		defer close(out)
		for {
			if ctx.Err() != nil {
				return
			}
			completed := false
			_ = c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
				stream, err := svc.WatchTask(ctx, &minigridpb.WatchTaskRequest{TaskId: taskID})
				if err != nil {
					return err
				}
				for {
					ev, err := stream.Recv()
					if err == io.EOF {
						completed = true
						return nil
					}
					if err != nil {
						return err
					}
					domainEv := fromProtoEvent(ev)
					select {
					case out <- domainEv:
					case <-ctx.Done():
						return ctx.Err()
					}
					if domainEv.Status == model.StatusCompleted || domainEv.Status == model.StatusFailed {
						completed = true
						return nil
					}
				}
			})
			if completed || ctx.Err() != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(300 * time.Millisecond):
			}
		}
	}()
	return out, nil
}

// SubscribeEvents streams Pub/Sub task lifecycle events (empty taskIDFilter subscribes to all tasks).
func (c *Client) SubscribeEvents(ctx context.Context, taskIDFilter string) (<-chan model.TaskEvent, error) {
	out := make(chan model.TaskEvent, 64)
	go func() {
		defer close(out)
		for {
			if ctx.Err() != nil {
				return
			}
			_ = c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
				stream, err := svc.SubscribeAllEvents(ctx, &minigridpb.SubscribeEventsRequest{
					TaskIdFilter: taskIDFilter,
				})
				if err != nil {
					return err
				}
				for {
					ev, err := stream.Recv()
					if err == io.EOF {
						return nil
					}
					if err != nil {
						return err
					}
					select {
					case out <- fromProtoEvent(ev):
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			})
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}()
	return out, nil
}

// GetTaskStatus queries current task status and latest checkpoint metadata.
func (c *Client) GetTaskStatus(ctx context.Context, taskID string) (*minigridpb.GetTaskStatusResponse, error) {
	var resp *minigridpb.GetTaskStatusResponse
	err := c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
		var err error
		resp, err = svc.GetTaskStatus(ctx, &minigridpb.GetTaskStatusRequest{TaskId: taskID})
		return err
	})
	return resp, err
}

// GetTaskResult retrieves the final output of a completed task.
func (c *Client) GetTaskResult(ctx context.Context, taskID string) (*minigridpb.GetTaskResultResponse, error) {
	var resp *minigridpb.GetTaskResultResponse
	err := c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
		var err error
		resp, err = svc.GetTaskResult(ctx, &minigridpb.GetTaskResultRequest{TaskId: taskID})
		return err
	})
	return resp, err
}

// ListWorkers returns active workers discovered via the naming service.
func (c *Client) ListWorkers(ctx context.Context) (*minigridpb.ListWorkersResponse, error) {
	var resp *minigridpb.ListWorkersResponse
	err := c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
		var err error
		resp, err = svc.ListWorkers(ctx, &minigridpb.ListWorkersRequest{})
		return err
	})
	return resp, err
}

// GetClusterStatus returns coordinator leadership, workers, and recent interceptor audit logs.
func (c *Client) GetClusterStatus(ctx context.Context) (*minigridpb.GetClusterStatusResponse, error) {
	var resp *minigridpb.GetClusterStatusResponse
	err := c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
		var err error
		resp, err = svc.GetClusterStatus(ctx, &minigridpb.GetClusterStatusRequest{})
		return err
	})
	return resp, err
}

// TriggerMigration requests a worker to checkpoint and migrate its running task (overload simulation).
func (c *Client) TriggerMigration(ctx context.Context, workerID, reason string) (*minigridpb.TriggerMigrationResponse, error) {
	var resp *minigridpb.TriggerMigrationResponse
	err := c.withFailover(ctx, func(svc minigridpb.MiniGridServiceClient) error {
		var err error
		resp, err = svc.TriggerMigration(ctx, &minigridpb.TriggerMigrationRequest{
			WorkerId: workerID,
			Reason:   reason,
		})
		return err
	})
	return resp, err
}

// Close closes all underlying gRPC transport connections.
func (c *Client) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	var firstErr error
	for _, cc := range c.conns {
		if err := cc.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	c.conns = map[string]*grpc.ClientConn{}
	return firstErr
}
