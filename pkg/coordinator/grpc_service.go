package coordinator

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"minigrid/gen/minigridpb"
	"minigrid/pkg/middleware"
	"minigrid/pkg/model"
	"minigrid/pkg/registry"
)

func fromProtoTaskType(t minigridpb.TaskType) model.TaskType {
	switch t {
	case minigridpb.TaskType_TASK_TYPE_JVM:
		return model.TaskTypeJVM
	case minigridpb.TaskType_TASK_TYPE_LEGACY_CLI:
		return model.TaskTypeLegacyCLI
	default:
		return model.TaskTypePortable
	}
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

func toProtoEvent(ev model.TaskEvent) *minigridpb.TaskEvent {
	return &minigridpb.TaskEvent{
		EventId:       ev.EventID,
		TaskId:        ev.TaskID,
		Status:        middleware.ToProtoTaskStatus(ev.Status),
		WorkerId:      ev.WorkerID,
		WorkerArch:    ev.WorkerArch,
		WorkerVirt:    ev.WorkerVirt,
		Step:          ev.Step,
		TotalSteps:    ev.TotalSteps,
		Message:       ev.Message,
		TimestampUnix: ev.TimestampUnix,
		OutputData:    ev.OutputData,
	}
}

func toProtoWorker(w model.WorkerInfo) *minigridpb.WorkerInfo {
	return &minigridpb.WorkerInfo{
		Id:                w.ID,
		Arch:              w.Arch,
		VirtType:          w.VirtType,
		VmRuntime:         w.VMRuntime,
		Capabilities:      w.Capabilities,
		Address:           w.Address,
		MaxTasks:          w.MaxTasks,
		ActiveTasks:       w.ActiveTasks,
		LoadPercent:       w.LoadPercent,
		RegisteredAtUnix:  w.RegisteredAtUnix,
		LastHeartbeatUnix: w.LastHeartbeatUnix,
	}
}

func (s *Server) SubmitTask(ctx context.Context, req *minigridpb.SubmitTaskRequest) (*minigridpb.SubmitTaskResponse, error) {
	if !s.isLeader.Load() {
		leaderCli, cleanup, err := s.forwardToLeader(ctx)
		if err != nil {
			return nil, err
		}
		defer cleanup()
		return leaderCli.SubmitTask(ctx, req)
	}

	if req.GetCode() == "" {
		return nil, status.Error(codes.InvalidArgument, "code/command is required")
	}

	taskID := "task-" + uuid.NewString()[:8]
	taskType := fromProtoTaskType(req.GetType())
	now := model.NowUnix()

	task := model.Task{
		ID:            taskID,
		Name:          req.GetName(),
		Type:          taskType,
		Code:          req.GetCode(),
		InputData:     req.GetInputData(),
		Params:        req.GetParams(),
		TargetHint:    req.GetTargetHint(),
		Status:        model.StatusReceived,
		Attempt:       1,
		CreatedAtUnix: now,
		UpdatedAtUnix: now,
	}
	if err := s.reg.SaveTask(ctx, task); err != nil {
		return nil, status.Errorf(codes.Internal, "save task: %v", err)
	}

	_ = s.brk.PublishEvent(ctx, model.TaskEvent{
		EventID:       uuid.NewString(),
		TaskID:        taskID,
		Status:        model.StatusReceived,
		Message:       fmt.Sprintf("Task %s received by leader coordinator %s", taskID, s.cfg.ID),
		TimestampUnix: now,
	})

	msg := model.TaskMessage{
		TaskID:     taskID,
		Name:       req.GetName(),
		Type:       taskType,
		Code:       req.GetCode(),
		InputData:  req.GetInputData(),
		Params:     req.GetParams(),
		TargetHint: req.GetTargetHint(),
		Attempt:    1,
		EnqueuedAt: now,
	}
	if err := s.brk.PublishTask(ctx, msg); err != nil {
		task.Status = model.StatusFailed
		task.ErrorMessage = fmt.Sprintf("enqueue failed: %v", err)
		_ = s.reg.SaveTask(ctx, task)
		return nil, status.Errorf(codes.Internal, "publish task to broker: %v", err)
	}

	task.Status = model.StatusQueued
	task.UpdatedAtUnix = model.NowUnix()
	_ = s.reg.SaveTask(ctx, task)

	_ = s.brk.PublishEvent(ctx, model.TaskEvent{
		EventID:       uuid.NewString(),
		TaskID:        taskID,
		Status:        model.StatusQueued,
		Message:       fmt.Sprintf("Task %s persisted to message queue", taskID),
		TimestampUnix: model.NowUnix(),
	})

	return &minigridpb.SubmitTaskResponse{
		TaskId:        taskID,
		Status:        minigridpb.TaskStatus_TASK_STATUS_QUEUED,
		CoordinatorId: s.cfg.ID,
		Message:       "task accepted and queued asynchronously",
	}, nil
}

func (s *Server) GetTaskStatus(ctx context.Context, req *minigridpb.GetTaskStatusRequest) (*minigridpb.GetTaskStatusResponse, error) {
	t, err := s.reg.GetTask(ctx, req.GetTaskId())
	if err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "task %s not found", req.GetTaskId())
		}
		return nil, status.Errorf(codes.Internal, "get task: %v", err)
	}

	cp, _ := s.reg.GetCheckpoint(ctx, t.ID)
	if cp == nil {
		cp = t.Checkpoint
	}

	resp := &minigridpb.GetTaskStatusResponse{
		TaskId:        t.ID,
		Name:          t.Name,
		Type:          toProtoTaskType(t.Type),
		Status:        middleware.ToProtoTaskStatus(t.Status),
		WorkerId:      t.WorkerID,
		WorkerArch:    t.WorkerArch,
		WorkerVirt:    t.WorkerVirt,
		Attempt:       t.Attempt,
		ErrorMessage:  t.ErrorMessage,
		UpdatedAtUnix: t.UpdatedAtUnix,
	}
	if cp != nil {
		resp.Checkpoint = &minigridpb.CheckpointInfo{
			Step:          cp.Step,
			TotalSteps:    cp.TotalSteps,
			StateJson:     cp.StateJSON,
			SavedByWorker: cp.SavedByWorker,
			TimestampUnix: cp.TimestampUnix,
		}
	}
	return resp, nil
}

func (s *Server) GetTaskResult(ctx context.Context, req *minigridpb.GetTaskResultRequest) (*minigridpb.GetTaskResultResponse, error) {
	t, err := s.reg.GetTask(ctx, req.GetTaskId())
	if err != nil {
		if errors.Is(err, registry.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "task %s not found", req.GetTaskId())
		}
		return nil, status.Errorf(codes.Internal, "get task: %v", err)
	}

	return &minigridpb.GetTaskResultResponse{
		TaskId:           t.ID,
		Status:           middleware.ToProtoTaskStatus(t.Status),
		OutputData:       t.OutputData,
		Summary:          t.Summary,
		ExecutedByWorker: t.WorkerID,
		WorkerArch:       t.WorkerArch,
		WorkerVirt:       t.WorkerVirt,
		MigrationsCount:  t.Migrations,
		ExecutionMs:      t.ExecutionMs,
		ErrorMessage:     t.ErrorMessage,
	}, nil
}

func (s *Server) WatchTask(req *minigridpb.WatchTaskRequest, stream minigridpb.MiniGridService_WatchTaskServer) error {
	ctx := stream.Context()
	taskID := req.GetTaskId()

	// Subscribe first so no events between state read and stream start are missed.
	eventsCh, err := s.brk.SubscribeEvents(ctx, taskID)
	if err != nil {
		return status.Errorf(codes.Internal, "subscribe events: %v", err)
	}

	// Check current state in case the task already reached a terminal state before WatchTask connected.
	if t, err := s.reg.GetTask(ctx, taskID); err == nil {
		if t.Status == model.StatusCompleted || t.Status == model.StatusFailed {
			return stream.Send(toProtoEvent(model.TaskEvent{
				EventID:       uuid.NewString(),
				TaskID:        t.ID,
				Status:        t.Status,
				WorkerID:      t.WorkerID,
				WorkerArch:    t.WorkerArch,
				WorkerVirt:    t.WorkerVirt,
				Message:       t.Summary,
				TimestampUnix: t.UpdatedAtUnix,
				OutputData:    t.OutputData,
			}))
		}
	}

	// Also periodically verify task state in etcd in case a terminal event was missed during failover.
	pollTicker := time.NewTicker(2 * time.Second)
	defer pollTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-eventsCh:
			if !ok {
				return nil
			}
			if err := stream.Send(toProtoEvent(ev)); err != nil {
				return err
			}
			if ev.Status == model.StatusCompleted || ev.Status == model.StatusFailed {
				return nil
			}
		case <-pollTicker.C:
			if t, err := s.reg.GetTask(ctx, taskID); err == nil {
				if t.Status == model.StatusCompleted || t.Status == model.StatusFailed {
					_ = stream.Send(toProtoEvent(model.TaskEvent{
						EventID:       uuid.NewString(),
						TaskID:        t.ID,
						Status:        t.Status,
						WorkerID:      t.WorkerID,
						WorkerArch:    t.WorkerArch,
						WorkerVirt:    t.WorkerVirt,
						Message:       t.Summary,
						TimestampUnix: t.UpdatedAtUnix,
						OutputData:    t.OutputData,
					}))
					return nil
				}
			}
		}
	}
}

func (s *Server) SubscribeAllEvents(req *minigridpb.SubscribeEventsRequest, stream minigridpb.MiniGridService_SubscribeAllEventsServer) error {
	ctx := stream.Context()
	eventsCh, err := s.brk.SubscribeEvents(ctx, req.GetTaskIdFilter())
	if err != nil {
		return status.Errorf(codes.Internal, "subscribe events: %v", err)
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-eventsCh:
			if !ok {
				return nil
			}
			if err := stream.Send(toProtoEvent(ev)); err != nil {
				return err
			}
		}
	}
}

func (s *Server) ListWorkers(ctx context.Context, _ *minigridpb.ListWorkersRequest) (*minigridpb.ListWorkersResponse, error) {
	workers, err := s.reg.ListWorkers(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list workers: %v", err)
	}
	out := make([]*minigridpb.WorkerInfo, 0, len(workers))
	for _, w := range workers {
		out = append(out, toProtoWorker(w))
	}
	return &minigridpb.ListWorkersResponse{Workers: out}, nil
}

func (s *Server) GetClusterStatus(ctx context.Context, _ *minigridpb.GetClusterStatusRequest) (*minigridpb.GetClusterStatusResponse, error) {
	leader, _ := s.reg.CurrentLeader(ctx)
	workers, err := s.reg.ListWorkers(ctx)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list workers: %v", err)
	}

	pbWorkers := make([]*minigridpb.WorkerInfo, 0, len(workers))
	for _, w := range workers {
		pbWorkers = append(pbWorkers, toProtoWorker(w))
	}

	logs := s.auditStore.Recent(50)
	pbLogs := make([]*minigridpb.AuditLogEntry, 0, len(logs))
	for _, l := range logs {
		pbLogs = append(pbLogs, &minigridpb.AuditLogEntry{
			Method:        l.Method,
			Origin:        l.Origin,
			DurationUs:    l.DurationUs,
			Status:        l.Status,
			CoordinatorId: l.CoordinatorID,
			TimestampUnix: l.TimestampUnix,
		})
	}

	return &minigridpb.GetClusterStatusResponse{
		CoordinatorId:   s.cfg.ID,
		LeaderId:        leader.CoordinatorID,
		LeaderAddr:      leader.GRPCAddr,
		IsLeader:        s.isLeader.Load(),
		Workers:         pbWorkers,
		RecentAuditLogs: pbLogs,
	}, nil
}

func (s *Server) TriggerMigration(ctx context.Context, req *minigridpb.TriggerMigrationRequest) (*minigridpb.TriggerMigrationResponse, error) {
	if !s.isLeader.Load() {
		leaderCli, cleanup, err := s.forwardToLeader(ctx)
		if err != nil {
			return nil, err
		}
		defer cleanup()
		return leaderCli.TriggerMigration(ctx, req)
	}

	reason := req.GetReason()
	if reason == "" {
		reason = "operator_overload_trigger"
	}
	if err := s.brk.PublishControl(ctx, req.GetWorkerId(), reason); err != nil {
		return nil, status.Errorf(codes.Internal, "publish migration control: %v", err)
	}
	return &minigridpb.TriggerMigrationResponse{
		Accepted: true,
		Message:  fmt.Sprintf("migration signal dispatched to %s (%s)", req.GetWorkerId(), reason),
	}, nil
}
