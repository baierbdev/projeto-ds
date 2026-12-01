package worker

import (
	"context"
	"fmt"
	"log"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"minigrid/pkg/broker"
	"minigrid/pkg/executor"
	"minigrid/pkg/model"
	"minigrid/pkg/registry"
)

// Config configures a MiniGrid worker node.
type Config struct {
	ID           string
	Arch         string
	VirtType     string // "container" or "process-vm"
	VMRuntime    string // e.g. "python3-vm" or "jvm+python3-vm"
	Capabilities []string
	Address      string
	MaxTasks     int32
	LeaseTTLSec  int64
}

// Worker consumes persistent tasks, executes mobile code inside a virtualized runtime,
// persists checkpoints, and supports live migration on overload or shutdown.
type Worker struct {
	cfg Config
	brk broker.Broker
	reg registry.Registry

	executors map[model.TaskType]executor.Executor

	mu           sync.Mutex
	activeTaskID string
	activeCancel context.CancelCauseFunc
	activeTasks  int32
}

// New creates a new MiniGrid Worker.
func New(cfg Config, brk broker.Broker, reg registry.Registry) *Worker {
	if cfg.ID == "" {
		host, _ := os.Hostname()
		cfg.ID = "worker-" + host + "-" + uuid.NewString()[:6]
	}
	if cfg.Arch == "" {
		cfg.Arch = runtime.GOARCH
	}
	if cfg.VirtType == "" {
		cfg.VirtType = "container"
	}
	if cfg.VMRuntime == "" {
		cfg.VMRuntime = "python3-vm"
	}
	if len(cfg.Capabilities) == 0 {
		cfg.Capabilities = []string{"portable", "legacy_cli"}
	}
	if cfg.MaxTasks <= 0 {
		cfg.MaxTasks = 2
	}
	if cfg.LeaseTTLSec <= 0 {
		cfg.LeaseTTLSec = 6
	}

	execs := map[model.TaskType]executor.Executor{
		model.TaskTypePortable:  executor.NewPortableVMExecutor(),
		model.TaskTypeJVM:       executor.NewJVMExecutor(),
		model.TaskTypeLegacyCLI: executor.NewLegacyExecutor(),
	}

	return &Worker{
		cfg:       cfg,
		brk:       brk,
		reg:       reg,
		executors: execs,
	}
}

// SetExecutor overrides an executor (primarily used in tests).
func (w *Worker) SetExecutor(t model.TaskType, ex executor.Executor) {
	w.executors[t] = ex
}

func (w *Worker) queuesForWorker() []string {
	seen := map[string]bool{}
	var queues []string
	add := func(q string) {
		if !seen[q] {
			seen[q] = true
			queues = append(queues, q)
		}
	}

	for _, capName := range w.cfg.Capabilities {
		switch strings.ToLower(strings.TrimSpace(capName)) {
		case "portable":
			add(broker.QueuePortable)
			add(broker.QueueForTask(model.TaskTypePortable, w.cfg.Arch))
			add(broker.QueueForTask(model.TaskTypePortable, w.cfg.VirtType))
		case "jvm":
			add(broker.QueueJVM)
			add(broker.QueueForTask(model.TaskTypeJVM, w.cfg.Arch))
			add(broker.QueueForTask(model.TaskTypeJVM, w.cfg.VirtType))
		case "legacy_cli", "legacy":
			add(broker.QueueLegacy)
			add(broker.QueueForTask(model.TaskTypeLegacyCLI, w.cfg.Arch))
			add(broker.QueueForTask(model.TaskTypeLegacyCLI, w.cfg.VirtType))
		}
	}
	return queues
}

func (w *Worker) buildWorkerInfo() model.WorkerInfo {
	w.mu.Lock()
	active := w.activeTasks
	activeID := w.activeTaskID
	w.mu.Unlock()

	load := 0.0
	if w.cfg.MaxTasks > 0 {
		load = (float64(active) / float64(w.cfg.MaxTasks)) * 100.0
	}

	return model.WorkerInfo{
		ID:                w.cfg.ID,
		Arch:              w.cfg.Arch,
		VirtType:          w.cfg.VirtType,
		VMRuntime:         w.cfg.VMRuntime,
		Capabilities:      w.cfg.Capabilities,
		Address:           w.cfg.Address,
		MaxTasks:          w.cfg.MaxTasks,
		ActiveTasks:       active,
		LoadPercent:       load,
		ActiveTaskID:      activeID,
		RegisteredAtUnix:  model.NowUnix(),
		LastHeartbeatUnix: model.NowUnix(),
	}
}

// Run registers the worker in the naming service and processes queued tasks until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	info := w.buildWorkerInfo()
	if err := w.reg.RegisterWorker(ctx, info, w.cfg.LeaseTTLSec); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	log.Printf("[WORKER] registered id=%s arch=%s virt=%s runtime=%s caps=%v",
		w.cfg.ID, w.cfg.Arch, w.cfg.VirtType, w.cfg.VMRuntime, w.cfg.Capabilities)

	defer func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = w.reg.DeregisterWorker(cleanCtx, w.cfg.ID)
		log.Printf("[WORKER] deregistered id=%s", w.cfg.ID)
	}()

	queues := w.queuesForWorker()
	deliveries, err := w.brk.ConsumeTasks(ctx, queues)
	if err != nil {
		return fmt.Errorf("consume tasks: %w", err)
	}

	ctrlCh, err := w.brk.SubscribeControl(ctx, w.cfg.ID)
	if err != nil {
		return fmt.Errorf("subscribe control: %w", err)
	}

	// Periodic heartbeat metadata update.
	go func() {
		ticker := time.NewTicker(time.Duration(w.cfg.LeaseTTLSec)*time.Second/2 + 500*time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_ = w.reg.UpdateWorker(ctx, w.buildWorkerInfo())
			}
		}
	}()

	// Listen for overload / migration control commands.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case reason, ok := <-ctrlCh:
				if !ok {
					return
				}
				log.Printf("[WORKER] received migration control signal on id=%s reason=%s", w.cfg.ID, reason)
				w.TriggerMigration(reason)
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return nil
		case del, ok := <-deliveries:
			if !ok {
				return nil
			}
			w.handleDelivery(ctx, del)
		}
	}
}

// TriggerMigration interrupts any active task cleanly so it checkpoints and migrates to another node.
func (w *Worker) TriggerMigration(reason string) {
	w.mu.Lock()
	cancel := w.activeCancel
	w.mu.Unlock()
	if cancel != nil {
		cancel(fmt.Errorf("migration requested: %s", reason))
	}
}

func (w *Worker) handleDelivery(parentCtx context.Context, del broker.Delivery) {
	msg := del.Message

	// Avoid executing already-completed or failed tasks.
	existing, err := w.reg.GetTask(parentCtx, msg.TaskID)
	if err == nil && (existing.Status == model.StatusCompleted || existing.Status == model.StatusFailed) {
		_ = del.Ack()
		return
	}

	claimed, err := w.reg.ClaimTask(parentCtx, msg.TaskID, w.cfg.ID, msg.Attempt)
	if err != nil {
		_ = del.Nack(true)
		return
	}
	if !claimed {
		// Another worker currently holds the claim lease; wait briefly and requeue in case it crashes.
		select {
		case <-parentCtx.Done():
			_ = del.Nack(true)
			return
		case <-time.After(1500 * time.Millisecond):
			_ = del.Nack(true)
			return
		}
	}

	taskCtx, taskCancel := context.WithCancelCause(parentCtx)
	w.mu.Lock()
	w.activeTaskID = msg.TaskID
	w.activeCancel = taskCancel
	w.activeTasks = 1
	w.mu.Unlock()

	_ = w.reg.UpdateWorker(parentCtx, w.buildWorkerInfo())

	defer func() {
		taskCancel(nil)
		w.mu.Lock()
		w.activeTaskID = ""
		w.activeCancel = nil
		w.activeTasks = 0
		w.mu.Unlock()

		updateCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = w.reg.UpdateWorker(updateCtx, w.buildWorkerInfo())
		cancel()
	}()

	resumeCP, _ := w.reg.GetCheckpoint(parentCtx, msg.TaskID)

	startTime := time.Now()
	taskRecord := existing
	if taskRecord.ID == "" {
		taskRecord = model.Task{
			ID:            msg.TaskID,
			Name:          msg.Name,
			Type:          msg.Type,
			Code:          msg.Code,
			InputData:     msg.InputData,
			Params:        msg.Params,
			TargetHint:    msg.TargetHint,
			CreatedAtUnix: msg.EnqueuedAt,
		}
	}
	taskRecord.Status = model.StatusRunning
	taskRecord.WorkerID = w.cfg.ID
	taskRecord.WorkerArch = w.cfg.Arch
	taskRecord.WorkerVirt = w.cfg.VirtType
	taskRecord.Attempt = msg.Attempt
	taskRecord.Checkpoint = resumeCP
	taskRecord.UpdatedAtUnix = model.NowUnix()
	_ = w.reg.SaveTask(parentCtx, taskRecord)

	startMsg := fmt.Sprintf("Task running on %s (%s / %s)", w.cfg.ID, w.cfg.Arch, w.cfg.VirtType)
	var startStep, totalSteps int32
	if resumeCP != nil {
		startStep = resumeCP.Step
		totalSteps = resumeCP.TotalSteps
		startMsg = fmt.Sprintf("Resumed from checkpoint step %d/%d on %s (%s / %s)",
			resumeCP.Step, resumeCP.TotalSteps, w.cfg.ID, w.cfg.Arch, w.cfg.VirtType)
	}
	w.emitEvent(parentCtx, model.TaskEvent{
		EventID:       uuid.NewString(),
		TaskID:        msg.TaskID,
		Status:        model.StatusRunning,
		WorkerID:      w.cfg.ID,
		WorkerArch:    w.cfg.Arch,
		WorkerVirt:    w.cfg.VirtType,
		Step:          startStep,
		TotalSteps:    totalSteps,
		Message:       startMsg,
		TimestampUnix: model.NowUnix(),
	})

	execImpl, ok := w.executors[msg.Type]
	if !ok {
		execImpl = w.executors[model.TaskTypePortable]
	}

	res, execErr := execImpl.Execute(taskCtx, executor.ExecutionRequest{
		TaskID:     msg.TaskID,
		Code:       msg.Code,
		InputData:  msg.InputData,
		Params:     msg.Params,
		Checkpoint: resumeCP,
		WorkerID:   w.cfg.ID,
		WorkerArch: w.cfg.Arch,
		WorkerVirt: w.cfg.VirtType,
		OnCheckpoint: func(cbCtx context.Context, cp model.Checkpoint) error {
			saveCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := w.reg.SaveCheckpoint(saveCtx, msg.TaskID, cp); err != nil {
				return err
			}
			taskRecord.Status = model.StatusCheckpointed
			taskRecord.Checkpoint = &cp
			taskRecord.UpdatedAtUnix = model.NowUnix()
			_ = w.reg.SaveTask(saveCtx, taskRecord)

			w.emitEvent(saveCtx, model.TaskEvent{
				EventID:       uuid.NewString(),
				TaskID:        msg.TaskID,
				Status:        model.StatusCheckpointed,
				WorkerID:      w.cfg.ID,
				WorkerArch:    w.cfg.Arch,
				WorkerVirt:    w.cfg.VirtType,
				Step:          cp.Step,
				TotalSteps:    cp.TotalSteps,
				Message:       fmt.Sprintf("Checkpoint %d/%d saved on %s", cp.Step, cp.TotalSteps, w.cfg.ID),
				TimestampUnix: model.NowUnix(),
			})
			return nil
		},
	})

	// Handle graceful migration (overload trigger or graceful shutdown).
	if execErr != nil && (execErr == executor.ErrTaskMigrated || taskCtx.Err() != nil) {
		cause := context.Cause(taskCtx)
		reason := "worker shutdown or overload"
		if cause != nil {
			reason = cause.Error()
		}

		migCtx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()

		latestCP, _ := w.reg.GetCheckpoint(migCtx, msg.TaskID)
		taskRecord.Status = model.StatusMigrated
		taskRecord.Migrations++
		taskRecord.Attempt++
		taskRecord.Checkpoint = latestCP
		taskRecord.UpdatedAtUnix = model.NowUnix()
		_ = w.reg.SaveTask(migCtx, taskRecord)

		var cpStep, cpTotal int32
		if latestCP != nil {
			cpStep = latestCP.Step
			cpTotal = latestCP.TotalSteps
		}
		w.emitEvent(migCtx, model.TaskEvent{
			EventID:       uuid.NewString(),
			TaskID:        msg.TaskID,
			Status:        model.StatusMigrated,
			WorkerID:      w.cfg.ID,
			WorkerArch:    w.cfg.Arch,
			WorkerVirt:    w.cfg.VirtType,
			Step:          cpStep,
			TotalSteps:    cpTotal,
			Message:       fmt.Sprintf("Task migrating from %s (%s) at step %d/%d", w.cfg.ID, reason, cpStep, cpTotal),
			TimestampUnix: model.NowUnix(),
		})

		_ = w.reg.ReleaseClaim(migCtx, msg.TaskID, w.cfg.ID)

		requeueMsg := msg
		requeueMsg.Attempt = taskRecord.Attempt
		requeueMsg.EnqueuedAt = model.NowUnix()
		if requeueMsg.Type == model.TaskTypePortable {
			// Allow any surviving heterogeneous worker (e.g. arm64 or process-vm) to rescue the task.
			requeueMsg.TargetHint = ""
		}
		if err := w.brk.PublishTask(migCtx, requeueMsg); err != nil {
			_ = del.Nack(true)
			return
		}
		_ = del.Ack()
		log.Printf("[WORKER] migrated task=%s from=%s step=%d/%d", msg.TaskID, w.cfg.ID, cpStep, cpTotal)
		return
	}

	// Handle execution failure.
	if execErr != nil {
		failCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		taskRecord.Status = model.StatusFailed
		taskRecord.ErrorMessage = execErr.Error()
		taskRecord.ExecutionMs = time.Since(startTime).Milliseconds()
		taskRecord.UpdatedAtUnix = model.NowUnix()
		_ = w.reg.SaveTask(failCtx, taskRecord)
		_ = w.reg.ReleaseClaim(failCtx, msg.TaskID, w.cfg.ID)

		w.emitEvent(failCtx, model.TaskEvent{
			EventID:       uuid.NewString(),
			TaskID:        msg.TaskID,
			Status:        model.StatusFailed,
			WorkerID:      w.cfg.ID,
			WorkerArch:    w.cfg.Arch,
			WorkerVirt:    w.cfg.VirtType,
			Message:       fmt.Sprintf("Task failed on %s: %v", w.cfg.ID, execErr),
			TimestampUnix: model.NowUnix(),
		})
		_ = del.Ack()
		return
	}

	// Handle successful completion.
	doneCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	taskRecord.Status = model.StatusCompleted
	taskRecord.OutputData = res.OutputData
	taskRecord.Summary = res.Summary
	taskRecord.ExecutionMs += time.Since(startTime).Milliseconds()
	taskRecord.UpdatedAtUnix = model.NowUnix()
	_ = w.reg.SaveTask(doneCtx, taskRecord)
	_ = w.reg.ReleaseClaim(doneCtx, msg.TaskID, w.cfg.ID)

	w.emitEvent(doneCtx, model.TaskEvent{
		EventID:       uuid.NewString(),
		TaskID:        msg.TaskID,
		Status:        model.StatusCompleted,
		WorkerID:      w.cfg.ID,
		WorkerArch:    w.cfg.Arch,
		WorkerVirt:    w.cfg.VirtType,
		Message:       fmt.Sprintf("Task completed on %s (%s / %s): %s", w.cfg.ID, w.cfg.Arch, w.cfg.VirtType, res.Summary),
		TimestampUnix: model.NowUnix(),
		OutputData:    res.OutputData,
	})
	_ = del.Ack()
	log.Printf("[WORKER] completed task=%s on=%s arch=%s virt=%s", msg.TaskID, w.cfg.ID, w.cfg.Arch, w.cfg.VirtType)
}

func (w *Worker) emitEvent(ctx context.Context, ev model.TaskEvent) {
	if err := w.brk.PublishEvent(ctx, ev); err != nil {
		log.Printf("[WORKER] failed to publish event task=%s status=%s: %v", ev.TaskID, ev.Status, err)
	}
}
