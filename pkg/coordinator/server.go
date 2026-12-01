package coordinator

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"minigrid/gen/minigridpb"
	"minigrid/pkg/broker"
	"minigrid/pkg/middleware"
	"minigrid/pkg/model"
	"minigrid/pkg/registry"
)

// Config configures a MiniGrid Coordinator replica.
type Config struct {
	ID             string
	GRPCAddr       string
	AdvertiseAddr  string
	ElectionTTLSec int
}

// Server implements the MiniGrid Coordinator with HA leader election,
// gRPC service exposure, interceptor auditing, and failure-driven task migration.
type Server struct {
	minigridpb.UnimplementedMiniGridServiceServer

	cfg        Config
	reg        registry.Registry
	brk        broker.Broker
	auditStore *middleware.AuditStore

	isLeader atomic.Bool
	grpcSrv  *grpc.Server

	mu         sync.Mutex
	knownNodes map[string]model.WorkerInfo
}

// New creates a new Coordinator Server.
func New(cfg Config, reg registry.Registry, brk broker.Broker) *Server {
	if cfg.ID == "" {
		cfg.ID = "coord-" + uuid.NewString()[:6]
	}
	if cfg.GRPCAddr == "" {
		cfg.GRPCAddr = ":50051"
	}
	if cfg.AdvertiseAddr == "" {
		cfg.AdvertiseAddr = cfg.GRPCAddr
	}
	if cfg.ElectionTTLSec <= 0 {
		cfg.ElectionTTLSec = 6
	}

	auditStore := middleware.NewAuditStore(200)
	s := &Server{
		cfg:        cfg,
		reg:        reg,
		brk:        brk,
		auditStore: auditStore,
		knownNodes: make(map[string]model.WorkerInfo),
	}

	s.grpcSrv = grpc.NewServer(
		grpc.UnaryInterceptor(middleware.UnaryServerInterceptor(cfg.ID, auditStore)),
		grpc.StreamInterceptor(middleware.StreamServerInterceptor(cfg.ID, auditStore)),
	)
	minigridpb.RegisterMiniGridServiceServer(s.grpcSrv, s)
	return s
}

// AuditStore exposes the server's intercepted call log store.
func (s *Server) AuditStore() *middleware.AuditStore {
	return s.auditStore
}

// IsLeader returns true if this replica currently holds cluster leadership.
func (s *Server) IsLeader() bool {
	return s.isLeader.Load()
}

// Run starts the gRPC listener and participates in leader election until ctx is cancelled.
func (s *Server) Run(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.GRPCAddr, err)
	}
	return s.RunWithListener(ctx, lis)
}

// RunWithListener serves gRPC on an existing net.Listener (useful for tests on :0) and campaigns for leader.
func (s *Server) RunWithListener(ctx context.Context, lis net.Listener) error {
	errCh := make(chan error, 1)
	go func() {
		log.Printf("[COORDINATOR] gRPC listening id=%s addr=%s advertise=%s", s.cfg.ID, lis.Addr().String(), s.cfg.AdvertiseAddr)
		if err := s.grpcSrv.Serve(lis); err != nil {
			errCh <- err
		}
	}()

	go func() {
		<-ctx.Done()
		s.grpcSrv.GracefulStop()
	}()

	leaderInfo := registry.LeaderInfo{
		CoordinatorID: s.cfg.ID,
		GRPCAddr:      s.cfg.AdvertiseAddr,
	}

	electErr := s.reg.CampaignLeader(ctx, leaderInfo, s.cfg.ElectionTTLSec, func(leaderCtx context.Context) {
		s.isLeader.Store(true)
		defer s.isLeader.Store(false)

		log.Printf("[COORDINATOR] ELECTED LEADER id=%s addr=%s", s.cfg.ID, s.cfg.AdvertiseAddr)
		s.runLeaderLoops(leaderCtx)
		log.Printf("[COORDINATOR] STEPPED DOWN LEADER id=%s", s.cfg.ID)
	})

	select {
	case err := <-errCh:
		return err
	default:
	}
	if ctx.Err() != nil {
		return nil
	}
	return electErr
}

func (s *Server) runLeaderLoops(leaderCtx context.Context) {
	// Snapshot currently registered workers on election.
	if workers, err := s.reg.ListWorkers(leaderCtx); err == nil {
		s.mu.Lock()
		for _, w := range workers {
			s.knownNodes[w.ID] = w
		}
		s.mu.Unlock()
	}

	wch, err := s.reg.WatchWorkers(leaderCtx)
	if err != nil {
		log.Printf("[COORDINATOR] watch workers failed: %v", err)
		<-leaderCtx.Done()
		return
	}

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-leaderCtx.Done():
			return
		case ev, ok := <-wch:
			if !ok {
				return
			}
			switch ev.Type {
			case registry.WorkerPut:
				s.mu.Lock()
				_, existed := s.knownNodes[ev.ID]
				s.knownNodes[ev.ID] = ev.Worker
				s.mu.Unlock()
				if !existed {
					log.Printf("[COORDINATOR] absorbed new worker id=%s arch=%s virt=%s caps=%v",
						ev.Worker.ID, ev.Worker.Arch, ev.Worker.VirtType, ev.Worker.Capabilities)
				}
			case registry.WorkerDelete:
				s.mu.Lock()
				delete(s.knownNodes, ev.ID)
				s.mu.Unlock()
				log.Printf("[COORDINATOR] worker lost/expired id=%s; checking orphaned tasks", ev.ID)
				s.migrateOrphanedTasks(leaderCtx, ev.ID)
			}
		case <-ticker.C:
			s.reconcileOrphanedTasks(leaderCtx)
		}
	}
}

func (s *Server) migrateOrphanedTasks(ctx context.Context, deadWorkerID string) {
	tasks, err := s.reg.ListTasks(ctx)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if (t.Status == model.StatusRunning || t.Status == model.StatusCheckpointed) && t.WorkerID == deadWorkerID {
			s.migrateTaskFromDeadWorker(ctx, t, deadWorkerID)
		}
	}
}

func (s *Server) reconcileOrphanedTasks(ctx context.Context) {
	workers, err := s.reg.ListWorkers(ctx)
	if err != nil {
		return
	}
	alive := make(map[string]bool, len(workers))
	for _, w := range workers {
		alive[w.ID] = true
	}

	tasks, err := s.reg.ListTasks(ctx)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if (t.Status == model.StatusRunning || t.Status == model.StatusCheckpointed) && t.WorkerID != "" && !alive[t.WorkerID] {
			s.migrateTaskFromDeadWorker(ctx, t, t.WorkerID)
		}
	}
}

func (s *Server) migrateTaskFromDeadWorker(ctx context.Context, t model.Task, deadWorkerID string) {
	cp, _ := s.reg.GetCheckpoint(ctx, t.ID)

	t.Status = model.StatusMigrated
	t.Migrations++
	t.Attempt++
	t.Checkpoint = cp
	t.WorkerID = ""
	t.UpdatedAtUnix = model.NowUnix()
	if err := s.reg.SaveTask(ctx, t); err != nil {
		log.Printf("[COORDINATOR] failed to mark task %s migrated: %v", t.ID, err)
		return
	}

	var step, total int32
	if cp != nil {
		step = cp.Step
		total = cp.TotalSteps
	}

	_ = s.brk.PublishEvent(ctx, model.TaskEvent{
		EventID:       uuid.NewString(),
		TaskID:        t.ID,
		Status:        model.StatusMigrated,
		WorkerID:      deadWorkerID,
		Step:          step,
		TotalSteps:    total,
		Message:       fmt.Sprintf("Coordinator detected worker %s failure; migrating task from checkpoint %d/%d", deadWorkerID, step, total),
		TimestampUnix: model.NowUnix(),
	})

	targetHint := t.TargetHint
	if t.Type == model.TaskTypePortable {
		targetHint = ""
	}
	msg := model.TaskMessage{
		TaskID:     t.ID,
		Name:       t.Name,
		Type:       t.Type,
		Code:       t.Code,
		InputData:  t.InputData,
		Params:     t.Params,
		TargetHint: targetHint,
		Attempt:    t.Attempt,
		EnqueuedAt: model.NowUnix(),
	}
	if err := s.brk.PublishTask(ctx, msg); err != nil {
		log.Printf("[COORDINATOR] failed to re-enqueue orphaned task %s: %v", t.ID, err)
		return
	}
	log.Printf("[COORDINATOR] migrated orphaned task=%s from dead worker=%s at checkpoint=%d/%d",
		t.ID, deadWorkerID, step, total)
}

func (s *Server) forwardToLeader(ctx context.Context) (minigridpb.MiniGridServiceClient, func(), error) {
	leader, err := s.reg.CurrentLeader(ctx)
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "no active leader elected yet: %v", err)
	}
	if leader.CoordinatorID == s.cfg.ID || leader.GRPCAddr == "" || leader.GRPCAddr == s.cfg.AdvertiseAddr {
		return nil, nil, status.Error(codes.Unavailable, "leader transition in progress")
	}
	cc, err := grpc.NewClient(leader.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, status.Errorf(codes.Unavailable, "dial leader %s: %v", leader.GRPCAddr, err)
	}
	return minigridpb.NewMiniGridServiceClient(cc), func() { _ = cc.Close() }, nil
}
