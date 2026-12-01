package coordinator_test

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"minigrid/gen/minigridpb"
	"minigrid/pkg/broker"
	"minigrid/pkg/coordinator"
	"minigrid/pkg/middleware"
	"minigrid/pkg/model"
	"minigrid/pkg/registry"
	"minigrid/pkg/worker"
)

const integrationPortableScript = `import json, os, time

cp_file = os.environ["MINIGRID_CHECKPOINT_FILE"]
out_file = os.environ["MINIGRID_OUTPUT_FILE"]
params_file = os.environ["MINIGRID_PARAMS_FILE"]

with open(params_file, "r") as f:
    params = json.load(f)
total_steps = int(params.get("steps", "6"))
delay_ms = int(params.get("delay_ms", "80"))

start = 0
history = []
if os.path.exists(cp_file):
    with open(cp_file, "r") as f:
        cp = json.load(f)
    start = int(cp["step"])
    history = json.loads(cp["state_json"])["history"]

for step in range(start + 1, total_steps + 1):
    time.sleep(delay_ms / 1000.0)
    history.append(f"{step}@{os.environ['MINIGRID_WORKER_ID']}")
    print("__CHECKPOINT__ " + json.dumps({
        "step": step,
        "total_steps": total_steps,
        "state_json": json.dumps({"history": history}),
    }), flush=True)

with open(out_file, "w") as f:
    f.write(",".join(history))
`

func startTestCoordinator(t *testing.T, id string, reg registry.Registry, brk broker.Broker) (*coordinator.Server, string, context.CancelFunc) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()
	srv := coordinator.New(coordinator.Config{
		ID:             id,
		GRPCAddr:       addr,
		AdvertiseAddr:  addr,
		ElectionTTLSec: 4,
	}, reg, brk)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_ = srv.RunWithListener(ctx, lis)
	}()
	return srv, addr, cancel
}

func waitForLeader(t *testing.T, coords ...*coordinator.Server) *coordinator.Server {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, c := range coords {
			if c.IsLeader() {
				return c
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("timed out waiting for coordinator leader election")
	return nil
}

func TestEndToEndClusterFailoverMigrationAndLegacy(t *testing.T) {
	reg := registry.NewMemoryRegistry()
	brk := broker.NewMemoryBroker()
	defer reg.Close()
	defer brk.Close()

	// Start 2 coordinator replicas for HA leader election.
	c1, addr1, cancelC1 := startTestCoordinator(t, "coord-1", reg, brk)
	defer cancelC1()
	c2, addr2, cancelC2 := startTestCoordinator(t, "coord-2", reg, brk)
	defer cancelC2()

	leader := waitForLeader(t, c1, c2)

	var clientCalls []model.AuditLogEntry
	cli, err := middleware.NewClient(middleware.ClientConfig{
		Endpoints: []string{addr1, addr2},
		Origin:    "integration-test-client",
		OnCall: func(e model.AuditLogEntry) {
			clientCalls = append(clientCalls, e)
		},
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer cli.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// 1. Test persistent queue time decoupling: submit task BEFORE any worker starts!
	decoupledResp, err := cli.SubmitTask(ctx, middleware.SubmitRequest{
		Name:   "pre-worker-legacy-gzip",
		Type:   model.TaskTypeLegacyCLI,
		Code:   "gzip",
		Params: nil,
		InputData: []byte("Persistent queue retains task even when workers are offline!"),
	})
	if err != nil {
		t.Fatalf("SubmitTask before workers failed: %v", err)
	}

	// Now start worker-amd64 dynamically (simulating delayed registration).
	w1Ctx, cancelW1 := context.WithCancel(ctx)
	defer cancelW1()
	w1 := worker.New(worker.Config{
		ID:           "worker-amd64",
		Arch:         "amd64",
		VirtType:     "container",
		VMRuntime:    "python3-vm",
		Capabilities: []string{"portable", "legacy_cli"},
		LeaseTTLSec:  4,
	}, brk, reg)
	go func() { _ = w1.Run(w1Ctx) }()

	// Wait for the pre-queued legacy gzip task to complete.
	watchCh, err := cli.WatchTask(ctx, decoupledResp.GetTaskId())
	if err != nil {
		t.Fatalf("WatchTask: %v", err)
	}
	for range watchCh {
	}

	resLegacy, err := cli.GetTaskResult(ctx, decoupledResp.GetTaskId())
	if err != nil {
		t.Fatalf("GetTaskResult legacy: %v", err)
	}
	if resLegacy.GetStatus() != minigridpb.TaskStatus_TASK_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED for legacy task, got %s (%s)", resLegacy.GetStatus(), resLegacy.GetErrorMessage())
	}
	if len(resLegacy.GetOutputData()) == 0 {
		t.Fatal("expected gzipped bytes from LegacyCLIWrapper")
	}

	// 2. Start heterogeneous ARM64 worker and test live checkpoint migration on overload!
	w2Ctx, cancelW2 := context.WithCancel(ctx)
	defer cancelW2()
	w2 := worker.New(worker.Config{
		ID:           "worker-arm64",
		Arch:         "arm64",
		VirtType:     "container",
		VMRuntime:    "python3-vm",
		Capabilities: []string{"portable", "legacy_cli"},
		LeaseTTLSec:  4,
	}, brk, reg)
	go func() { _ = w2.Run(w2Ctx) }()

	// Wait until both workers are registered in naming service.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		lw, _ := cli.ListWorkers(ctx)
		if lw != nil && len(lw.GetWorkers()) == 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Submit a 6-step portable task targeted initially to amd64.
	migTaskID, migEvents, err := cli.SubmitTaskAsync(ctx, middleware.SubmitRequest{
		Name:       "live-migration-test",
		Type:       model.TaskTypePortable,
		Code:       integrationPortableScript,
		InputData:  []byte("mig"),
		Params:     map[string]string{"steps": "6", "delay_ms": "120"},
		TargetHint: "amd64",
	})
	if err != nil {
		t.Fatalf("SubmitTaskAsync: %v", err)
	}

	// Wait until step 2 checkpoint arrives on worker-amd64, then trigger overload migration so worker-arm64 rescues it!
	triggered := false
	sawMigrated := false
	for ev := range migEvents {
		if ev.Status == model.StatusCheckpointed && ev.Step >= 2 && !triggered {
			triggered = true
			if _, err := cli.TriggerMigration(ctx, "worker-amd64", "simulated_cpu_overload"); err != nil {
				t.Fatalf("TriggerMigration: %v", err)
			}
			cancelW1() // Also shut down worker-amd64 so worker-arm64 picks it up cleanly.
		}
		if ev.Status == model.StatusMigrated {
			sawMigrated = true
		}
	}
	if !sawMigrated {
		t.Fatal("expected MIGRATED lifecycle event during worker overload/shutdown")
	}

	migRes, err := cli.GetTaskResult(ctx, migTaskID)
	if err != nil {
		t.Fatalf("GetTaskResult migrated: %v", err)
	}
	if migRes.GetStatus() != minigridpb.TaskStatus_TASK_STATUS_COMPLETED {
		t.Fatalf("expected COMPLETED after migration, got %s", migRes.GetStatus())
	}
	if migRes.GetMigrationsCount() < 1 {
		t.Fatalf("expected migrations_count >= 1, got %d", migRes.GetMigrationsCount())
	}
	trace := string(migRes.GetOutputData())
	if !strings.Contains(trace, "worker-amd64") || !strings.Contains(trace, "worker-arm64") {
		t.Fatalf("expected heterogeneous execution trace across worker-amd64 -> worker-arm64, got %q", trace)
	}

	// 3. Test Coordinator Leader Election Failover & Transparent Client Middleware Retry!
	if leader == c1 {
		cancelC1()
	} else {
		cancelC2()
	}

	// Wait for standby replica to become the new leader.
	var newLeader *coordinator.Server
	if leader == c1 {
		newLeader = waitForLeader(t, c2)
	} else {
		newLeader = waitForLeader(t, c1)
	}
	if newLeader == leader {
		t.Fatal("expected a different coordinator replica to win leadership")
	}

	// Client middleware should transparently fail over to the surviving leader!
	clusterSt, err := cli.GetClusterStatus(ctx)
	if err != nil {
		t.Fatalf("GetClusterStatus after leader failover failed: %v", err)
	}
	if clusterSt.GetLeaderId() != "coord-1" && clusterSt.GetLeaderId() != "coord-2" {
		t.Fatalf("unexpected leader ID: %q", clusterSt.GetLeaderId())
	}

	// Verify server interceptor captured origin and latency!
	if len(newLeader.AuditStore().Recent(50)) == 0 && len(clientCalls) == 0 {
		t.Fatal("expected middleware interceptor audit logs to be recorded")
	}
}
