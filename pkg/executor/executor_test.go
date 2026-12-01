package executor_test

import (
	"context"
	"encoding/json"
	"errors"
	"os/exec"
	"strings"
	"testing"

	"minigrid/pkg/executor"
	"minigrid/pkg/model"
)

const testPortableScript = `import json, os, time

cp_file = os.environ["MINIGRID_CHECKPOINT_FILE"]
out_file = os.environ["MINIGRID_OUTPUT_FILE"]
with open(os.environ["MINIGRID_INPUT_FILE"], "r") as f:
    prefix = f.read()

start = 0
trace = []
if os.path.exists(cp_file):
    with open(cp_file, "r") as f:
        cp = json.load(f)
    start = int(cp["step"])
    trace = json.loads(cp["state_json"])["trace"]

for step in range(start + 1, 5):
    time.sleep(0.05)
    trace.append(f"{step}:{os.environ['MINIGRID_ARCH']}")
    print("__CHECKPOINT__ " + json.dumps({
        "step": step,
        "total_steps": 4,
        "state_json": json.dumps({"trace": trace}),
    }), flush=True)

with open(out_file, "w") as f:
    f.write(prefix + "|" + ",".join(trace))
`

func TestPortableVMExecutorCheckpointAndMigrateResume(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}

	execVM := executor.NewPortableVMExecutor()
	ctx, cancel := context.WithCancel(context.Background())

	var savedCP *model.Checkpoint
	_, err := execVM.Execute(ctx, executor.ExecutionRequest{
		TaskID:     "t-mig-1",
		Code:       testPortableScript,
		InputData:  []byte("data"),
		WorkerID:   "worker-amd64",
		WorkerArch: "amd64",
		WorkerVirt: "container",
		OnCheckpoint: func(_ context.Context, cp model.Checkpoint) error {
			copied := cp
			savedCP = &copied
			if cp.Step == 2 {
				cancel() // Simulate migration interruption at step 2/4.
			}
			return nil
		},
	})
	if !errors.Is(err, executor.ErrTaskMigrated) {
		t.Fatalf("expected ErrTaskMigrated, got %v", err)
	}
	if savedCP == nil || savedCP.Step != 2 {
		t.Fatalf("expected checkpoint at step 2, got %+v", savedCP)
	}

	// Resume on a heterogeneous destination worker (ARM64).
	res, err := execVM.Execute(context.Background(), executor.ExecutionRequest{
		TaskID:     "t-mig-1",
		Code:       testPortableScript,
		InputData:  []byte("data"),
		Checkpoint: savedCP,
		WorkerID:   "worker-arm64",
		WorkerArch: "arm64",
		WorkerVirt: "container",
	})
	if err != nil {
		t.Fatalf("resume failed: %v", err)
	}

	got := string(res.OutputData)
	want := "data|1:amd64,2:amd64,3:arm64,4:arm64"
	if got != want {
		t.Fatalf("unexpected resumed output: got %q, want %q", got, want)
	}
}

const testJVMCode = `import java.nio.file.*;
public class MobileTask {
    public static void main(String[] args) throws Exception {
        String in = Files.readString(Paths.get(System.getenv("MINIGRID_INPUT_FILE")));
        System.out.println("__CHECKPOINT__ {\"step\":1,\"total_steps\":1,\"state_json\":\"{\\\"done\\\":true}\"}");
        System.out.flush();
        Files.writeString(Paths.get(System.getenv("MINIGRID_OUTPUT_FILE")),
            "jvm:" + System.getenv("MINIGRID_VIRT") + ":" + in.toUpperCase());
    }
}
`

func TestJVMExecutorProcessVM(t *testing.T) {
	if _, err := exec.LookPath("javac"); err != nil {
		t.Skip("javac not installed")
	}
	if _, err := exec.LookPath("java"); err != nil {
		t.Skip("java not installed")
	}

	jvm := executor.NewJVMExecutor()
	var checkpoints int
	res, err := jvm.Execute(context.Background(), executor.ExecutionRequest{
		TaskID:     "t-jvm-1",
		Code:       testJVMCode,
		InputData:  []byte("hello-vm"),
		WorkerID:   "worker-vm-host",
		WorkerArch: "amd64",
		WorkerVirt: "process-vm",
		OnCheckpoint: func(_ context.Context, cp model.Checkpoint) error {
			checkpoints++
			return nil
		},
	})
	if err != nil {
		t.Fatalf("JVM execution failed: %v", err)
	}
	if checkpoints != 1 {
		t.Fatalf("expected 1 checkpoint, got %d", checkpoints)
	}
	out := string(res.OutputData)
	if !strings.Contains(out, "jvm:process-vm:HELLO-VM") {
		t.Fatalf("unexpected JVM output: %q", out)
	}
	var _ = json.Valid
}
