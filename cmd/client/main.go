package main

import (
	"context"
	"encoding/base64"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"minigrid/gen/minigridpb"
	"minigrid/pkg/middleware"
	"minigrid/pkg/model"
)

const defaultPortableCode = `import json, os, time, hashlib

input_file = os.environ["MINIGRID_INPUT_FILE"]
cp_file = os.environ["MINIGRID_CHECKPOINT_FILE"]
out_file = os.environ["MINIGRID_OUTPUT_FILE"]
params_file = os.environ["MINIGRID_PARAMS_FILE"]

with open(input_file, "rb") as f:
    raw_input = f.read()

with open(params_file, "r") as f:
    params = json.load(f)

total_steps = int(params.get("steps", "8"))
delay_ms = int(params.get("delay_ms", "500"))

start_step = 0
acc = 0
history = []

if os.path.exists(cp_file):
    with open(cp_file, "r") as f:
        cp = json.load(f)
    start_step = int(cp.get("step", 0))
    state = json.loads(cp.get("state_json", "{}"))
    acc = int(state.get("acc", 0))
    history = state.get("history", [])

seed = int(hashlib.sha256(raw_input).hexdigest()[:8], 16)

for step in range(start_step + 1, total_steps + 1):
    time.sleep(delay_ms / 1000.0)
    acc += (seed % 97) * step + len(raw_input)
    history.append(f"s{step}@{os.environ.get('MINIGRID_WORKER_ID','?')}/{os.environ.get('MINIGRID_ARCH','?')}")
    state_json = json.dumps({"acc": acc, "history": history})
    print("__CHECKPOINT__ " + json.dumps({
        "step": step,
        "total_steps": total_steps,
        "state_json": state_json,
    }), flush=True)

result = {
    "task_id": os.environ["MINIGRID_TASK_ID"],
    "runtime": "portable-python-vm",
    "final_accumulator": acc,
    "steps_completed": total_steps,
    "execution_trace": history,
    "finished_on_worker": os.environ.get("MINIGRID_WORKER_ID"),
    "finished_on_arch": os.environ.get("MINIGRID_ARCH"),
    "finished_on_virt": os.environ.get("MINIGRID_VIRT"),
}
with open(out_file, "w") as f:
    json.dump(result, f, indent=2)
`

const defaultJVMCode = `import java.io.*;
import java.nio.file.*;
import java.util.regex.*;

public class MobileTask {
    public static void main(String[] args) throws Exception {
        String inputFile = System.getenv("MINIGRID_INPUT_FILE");
        String cpFile = System.getenv("MINIGRID_CHECKPOINT_FILE");
        String outFile = System.getenv("MINIGRID_OUTPUT_FILE");
        String workerId = System.getenv("MINIGRID_WORKER_ID");
        String arch = System.getenv("MINIGRID_ARCH");
        String virt = System.getenv("MINIGRID_VIRT");

        byte[] input = Files.readAllBytes(Paths.get(inputFile));
        int totalSteps = 5;
        int startStep = 0;
        long acc = 0;

        File cp = new File(cpFile);
        if (cp.exists()) {
            String cpRaw = Files.readString(cp.toPath());
            Matcher ms = Pattern.compile("\"step\"\\s*:\\s*(\\d+)").matcher(cpRaw);
            if (ms.find()) startStep = Integer.parseInt(ms.group(1));
            Matcher ma = Pattern.compile("acc=(\\d+)").matcher(cpRaw);
            if (ma.find()) acc = Long.parseLong(ma.group(1));
        }

        long base = 0;
        for (byte b : input) base += (b & 0xFF);

        for (int step = startStep + 1; step <= totalSteps; step++) {
            Thread.sleep(350);
            acc += (base + 17L * step) * step;
            String state = "acc=" + acc;
            System.out.println("__CHECKPOINT__ {\"step\":" + step + ",\"total_steps\":" + totalSteps + ",\"state_json\":\"{\\\"state\\\":\\\"" + state + "\\\"}\"}");
            System.out.flush();
        }

        String result = String.format(
            "{\"runtime\":\"jvm-process-vm\",\"java_version\":\"%s\",\"jvm_name\":\"%s\",\"worker\":\"%s\",\"arch\":\"%s\",\"virt\":\"%s\",\"accumulator\":%d,\"input_bytes\":%d}",
            System.getProperty("java.version"),
            System.getProperty("java.vm.name"),
            workerId, arch, virt, acc, input.length
        );
        Files.writeString(Paths.get(outFile), result);
    }
}
`

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func main() {
	coords := flag.String("coordinators", envOrDefault("COORDINATORS", "localhost:50051,localhost:50052"), "Comma-separated coordinator gRPC endpoints")
	origin := flag.String("origin", envOrDefault("MINIGRID_ORIGIN", "cli-client"), "Client origin identifier for middleware interceptor")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		printUsage()
		os.Exit(1)
	}

	endpoints := strings.Split(*coords, ",")
	client, err := middleware.NewClient(middleware.ClientConfig{
		Endpoints: endpoints,
		Origin:    *origin,
		OnCall: func(e model.AuditLogEntry) {
			log.Printf("[CLIENT-INTERCEPTOR] method=%s origin=%s latency=%dus status=%s",
				e.Method, e.Origin, e.DurationUs, e.Status)
		},
	})
	if err != nil {
		log.Fatalf("init client: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cmd := args[0]
	rest := args[1:]

	switch cmd {
	case "submit-portable":
		fs := flag.NewFlagSet("submit-portable", flag.ExitOnError)
		name := fs.String("name", "portable-compute", "Task name")
		steps := fs.String("steps", "8", "Number of checkpoint steps")
		delay := fs.String("delay-ms", "500", "Delay per step in ms")
		hint := fs.String("hint", "", "Optional target hint (e.g. amd64, arm64, process-vm)")
		inputStr := fs.String("input", "MiniGrid-Portable-Payload", "Input payload string")
		codeFile := fs.String("code-file", "", "Optional path to Python mobile code file")
		wait := fs.Bool("wait", true, "Wait asynchronously for completion via WatchTask notifications")
		_ = fs.Parse(rest)

		code := defaultPortableCode
		if *codeFile != "" {
			b, err := os.ReadFile(*codeFile)
			if err != nil {
				log.Fatalf("read code file: %v", err)
			}
			code = string(b)
		}

		submitAndMaybeWatch(ctx, client, middleware.SubmitRequest{
			Name:       *name,
			Type:       model.TaskTypePortable,
			Code:       code,
			InputData:  []byte(*inputStr),
			Params:     map[string]string{"steps": *steps, "delay_ms": *delay},
			TargetHint: *hint,
		}, *wait)

	case "submit-jvm":
		fs := flag.NewFlagSet("submit-jvm", flag.ExitOnError)
		name := fs.String("name", "jvm-process-vm-task", "Task name")
		inputStr := fs.String("input", "MiniGrid-JVM-Input", "Input payload string")
		codeFile := fs.String("code-file", "", "Optional path to Java mobile source file")
		wait := fs.Bool("wait", true, "Wait asynchronously for completion")
		_ = fs.Parse(rest)

		code := defaultJVMCode
		if *codeFile != "" {
			b, err := os.ReadFile(*codeFile)
			if err != nil {
				log.Fatalf("read code file: %v", err)
			}
			code = string(b)
		}

		submitAndMaybeWatch(ctx, client, middleware.SubmitRequest{
			Name:      *name,
			Type:      model.TaskTypeJVM,
			Code:      code,
			InputData: []byte(*inputStr),
		}, *wait)

	case "submit-legacy":
		fs := flag.NewFlagSet("submit-legacy", flag.ExitOnError)
		legacyCmd := fs.String("cmd", "gzip", "Legacy CLI command (gzip, gunzip, sha256sum, wc)")
		inputStr := fs.String("input", "MiniGrid legacy wrapper compression test payload repeated for gzip!", "Input data")
		extraArgs := fs.String("args", "", "Optional extra CLI arguments")
		wait := fs.Bool("wait", true, "Wait asynchronously for completion")
		_ = fs.Parse(rest)

		submitAndMaybeWatch(ctx, client, middleware.SubmitRequest{
			Name:      "legacy-" + *legacyCmd,
			Type:      model.TaskTypeLegacyCLI,
			Code:      *legacyCmd,
			InputData: []byte(*inputStr),
			Params:    map[string]string{"args": *extraArgs},
		}, *wait)

	case "status":
		if len(rest) < 1 {
			log.Fatal("usage: status <task-id>")
		}
		st, err := client.GetTaskStatus(ctx, rest[0])
		if err != nil {
			log.Fatalf("GetTaskStatus: %v", err)
		}
		fmt.Printf("Task: %s (%s)\nStatus: %s\nWorker: %s (arch=%s virt=%s) Attempt: %d\n",
			st.GetTaskId(), st.GetName(), st.GetStatus(), st.GetWorkerId(), st.GetWorkerArch(), st.GetWorkerVirt(), st.GetAttempt())
		if cp := st.GetCheckpoint(); cp != nil {
			fmt.Printf("Checkpoint: step %d/%d saved_by=%s state=%s\n",
				cp.GetStep(), cp.GetTotalSteps(), cp.GetSavedByWorker(), cp.GetStateJson())
		}

	case "result":
		if len(rest) < 1 {
			log.Fatal("usage: result <task-id>")
		}
		res, err := client.GetTaskResult(ctx, rest[0])
		if err != nil {
			log.Fatalf("GetTaskResult: %v", err)
		}
		printResult(res)

	case "cluster":
		st, err := client.GetClusterStatus(ctx)
		if err != nil {
			log.Fatalf("GetClusterStatus: %v", err)
		}
		fmt.Printf("Responder: %s (is_leader=%v)\n", st.GetCoordinatorId(), st.GetIsLeader())
		fmt.Printf("Elected Leader: %s (%s)\n", st.GetLeaderId(), st.GetLeaderAddr())
		fmt.Printf("Registered Workers (%d):\n", len(st.GetWorkers()))
		for _, w := range st.GetWorkers() {
			fmt.Printf("  - id=%s arch=%s virt=%s runtime=%s load=%.0f%% caps=%v addr=%s\n",
				w.GetId(), w.GetArch(), w.GetVirtType(), w.GetVmRuntime(), w.GetLoadPercent(), w.GetCapabilities(), w.GetAddress())
		}
		fmt.Printf("Recent Interceptor Audit Logs (%d):\n", len(st.GetRecentAuditLogs()))
		for _, l := range st.GetRecentAuditLogs() {
			fmt.Printf("  - [%s] coord=%s method=%s origin=%s latency=%dus status=%s\n",
				time.Unix(l.GetTimestampUnix(), 0).Format("15:04:05"),
				l.GetCoordinatorId(), l.GetMethod(), l.GetOrigin(), l.GetDurationUs(), l.GetStatus())
		}

	case "migrate":
		if len(rest) < 1 {
			log.Fatal("usage: migrate <worker-id> [reason]")
		}
		reason := "cli_overload_simulation"
		if len(rest) >= 2 {
			reason = strings.Join(rest[1:], " ")
		}
		resp, err := client.TriggerMigration(ctx, rest[0], reason)
		if err != nil {
			log.Fatalf("TriggerMigration: %v", err)
		}
		fmt.Printf("Accepted: %v | %s\n", resp.GetAccepted(), resp.GetMessage())

	case "demo-suite":
		fmt.Println("=== MiniGrid Full Demonstration Suite ===")
		fmt.Println("\n1) Submitting PORTABLE mobile task targeted to ARM64 container...")
		submitAndMaybeWatch(ctx, client, middleware.SubmitRequest{
			Name:       "arm64-portable-demo",
			Type:       model.TaskTypePortable,
			Code:       defaultPortableCode,
			InputData:  []byte("heterogeneous-arm64-workload"),
			Params:     map[string]string{"steps": "4", "delay_ms": "300"},
			TargetHint: "arm64",
		}, true)

		fmt.Println("\n2) Submitting LEGACY CLI wrapper task (gzip compression)...")
		submitAndMaybeWatch(ctx, client, middleware.SubmitRequest{
			Name:      "legacy-gzip-demo",
			Type:      model.TaskTypeLegacyCLI,
			Code:      "gzip",
			InputData: []byte("MiniGrid legacy CLI wrapper test payload for gzip compression!"),
		}, true)

		fmt.Println("\n3) Submitting JVM Process-VM task (if process-vm worker is registered)...")
		submitAndMaybeWatch(ctx, client, middleware.SubmitRequest{
			Name:      "jvm-vm-demo",
			Type:      model.TaskTypeJVM,
			Code:      defaultJVMCode,
			InputData: []byte("MiniGrid-JVM-Process-VM-Payload"),
		}, true)

	default:
		printUsage()
		os.Exit(1)
	}
}

func submitAndMaybeWatch(ctx context.Context, client *middleware.Client, req middleware.SubmitRequest, wait bool) {
	if !wait {
		resp, err := client.SubmitTask(ctx, req)
		if err != nil {
			log.Fatalf("SubmitTask: %v", err)
		}
		fmt.Printf("Submitted task_id=%s status=%s coordinator=%s\n",
			resp.GetTaskId(), resp.GetStatus(), resp.GetCoordinatorId())
		return
	}

	taskID, eventsCh, err := client.SubmitTaskAsync(ctx, req)
	if err != nil {
		log.Fatalf("SubmitTaskAsync: %v", err)
	}
	fmt.Printf("Submitted async task_id=%s (listening for Pub/Sub state notifications...)\n", taskID)

	for ev := range eventsCh {
		stepInfo := ""
		if ev.TotalSteps > 0 {
			stepInfo = fmt.Sprintf(" [%d/%d]", ev.Step, ev.TotalSteps)
		}
		fmt.Printf("  -> status=%s worker=%s(%s/%s)%s: %s\n",
			ev.Status, ev.WorkerID, ev.WorkerArch, ev.WorkerVirt, stepInfo, ev.Message)
	}

	res, err := client.GetTaskResult(ctx, taskID)
	if err != nil {
		log.Fatalf("GetTaskResult: %v", err)
	}
	printResult(res)
}

func printResult(res *minigridpb.GetTaskResultResponse) {
	fmt.Printf("Result for %s:\n", res.GetTaskId())
	fmt.Printf("  Status:     %s\n", res.GetStatus().String())
	fmt.Printf("  Worker:     %s (arch=%s virt=%s)\n", res.GetExecutedByWorker(), res.GetWorkerArch(), res.GetWorkerVirt())
	fmt.Printf("  Migrations: %d | Duration: %dms\n", res.GetMigrationsCount(), res.GetExecutionMs())
	if res.GetSummary() != "" {
		fmt.Printf("  Summary:    %s\n", res.GetSummary())
	}
	if res.GetErrorMessage() != "" {
		fmt.Printf("  Error:      %s\n", res.GetErrorMessage())
	}
	out := res.GetOutputData()
	if len(out) > 0 {
		if isPrintable(out) {
			fmt.Printf("  Output:\n%s\n", string(out))
		} else {
			fmt.Printf("  Output (binary %d bytes, base64): %s\n", len(out), base64.StdEncoding.EncodeToString(out))
		}
	}
}

func isPrintable(b []byte) bool {
	for _, c := range b {
		if c < 9 || (c > 13 && c < 32) || c > 126 {
			return false
		}
	}
	return true
}

func printUsage() {
	fmt.Println(`MiniGrid Middleware CLI Client
Usage:
  minigrid-client [flags] <command> [command-flags]

Commands:
  submit-portable   Submit a portable mobile Python task (supports --steps, --delay-ms, --hint, --wait)
  submit-jvm        Submit a mobile Java task to run inside a JVM Process VM
  submit-legacy     Submit a legacy CLI task (gzip, gunzip, sha256sum, wc)
  status <task-id>  Query current task status and checkpoint
  result <task-id>  Retrieve final task output
  cluster           Show elected leader, registered workers, and interceptor audit logs
  migrate <worker>  Trigger overload migration on a worker
  demo-suite        Run portable (arm64), legacy CLI (gzip), and JVM tasks`)
}
