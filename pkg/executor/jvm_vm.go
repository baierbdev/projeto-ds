package executor

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

var publicClassRegex = regexp.MustCompile(`public\s+class\s+([A-Za-z_][A-Za-z0-9_]*)`)

// JVMExecutor compiles and executes mobile Java code inside an isolated JVM Process Virtual Machine.
type JVMExecutor struct {
	JavacBin   string
	JavaBin    string
	MaxHeapArg string
}

// NewJVMExecutor creates a JVM process-VM executor with bounded heap memory.
func NewJVMExecutor() *JVMExecutor {
	return &JVMExecutor{
		JavacBin:   "javac",
		JavaBin:    "java",
		MaxHeapArg: "-Xmx256m",
	}
}

func (e *JVMExecutor) Execute(ctx context.Context, req ExecutionRequest) (ExecutionResult, error) {
	if strings.TrimSpace(req.Code) == "" {
		return ExecutionResult{}, errors.New("mobile Java source code cannot be empty for JVM task")
	}

	className := "MobileTask"
	if m := publicClassRegex.FindStringSubmatch(req.Code); len(m) == 2 {
		className = m[1]
	}

	sandboxDir, err := os.MkdirTemp("", fmt.Sprintf("minigrid-jvm-%s-*", req.TaskID))
	if err != nil {
		return ExecutionResult{}, fmt.Errorf("create jvm sandbox: %w", err)
	}
	defer os.RemoveAll(sandboxDir)

	srcPath := filepath.Join(sandboxDir, className+".java")
	inputPath := filepath.Join(sandboxDir, "input.bin")
	cpPath := filepath.Join(sandboxDir, "checkpoint.json")
	outputPath := filepath.Join(sandboxDir, "output.bin")
	paramsPath := filepath.Join(sandboxDir, "params.json")

	if err := os.WriteFile(srcPath, []byte(req.Code), 0o600); err != nil {
		return ExecutionResult{}, fmt.Errorf("write java source: %w", err)
	}
	if err := os.WriteFile(inputPath, req.InputData, 0o600); err != nil {
		return ExecutionResult{}, fmt.Errorf("write input data: %w", err)
	}
	paramsBytes, _ := json.Marshal(req.Params)
	_ = os.WriteFile(paramsPath, paramsBytes, 0o600)

	if req.Checkpoint != nil {
		cpBytes, err := json.Marshal(req.Checkpoint)
		if err != nil {
			return ExecutionResult{}, fmt.Errorf("marshal resume checkpoint: %w", err)
		}
		if err := os.WriteFile(cpPath, cpBytes, 0o600); err != nil {
			return ExecutionResult{}, fmt.Errorf("write checkpoint file: %w", err)
		}
	}

	// Step 1: Compile Java mobile code to JVM bytecode (.class).
	compileCmd := exec.CommandContext(ctx, e.JavacBin, srcPath)
	compileCmd.Dir = sandboxDir
	var compileErr bytes.Buffer
	compileCmd.Stderr = &compileErr
	if err := compileCmd.Run(); err != nil {
		if ctx.Err() != nil {
			return ExecutionResult{}, ErrTaskMigrated
		}
		return ExecutionResult{}, fmt.Errorf("javac compilation failed (%w): %s", err, strings.TrimSpace(compileErr.String()))
	}

	// Step 2: Execute bytecode inside an isolated JVM Process VM with memory limits.
	runCmd := exec.CommandContext(ctx, e.JavaBin, e.MaxHeapArg, "-XX:+UseSerialGC", "-cp", sandboxDir, className)
	runCmd.Dir = sandboxDir
	runCmd.Env = []string{
		"PATH=/usr/local/bin:/usr/bin:/bin",
		"MINIGRID_TASK_ID=" + req.TaskID,
		"MINIGRID_INPUT_FILE=" + inputPath,
		"MINIGRID_CHECKPOINT_FILE=" + cpPath,
		"MINIGRID_OUTPUT_FILE=" + outputPath,
		"MINIGRID_PARAMS_FILE=" + paramsPath,
		"MINIGRID_WORKER_ID=" + req.WorkerID,
		"MINIGRID_ARCH=" + req.WorkerArch,
		"MINIGRID_VIRT=" + req.WorkerVirt,
	}

	stdout, err := runCmd.StdoutPipe()
	if err != nil {
		return ExecutionResult{}, fmt.Errorf("jvm stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	runCmd.Stderr = &stderr

	if err := runCmd.Start(); err != nil {
		return ExecutionResult{}, fmt.Errorf("start JVM process VM: %w", err)
	}

	var logLines []string
	scanner := bufio.NewScanner(stdout)
	for scanner.Scan() {
		line := scanner.Text()
		if cp, ok := parseCheckpointLine(line, req.WorkerID); ok {
			if req.OnCheckpoint != nil {
				_ = req.OnCheckpoint(ctx, cp)
			}
			continue
		}
		logLines = append(logLines, line)
	}

	waitErr := runCmd.Wait()
	if ctx.Err() != nil {
		return ExecutionResult{}, ErrTaskMigrated
	}
	if waitErr != nil {
		return ExecutionResult{}, fmt.Errorf("JVM exited with error (%w): %s", waitErr, strings.TrimSpace(stderr.String()))
	}

	outputData, err := os.ReadFile(outputPath)
	if err != nil {
		outputData = []byte(strings.Join(logLines, "\n"))
	}

	return ExecutionResult{
		OutputData: outputData,
		Summary:    fmt.Sprintf("executed on JVM process-vm worker=%s arch=%s heap=%s", req.WorkerID, req.WorkerArch, e.MaxHeapArg),
	}, nil
}
