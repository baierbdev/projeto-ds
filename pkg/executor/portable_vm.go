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
	"strings"
)

// PortableVMExecutor runs architecture-independent mobile scripts inside an isolated Python VM sandbox.
// It supports step-by-step checkpointing and cross-architecture migration (e.g. amd64 <-> arm64 <-> process-vm).
type PortableVMExecutor struct {
	PythonBin string
}

// NewPortableVMExecutor creates a PortableVMExecutor using python3.
func NewPortableVMExecutor() *PortableVMExecutor {
	return &PortableVMExecutor{PythonBin: "python3"}
}

func (e *PortableVMExecutor) Execute(ctx context.Context, req ExecutionRequest) (ExecutionResult, error) {
	if strings.TrimSpace(req.Code) == "" {
		return ExecutionResult{}, errors.New("mobile code cannot be empty for PORTABLE task")
	}

	sandboxDir, err := os.MkdirTemp("", fmt.Sprintf("minigrid-portable-%s-*", req.TaskID))
	if err != nil {
		return ExecutionResult{}, fmt.Errorf("create sandbox dir: %w", err)
	}
	defer os.RemoveAll(sandboxDir)

	codePath := filepath.Join(sandboxDir, "task.py")
	inputPath := filepath.Join(sandboxDir, "input.bin")
	cpPath := filepath.Join(sandboxDir, "checkpoint.json")
	outputPath := filepath.Join(sandboxDir, "output.bin")
	paramsPath := filepath.Join(sandboxDir, "params.json")

	if err := os.WriteFile(codePath, []byte(req.Code), 0o600); err != nil {
		return ExecutionResult{}, fmt.Errorf("write mobile code: %w", err)
	}
	if err := os.WriteFile(inputPath, req.InputData, 0o600); err != nil {
		return ExecutionResult{}, fmt.Errorf("write input data: %w", err)
	}

	paramsBytes, _ := json.Marshal(req.Params)
	if err := os.WriteFile(paramsPath, paramsBytes, 0o600); err != nil {
		return ExecutionResult{}, fmt.Errorf("write params: %w", err)
	}

	if req.Checkpoint != nil {
		cpBytes, err := json.Marshal(req.Checkpoint)
		if err != nil {
			return ExecutionResult{}, fmt.Errorf("marshal resume checkpoint: %w", err)
		}
		if err := os.WriteFile(cpPath, cpBytes, 0o600); err != nil {
			return ExecutionResult{}, fmt.Errorf("write checkpoint file: %w", err)
		}
	}

	// -I runs Python in isolated mode (ignores user site-packages and environment path tampering).
	cmd := exec.CommandContext(ctx, e.PythonBin, "-I", "-u", codePath)
	cmd.Dir = sandboxDir
	cmd.Env = []string{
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

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return ExecutionResult{}, fmt.Errorf("stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return ExecutionResult{}, fmt.Errorf("start portable VM: %w", err)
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

	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return ExecutionResult{}, ErrTaskMigrated
	}
	if waitErr != nil {
		return ExecutionResult{}, fmt.Errorf("portable VM exited with error (%w): %s", waitErr, strings.TrimSpace(stderr.String()))
	}

	outputData, err := os.ReadFile(outputPath)
	if err != nil {
		// Fall back to collected stdout lines if task wrote output to stdout instead of output file.
		outputData = []byte(strings.Join(logLines, "\n"))
	}

	return ExecutionResult{
		OutputData: outputData,
		Summary:    fmt.Sprintf("executed on portable-vm worker=%s arch=%s virt=%s", req.WorkerID, req.WorkerArch, req.WorkerVirt),
	}, nil
}
