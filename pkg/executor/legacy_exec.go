package executor

import (
	"context"
	"strings"

	"minigrid/pkg/middleware"
)

// LegacyExecutor adapts MiniGrid's LegacyCLIWrapper into the worker Executor interface.
type LegacyExecutor struct {
	wrapper *middleware.LegacyCLIWrapper
}

// NewLegacyExecutor creates an executor backed by LegacyCLIWrapper.
func NewLegacyExecutor() *LegacyExecutor {
	return &LegacyExecutor{
		wrapper: middleware.NewLegacyCLIWrapper(),
	}
}

func (e *LegacyExecutor) Execute(ctx context.Context, req ExecutionRequest) (ExecutionResult, error) {
	var extraArgs []string
	if rawArgs, ok := req.Params["args"]; ok && strings.TrimSpace(rawArgs) != "" {
		extraArgs = strings.Fields(rawArgs)
	}

	res, err := e.wrapper.Execute(ctx, req.Code, req.InputData, extraArgs...)
	if err != nil {
		return ExecutionResult{}, err
	}

	return ExecutionResult{
		OutputData: res.OutputData,
		Summary:    res.Summary + " worker=" + req.WorkerID + " arch=" + req.WorkerArch,
	}, nil
}
