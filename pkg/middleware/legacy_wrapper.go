package middleware

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
)

// LegacyResult holds the output produced by an adapted legacy CLI program.
type LegacyResult struct {
	Command    string
	Args       []string
	OutputData []byte
	Summary    string
}

// LegacyCLIWrapper adapts existing POSIX command-line tools so MiniGrid treats them as standard services.
type LegacyCLIWrapper struct {
	allowed map[string]legacySpec
}

type legacySpec struct {
	binary      string
	defaultArgs []string
	description string
}

// NewLegacyCLIWrapper creates a wrapper for standard legacy CLI utilities available on Linux systems.
func NewLegacyCLIWrapper() *LegacyCLIWrapper {
	return &LegacyCLIWrapper{
		allowed: map[string]legacySpec{
			"gzip": {
				binary:      "gzip",
				defaultArgs: []string{"-c"},
				description: "Legacy POSIX file/stream compressor (RFC 1952)",
			},
			"gunzip": {
				binary:      "gzip",
				defaultArgs: []string{"-d", "-c"},
				description: "Legacy POSIX stream decompressor",
			},
			"sha256sum": {
				binary:      "sha256sum",
				defaultArgs: []string{},
				description: "Legacy GNU coreutils SHA-256 checksum utility",
			},
			"wc": {
				binary:      "wc",
				defaultArgs: []string{},
				description: "Legacy POSIX word/line/byte counter",
			},
		},
	}
}

// SupportedCommands returns the list of wrapped legacy CLI services.
func (w *LegacyCLIWrapper) SupportedCommands() []string {
	out := make([]string, 0, len(w.allowed))
	for k := range w.allowed {
		out = append(out, k)
	}
	return out
}

// Execute invokes the wrapped legacy CLI program with inputData on stdin and captures stdout as service output.
func (w *LegacyCLIWrapper) Execute(ctx context.Context, command string, inputData []byte, extraArgs ...string) (LegacyResult, error) {
	cmdKey := strings.TrimSpace(strings.ToLower(command))
	spec, ok := w.allowed[cmdKey]
	if !ok {
		return LegacyResult{}, fmt.Errorf("legacy command %q not allowed (supported: gzip, gunzip, sha256sum, wc)", command)
	}

	args := make([]string, 0, len(spec.defaultArgs)+len(extraArgs))
	args = append(args, spec.defaultArgs...)
	for _, a := range extraArgs {
		trimmed := strings.TrimSpace(a)
		if trimmed != "" {
			args = append(args, trimmed)
		}
	}

	cmd := exec.CommandContext(ctx, spec.binary, args...)
	cmd.Stdin = bytes.NewReader(inputData)

	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return LegacyResult{}, fmt.Errorf("legacy CLI %s failed (%w): %s", cmdKey, err, strings.TrimSpace(stderr.String()))
	}

	summary := fmt.Sprintf("legacy_cli=%s binary=%s input_bytes=%d output_bytes=%d",
		cmdKey, spec.binary, len(inputData), stdout.Len())

	return LegacyResult{
		Command:    cmdKey,
		Args:       args,
		OutputData: stdout.Bytes(),
		Summary:    summary,
	}, nil
}
