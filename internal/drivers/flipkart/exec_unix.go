//go:build !windows

package flipkart

import (
	"context"
	"os/exec"
)

func runShellCommand(ctx context.Context, cmdStr string) ([]byte, error) {
	return exec.CommandContext(ctx, "sh", "-c", cmdStr).CombinedOutput()
}
