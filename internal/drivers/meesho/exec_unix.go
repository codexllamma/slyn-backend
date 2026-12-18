//go:build !windows

package meesho

import (
	"context"
	"os/exec"
)

func runShellCommand(ctx context.Context, command string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "sh", "-c", command)
	return cmd.CombinedOutput()
}
