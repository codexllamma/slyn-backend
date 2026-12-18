//go:build windows

package meesho

import (
	"context"
	"os/exec"
	"syscall"
)

func runShellCommand(ctx context.Context, command string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "cmd.exe")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CmdLine: `cmd.exe /C ` + command,
	}
	return cmd.CombinedOutput()
}
