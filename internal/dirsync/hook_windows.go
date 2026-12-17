//go:build windows

package dirsync

import (
	"context"
	"os/exec"
	"syscall"
)

// shellCommandContext passes hookCmd verbatim to cmd.exe /C using SysProcAttr.CmdLine
// (avoiding Go's MSVC backslash-escaping of inner quotes, which cmd.exe treats literally).
// Wrapping in outer quotes causes cmd.exe /C to strip the outer pair and preserve all inner quotes.
func shellCommandContext(ctx context.Context, hookCmd string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "cmd.exe")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		CmdLine: `cmd.exe /C "` + hookCmd + `"`,
	}
	return cmd
}
