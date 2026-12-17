//go:build !windows

package dirsync

import (
	"context"
	"os/exec"
)

func shellCommandContext(ctx context.Context, hookCmd string) *exec.Cmd {
	return exec.CommandContext(ctx, "sh", "-c", hookCmd)
}
