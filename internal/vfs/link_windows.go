//go:build windows

package vfs

import (
	"fmt"
	"os/exec"
	"strings"
)

// createDirLink creates an NTFS Directory Junction on Windows, which requires
// NO administrator privileges and is transparent to virtually all Windows apps.
func createDirLink(linkPath, targetPath string) error {
	cmd := exec.Command("cmd", "/c", "mklink", "/J", linkPath, targetPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("mklink /J %s -> %s: %w (%s)", linkPath, targetPath, err, strings.TrimSpace(string(out)))
	}
	return nil
}
