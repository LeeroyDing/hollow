//go:build windows

package fusemount

import (
	"os"
	"path/filepath"
	"strings"
	"time"
)

func isWindowsDriveMount(p string) (string, bool) {
	s := strings.TrimSpace(p)
	if len(s) == 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' {
		return strings.ToUpper(s), true
	}
	if len(s) == 3 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' && (s[2] == '\\' || s[2] == '/') {
		return strings.ToUpper(s[:2]), true
	}
	return "", false
}

// On Windows (WinFsp):
//   - Drive letter mounts MUST be exact "X:" with NO trailing backslash (WinFsp rejects "X:\").
//   - Directory mounts MUST be an absolute path without trailing slash whose parent exists
//     and whose leaf directory does NOT pre-exist (WinFsp creates the reparse point itself).
func prepareMountPoint(mountPoint string) (string, error) {
	if drv, ok := isWindowsDriveMount(mountPoint); ok {
		return drv, nil
	}
	abs, err := filepath.Abs(mountPoint)
	if err != nil {
		return "", err
	}
	abs = strings.TrimRight(abs, `\/`)
	if parent := filepath.Dir(abs); parent != "" && parent != abs {
		if err := os.MkdirAll(parent, 0o755); err != nil {
			return "", err
		}
	}
	return abs, nil
}

func waitMountVisible(mountPoint string, timeout time.Duration) {
	probe := mountPoint
	if drv, ok := isWindowsDriveMount(mountPoint); ok {
		probe = drv + `\`
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(probe); err == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}
