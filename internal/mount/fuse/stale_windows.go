//go:build windows

package fusemount

import "time"

func prepareMountPoint(mountPoint string) (string, error) {
	return mountPoint, nil
}

func waitMountVisible(mountPoint string, timeout time.Duration) {}
