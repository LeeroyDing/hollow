//go:build !linux && !darwin

package dirsync

import (
	"fmt"
	"os"
	"path/filepath"
)

// rootIdentity tells one directory from another one at the same path. On Windows it consists of the
// volume's serial number and the directory's file ID.
func rootIdentity(dir string) (string, error) {
	real, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return "", err
	}
	fi, err := os.Stat(real)
	if err != nil {
		return "", err
	}
	dev, ino := getFileIdentity(real, fi)
	return fmt.Sprintf("%x:%d", dev, ino), nil
}
