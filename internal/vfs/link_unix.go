//go:build !windows

package vfs

import "os"

func createDirLink(linkPath, targetPath string) error {
	return os.Symlink(targetPath, linkPath)
}
