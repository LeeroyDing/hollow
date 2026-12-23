//go:build !windows

package dirsync

import (
	"os"
	"syscall"
)

func getFileIdentity(_ string, fi os.FileInfo) (dev uint64, ino uint64) {
	if fi == nil {
		return 0, 0
	}
	if st, ok := fi.Sys().(*syscall.Stat_t); ok && st != nil {
		return uint64(st.Dev), uint64(st.Ino)
	}
	return 0, 0
}

func hideTempDir(_ string) {}

func clearReadOnly(path string) {
	if fi, err := os.Lstat(path); err == nil && !fi.IsDir() {
		if fi.Mode().Perm()&0o200 == 0 {
			_ = os.Chmod(path, fi.Mode().Perm()|0o200)
		}
	}
}

func isLockedFileErr(_ error) bool { return false }

func isSymlinkPrivilegeErr(_ error) bool { return false }

// replaceFileInBatch is replaceFileAtomic for callers that make the rename durable themselves.
func replaceFileInBatch(tmpPath, dstPath string) error { return replaceFileAtomic(tmpPath, dstPath) }

func replaceFileAtomic(tmpPath, dstPath string) error {
	clearReadOnly(dstPath)
	return os.Rename(tmpPath, dstPath)
}
