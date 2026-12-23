package dirsync

import (
	"fmt"
	"syscall"
)

// rootIdentity tells one directory from another one at the same path. Device numbers change with
// every mount, and all volumes give their root the same inode, but it was created at another time.
func rootIdentity(dir string) (string, error) {
	var st syscall.Stat_t
	if err := syscall.Stat(dir, &st); err != nil {
		return "", err
	}
	return fmt.Sprintf("%d:%d.%09d", st.Ino, st.Birthtimespec.Sec, st.Birthtimespec.Nsec), nil
}
