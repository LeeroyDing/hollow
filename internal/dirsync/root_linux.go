package dirsync

import (
	"fmt"

	"golang.org/x/sys/unix"
)

// rootIdentity tells one directory from another one at the same path, also after a reboot: device
// numbers are handed out anew then, but the filesystem ID stays.
func rootIdentity(dir string) (string, error) {
	var st unix.Stat_t
	if err := unix.Stat(dir, &st); err != nil {
		return "", err
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		return "", err
	}
	if fs.Fsid.Val == [2]int32{} {
		return fmt.Sprintf("dev%x:%d", uint64(st.Dev), st.Ino), nil
	}
	return fmt.Sprintf("%x%x:%d", uint32(fs.Fsid.Val[0]), uint32(fs.Fsid.Val[1]), st.Ino), nil
}
