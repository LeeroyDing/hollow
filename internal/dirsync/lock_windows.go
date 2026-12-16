//go:build windows

package dirsync

import (
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

type procLock struct {
	f *os.File
}

func acquireProcLock(path string) (*procLock, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	var ol windows.Overlapped
	err = windows.LockFileEx(
		windows.Handle(f.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0, &ol,
	)
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another hollow dirsync/backup process is already using %s (%w)", path, err)
	}
	return &procLock{f: f}, nil
}

func (l *procLock) Close() error {
	if l == nil || l.f == nil {
		return nil
	}
	var ol windows.Overlapped
	_ = windows.UnlockFileEx(windows.Handle(l.f.Fd()), 0, 1, 0, &ol)
	err := l.f.Close()
	l.f = nil
	return err
}
