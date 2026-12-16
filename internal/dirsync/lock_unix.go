//go:build !windows

package dirsync

import (
	"fmt"
	"os"
	"syscall"
)

type procLock struct {
	f *os.File
}

func acquireProcLock(path string) (*procLock, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another hollow dirsync/backup process is already using %s (%w)", path, err)
	}
	return &procLock{f: f}, nil
}

func (l *procLock) Close() error {
	if l == nil || l.f == nil {
		return nil
	}
	_ = syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	err := l.f.Close()
	l.f = nil
	return err
}
