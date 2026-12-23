//go:build windows

package dirsync

import (
	"errors"
	"os"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
)

func getFileIdentity(path string, _ os.FileInfo) (dev uint64, ino uint64) {
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, 0
	}
	h, err := windows.CreateFile(
		ptr,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return 0, 0
	}
	defer windows.CloseHandle(h)

	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return 0, 0
	}
	return uint64(info.VolumeSerialNumber), (uint64(info.FileIndexHigh) << 32) | uint64(info.FileIndexLow)
}

// openShared opens a user's file for reading without keeping other programs from renaming,
// replacing, or deleting it. os.Open does: a program saving a file that is just being uploaded
// would fail.
func openShared(path string) (*os.File, error) {
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	h, err := windows.CreateFile(ptr, windows.GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return os.Open(path) // for its error, and for anything special about the path
	}
	return os.NewFile(uintptr(h), path), nil
}

func hideTempDir(path string) {
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		return
	}
	_ = windows.SetFileAttributes(ptr, attrs|windows.FILE_ATTRIBUTE_HIDDEN)
}

func clearReadOnly(path string) {
	ptr, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return
	}
	attrs, err := windows.GetFileAttributes(ptr)
	if err != nil {
		return
	}
	if attrs&windows.FILE_ATTRIBUTE_READONLY != 0 {
		_ = windows.SetFileAttributes(ptr, attrs&^windows.FILE_ATTRIBUTE_READONLY)
	}
}

func isDiskFullErr(err error) bool {
	return errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL)
}

func isLockedFileErr(err error) bool {
	if err == nil {
		return false
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		switch errno {
		case windows.ERROR_SHARING_VIOLATION, windows.ERROR_LOCK_VIOLATION, windows.ERROR_ACCESS_DENIED:
			return true
		}
	}
	return false
}

func isSymlinkPrivilegeErr(err error) bool {
	if err == nil {
		return false
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno == windows.ERROR_PRIVILEGE_NOT_HELD
	}
	return false
}

func replaceFileAtomic(tmpPath, dstPath string) error {
	return moveFile(tmpPath, dstPath, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH)
}

// replaceFileInBatch is replaceFileAtomic for callers that make the rename durable themselves.
func replaceFileInBatch(tmpPath, dstPath string) error {
	return moveFile(tmpPath, dstPath, windows.MOVEFILE_REPLACE_EXISTING)
}

func moveFile(tmpPath, dstPath string, flags uint32) error {
	clearReadOnly(dstPath)
	srcPtr, err := windows.UTF16PtrFromString(tmpPath)
	if err != nil {
		return err
	}
	dstPtr, err := windows.UTF16PtrFromString(dstPath)
	if err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; attempt < 4; attempt++ {
		err = windows.MoveFileEx(srcPtr, dstPtr, flags)
		if err == nil {
			return nil
		}
		lastErr = err
		if !isLockedFileErr(err) {
			return err
		}
		clearReadOnly(dstPath)
		time.Sleep(time.Duration(25*(attempt+1)) * time.Millisecond)
	}
	return lastErr
}
