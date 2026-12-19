//go:build windows

package cache

import (
	"math"
	"syscall"
	"unsafe"
)

var procGetDiskFreeSpaceExW = syscall.NewLazyDLL("kernel32.dll").NewProc("GetDiskFreeSpaceExW")

func diskSpaceBytes(dir string) (avail, total int64, err error) {
	p, err := syscall.UTF16PtrFromString(dir)
	if err != nil {
		return 0, 0, err
	}
	var freeBytesAvailable, totalBytes, totalFreeBytes uint64
	r1, _, e1 := procGetDiskFreeSpaceExW.Call(
		uintptr(unsafe.Pointer(p)),
		uintptr(unsafe.Pointer(&freeBytesAvailable)),
		uintptr(unsafe.Pointer(&totalBytes)),
		uintptr(unsafe.Pointer(&totalFreeBytes)),
	)
	if r1 == 0 {
		if e1 != nil {
			return 0, 0, e1
		}
		return 0, 0, syscall.EINVAL
	}
	const maxI64 = uint64(math.MaxInt64)
	if freeBytesAvailable > maxI64 {
		freeBytesAvailable = maxI64
	}
	if totalBytes > maxI64 {
		totalBytes = maxI64
	}
	return int64(freeBytesAvailable), int64(totalBytes), nil
}

func diskAvailableBytes(dir string) (int64, error) {
	avail, _, err := diskSpaceBytes(dir)
	return avail, err
}
