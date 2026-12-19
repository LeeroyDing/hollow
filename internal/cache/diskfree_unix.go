//go:build unix

package cache

import (
	"math"
	"syscall"
)

func diskSpaceBytes(dir string) (avail, total int64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		return 0, 0, err
	}
	bsize := uint64(st.Bsize)
	availU := uint64(st.Bavail) * bsize
	totalU := uint64(st.Blocks) * bsize
	const maxI64 = uint64(math.MaxInt64)
	if availU > maxI64 {
		availU = maxI64
	}
	if totalU > maxI64 {
		totalU = maxI64
	}
	return int64(availU), int64(totalU), nil
}

func diskAvailableBytes(dir string) (int64, error) {
	avail, _, err := diskSpaceBytes(dir)
	return avail, err
}
