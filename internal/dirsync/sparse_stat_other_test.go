//go:build !linux && !darwin

package dirsync

func diskAllocatedBytes(_ string) (int64, bool) {
	return 0, false
}
