//go:build !unix && !windows

package cache

func diskSpaceBytes(dir string) (avail, total int64, err error) {
	return 1 << 60, 1 << 60, nil
}

func diskAvailableBytes(dir string) (int64, error) {
	return 1 << 60, nil
}
