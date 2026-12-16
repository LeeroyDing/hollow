//go:build !unix && !windows

package cache

func diskAvailableBytes(dir string) (int64, error) {
	return 1 << 60, nil
}
