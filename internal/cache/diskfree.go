package cache

// DiskSpace returns how many bytes this user can still write to the disk that holds dir, and the
// size of that disk.
func DiskSpace(dir string) (avail, total int64, err error) { return diskSpaceBytes(dir) }
