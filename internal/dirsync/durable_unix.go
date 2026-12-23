//go:build !windows && !linux

package dirsync

import (
	"context"
	"os"

	"golang.org/x/sys/unix"
)

const renameWorkers = placeWorkers

// syncFiles makes the content of all files durable. fsync hands each file to the drive, and one
// full flush at the end empties the drive's own cache for all of them. On macOS (*os.File).Sync is
// that full flush, and repeating it per file is what makes many small files slow.
func syncFiles(ctx context.Context, paths []string) error {
	return syncBatch(ctx, paths)
}

// syncRenames makes the renames that put the given files in place durable.
func syncRenames(ctx context.Context, _ string, placed []string) error {
	return syncBatch(ctx, parentDirs(placed))
}

func syncBatch(ctx context.Context, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	if err := parallelEach(ctx, placeWorkers, len(paths)-1, func(i int) error {
		return withFile(paths[i], func(f *os.File) error { return unix.Fsync(int(f.Fd())) })
	}); err != nil {
		return err
	}
	return withFile(paths[len(paths)-1], func(f *os.File) error { return f.Sync() })
}

func withFile(path string, fn func(f *os.File) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = fn(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
