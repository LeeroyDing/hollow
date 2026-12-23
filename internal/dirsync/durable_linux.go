package dirsync

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const renameWorkers = placeWorkers

// syncfs flushes the whole filesystem, including what other programs wrote, so it only pays off for
// more than a few files.
const syncfsMinFiles = 16

// syncfs reports write errors since Linux 5.8; before that it would hide them.
var syncfsReliable = sync.OnceValue(func() bool {
	var u unix.Utsname
	if unix.Uname(&u) != nil {
		return false
	}
	parts := strings.SplitN(unix.ByteSliceToString(u.Release[:]), ".", 3)
	if len(parts) < 2 {
		return false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(strings.TrimRight(parts[1], "+-abcdefghijklmnopqrstuvwxyz"))
	return err1 == nil && err2 == nil && (major > 5 || major == 5 && minor >= 8)
})

func syncFilesystem(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return unix.Syncfs(int(f.Fd()))
}

// syncFiles makes the content of all files durable. They live in one directory.
func syncFiles(ctx context.Context, paths []string) error {
	if len(paths) >= syncfsMinFiles && syncfsReliable() {
		return syncFilesystem(paths[0])
	}
	return parallelEach(ctx, placeWorkers, len(paths), func(i int) error { return syncPath(paths[i]) })
}

// syncRenames makes the renames that put the given files in place durable.
func syncRenames(ctx context.Context, tmpDir string, placed []string) error {
	dirs := parentDirs(placed)
	if len(dirs) >= syncfsMinFiles && syncfsReliable() {
		return syncFilesystem(tmpDir)
	}
	return parallelEach(ctx, placeWorkers, len(dirs), func(i int) error { return syncPath(dirs[i]) })
}

func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
