package dirsync

import (
	"context"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

// renameWorkers is 1 because renames into another directory block each other on NTFS: eight at a
// time took 23 ms per file where one after the other took 0.5 ms.
const renameWorkers = 1

var ntFlushBuffersFileEx = windows.NewLazySystemDLL("ntdll.dll").NewProc("NtFlushBuffersFileEx")

// syncFiles makes the content of all files durable: each is written out to the drive, and one full
// flush at the end empties the drive's cache for all of them. A full flush per file is what makes
// many small files slow.
func syncFiles(ctx context.Context, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	if err := parallelEach(ctx, placeWorkers, len(paths)-1, func(i int) error { return flushFile(paths[i], writeOut) }); err != nil {
		return err
	}
	return flushFile(paths[len(paths)-1], (*os.File).Sync)
}

func flushFile(path string, flush func(*os.File) error) error {
	f, err := os.OpenFile(path, os.O_RDWR, 0) // flushing needs write access
	if err != nil {
		return err
	}
	err = flush(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

func writeOut(f *os.File) error {
	const flushFlagsNoSync = 2 // data and metadata, but no command to the drive
	if ntFlushBuffersFileEx.Find() == nil {
		var status windows.IO_STATUS_BLOCK
		r, _, _ := ntFlushBuffersFileEx.Call(f.Fd(), flushFlagsNoSync, 0, 0, uintptr(unsafe.Pointer(&status)))
		if r == 0 {
			return nil
		}
	}
	return f.Sync()
}

// syncRenames makes the renames done so far durable. NTFS keeps metadata changes in one sequential
// log, so flushing a file created after them flushes them too.
func syncRenames(_ context.Context, tmpDir string, placed []string) error {
	if len(placed) == 0 {
		return nil
	}
	f, err := os.CreateTemp(tmpDir, tmpFilePrefix+"flush_*") // removeStaleDownloads clears it away after a crash
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = f.Sync()
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}
