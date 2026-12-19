package fswalk

import (
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
)

// DefaultChunkSize bounds the number of os.DirEntry items buffered in RAM per ReadDir call.
const DefaultChunkSize = 4096

// WalkDirChunked traverses root like filepath.WalkDir but reads each directory in bounded
// chunks via (*os.File).ReadDir(chunkSize) rather than loading and sorting an entire flat
// directory (e.g., 1M+ entries) into RAM at once. Each directory FD is closed before recursing
// into subdirectories so open FD usage stays O(1) regardless of tree depth.
//
// Regular/non-directory entries are visited in streaming filesystem order; subdirectories are
// visited in sorted order after the current directory's chunks complete. filepath.SkipDir and
// filepath.SkipAll semantics match filepath.WalkDir.
func WalkDirChunked(root string, chunkSize int, fn fs.WalkDirFunc) error {
	if chunkSize <= 0 {
		chunkSize = DefaultChunkSize
	}
	fi, err := os.Lstat(root)
	if err != nil {
		err = fn(root, nil, err)
		if err == filepath.SkipDir || err == filepath.SkipAll {
			return nil
		}
		return err
	}
	rootEntry := fs.FileInfoToDirEntry(fi)
	if err := fn(root, rootEntry, nil); err != nil {
		if err == filepath.SkipDir || err == filepath.SkipAll {
			return nil
		}
		return err
	}
	if !fi.IsDir() {
		return nil
	}
	if err := walkDir(root, chunkSize, fn); err != nil && err != filepath.SkipAll {
		return err
	}
	return nil
}

func walkDir(dir string, chunkSize int, fn fs.WalkDirFunc) error {
	f, err := os.Open(dir)
	if err != nil {
		err = fn(dir, nil, err)
		if err == filepath.SkipDir {
			return nil
		}
		return err
	}

	var subdirs []string
	var readErr error
	for {
		entries, rerr := f.ReadDir(chunkSize)
		for _, de := range entries {
			childAbs := filepath.Join(dir, de.Name())
			isDir := de.IsDir()
			if err := fn(childAbs, de, nil); err != nil {
				if err == filepath.SkipDir {
					if isDir {
						// Skip descending into this subdirectory only.
						continue
					}
					// Skip remaining entries in the current directory.
					_ = f.Close()
					return nil
				}
				_ = f.Close()
				return err
			}
			if isDir {
				subdirs = append(subdirs, childAbs)
			}
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			readErr = rerr
			break
		}
	}
	_ = f.Close()

	if readErr != nil {
		err := fn(dir, nil, readErr)
		if err == filepath.SkipDir {
			return nil
		}
		if err != nil {
			return err
		}
	}

	if len(subdirs) > 1 {
		sort.Strings(subdirs)
	}
	for _, sub := range subdirs {
		if err := walkDir(sub, chunkSize, fn); err != nil {
			return err
		}
	}
	return nil
}
