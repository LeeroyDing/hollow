//go:build linux || darwin

package dirsync

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

type dataSpan struct {
	Offset int64
	Length int64
}

// findDataSpans returns the non-hole byte ranges of f using SEEK_DATA / SEEK_HOLE
// when the file is large enough to benefit (>= 256 KiB) and the filesystem supports it.
// Falls back cleanly to a single full-file span if the filesystem returns EINVAL/EOPNOTSUPP.
func findDataSpans(f *os.File, fileSize int64) []dataSpan {
	if fileSize <= 0 {
		return nil
	}
	if fileSize < 256*1024 {
		return []dataSpan{{Offset: 0, Length: fileSize}}
	}
	fd := int(f.Fd())
	var spans []dataSpan
	var off int64
	for off < fileSize {
		dataStart, err := unix.Seek(fd, off, unix.SEEK_DATA)
		if err != nil {
			if errors.Is(err, unix.ENXIO) {
				break
			}
			return []dataSpan{{Offset: 0, Length: fileSize}}
		}
		if dataStart >= fileSize {
			break
		}
		holeStart, err := unix.Seek(fd, dataStart, unix.SEEK_HOLE)
		if err != nil {
			return []dataSpan{{Offset: 0, Length: fileSize}}
		}
		if holeStart > fileSize {
			holeStart = fileSize
		}
		if holeStart <= dataStart {
			break
		}
		spans = append(spans, dataSpan{Offset: dataStart, Length: holeStart - dataStart})
		off = holeStart
	}
	return spans
}

// markSparseIfNeeded is a no-op on Unix (ext4, XFS, APFS create sparse holes automatically
// when WriteAt skips over unwritten offsets and Truncate sets the logical file size).
func markSparseIfNeeded(_ *os.File, _ bool) {}
