//go:build !linux && !darwin && !windows

package dirsync

import "os"

type dataSpan struct {
	Offset int64
	Length int64
}

func findDataSpans(_ *os.File, fileSize int64) []dataSpan {
	if fileSize <= 0 {
		return nil
	}
	return []dataSpan{{Offset: 0, Length: fileSize}}
}

func markSparseIfNeeded(_ *os.File, _ bool) {}
