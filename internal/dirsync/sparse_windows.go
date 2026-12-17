//go:build windows

package dirsync

import (
	"os"
	"syscall"
)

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

// markSparseIfNeeded sets the NTFS FILE_ATTRIBUTE_SPARSE_FILE flag (FSCTL_SET_SPARSE)
// when restoring a file that contains sparse holes so NTFS preserves zero-cost holes.
func markSparseIfNeeded(f *os.File, hasHoles bool) {
	if !hasHoles {
		return
	}
	const fsctlSetSparse = 0x000900c4
	var bytesRet uint32
	_ = syscall.DeviceIoControl(syscall.Handle(f.Fd()), fsctlSetSparse, nil, 0, nil, 0, &bytesRet, nil)
}
