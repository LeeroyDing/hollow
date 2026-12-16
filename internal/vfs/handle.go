package vfs

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"sync"
	"time"

	"github.com/zan/hollow/internal/meta"
)

const writeSyncBatchBytes = 16 * 1024 * 1024 // update SQLite size every 16 MiB during continuous writes

// openWriter holds a single shared *os.File for an inode actively open for writing.
// Multiple file handles on the same inode ref-count the same openWriter.
type openWriter struct {
	mu           sync.Mutex
	ino          int64
	file         *os.File
	refs         int
	size         int64
	mtimeNS      int64
	unsyncedByte int64
	dirty        bool
}

// WriteHandle provides fast SSD-speed sequential and random writes without
// reopening the staging file or committing SQLite on every Write RPC.
type WriteHandle struct {
	fs     *FS
	ino    int64
	w      *openWriter
	closed bool
	mu     sync.Mutex
}

// OpenWrite acquires a reusable write handle backed directly by the local staging file.
func (f *FS) OpenWrite(ctx context.Context, ino int64) (*WriteHandle, error) {
	if isSnapIno(ino) {
		return nil, meta.ErrReadOnly
	}
	inoMu := f.inoLock(ino)
	inoMu.Lock()
	defer inoMu.Unlock()

	f.writersMu.Lock()
	if ow, ok := f.writers[ino]; ok {
		ow.mu.Lock()
		ow.refs++
		ow.mu.Unlock()
		f.writersMu.Unlock()
		return &WriteHandle{fs: f, ino: ino, w: ow}, nil
	}
	f.writersMu.Unlock()

	node, err := f.meta.GetInode(ino)
	if err != nil {
		return nil, err
	}
	stg, err := f.materializeLocked(ctx, node)
	if err != nil {
		return nil, err
	}
	sf, err := os.OpenFile(stg, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	var sz int64 = node.Size
	if fi, serr := sf.Stat(); serr == nil {
		sz = fi.Size()
	}
	ow := &openWriter{
		ino:     ino,
		file:    sf,
		refs:    1,
		size:    sz,
		mtimeNS: node.MtimeNS,
	}
	f.writersMu.Lock()
	f.writers[ino] = ow
	f.writersMu.Unlock()
	f.invalidateExtents([]int64{ino})
	return &WriteHandle{fs: f, ino: ino, w: ow}, nil
}

func (f *FS) isOpenForWrite(ino int64) bool {
	f.writersMu.Lock()
	_, ok := f.writers[ino]
	f.writersMu.Unlock()
	return ok
}

func (f *FS) liveOpenSize(ino int64) (size int64, mtimeNS int64, ok bool) {
	f.writersMu.Lock()
	ow, exists := f.writers[ino]
	if !exists {
		f.writersMu.Unlock()
		return 0, 0, false
	}
	ow.mu.Lock()
	size = ow.size
	mtimeNS = ow.mtimeNS
	ow.mu.Unlock()
	f.writersMu.Unlock()
	return size, mtimeNS, true
}

func (wh *WriteHandle) WriteAt(data []byte, off int64) (int, error) {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return 0, os.ErrClosed
	}
	ow := wh.w
	wh.mu.Unlock()

	if err := wh.fs.applyStagingBackpressure(context.Background(), int64(len(data))); err != nil {
		return 0, err
	}

	ow.mu.Lock()
	n, err := ow.file.WriteAt(data, off)
	if n > 0 {
		end := off + int64(n)
		if end > ow.size {
			wh.fs.cache.AddStagingBytes(end - ow.size)
			ow.size = end
		}
		ow.mtimeNS = time.Now().UnixNano()
		ow.dirty = true
		ow.unsyncedByte += int64(n)
		if ow.unsyncedByte >= writeSyncBatchBytes {
			ow.unsyncedByte = 0
			ow.mu.Unlock()
			// Serialize metadata checkpoint under inoLock so it cannot race with Truncate/Close.
			inoMu := wh.fs.inoLock(wh.ino)
			inoMu.Lock()
			ow.mu.Lock()
			stillOpen := ow.refs > 0
			sz := ow.size
			mt := ow.mtimeNS
			ow.mu.Unlock()
			if stillOpen {
				_, _ = wh.fs.meta.MarkDirty(wh.ino, sz, mt, "")
			}
			inoMu.Unlock()
			return n, err
		}
	}
	ow.mu.Unlock()
	return n, err
}

func (wh *WriteHandle) ReadAt(dest []byte, off int64) (int, error) {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return 0, os.ErrClosed
	}
	ow := wh.w
	wh.mu.Unlock()

	ow.mu.Lock()
	n, err := ow.file.ReadAt(dest, off)
	ow.mu.Unlock()
	if err == nil {
		wh.fs.Metrics.LocalHits.Add(1)
	}
	return n, err
}

func (wh *WriteHandle) Truncate(size int64) error {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return os.ErrClosed
	}
	ow := wh.w
	wh.mu.Unlock()

	inoMu := wh.fs.inoLock(wh.ino)
	inoMu.Lock()
	defer inoMu.Unlock()

	ow.mu.Lock()
	if ow.refs <= 0 {
		ow.mu.Unlock()
		return os.ErrClosed
	}
	err := ow.file.Truncate(size)
	mt := time.Now().UnixNano()
	if err == nil {
		if size > ow.size {
			wh.fs.cache.AddStagingBytes(size - ow.size)
		}
		ow.size = size
		ow.mtimeNS = mt
		ow.dirty = true
		ow.unsyncedByte = 0
	}
	ow.mu.Unlock()
	if err == nil {
		_, _ = wh.fs.meta.MarkDirty(wh.ino, size, mt, "")
		wh.fs.invalidateExtents([]int64{wh.ino})
	}
	return err
}

func (wh *WriteHandle) Flush() error {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return nil
	}
	ow := wh.w
	wh.mu.Unlock()

	inoMu := wh.fs.inoLock(wh.ino)
	inoMu.Lock()
	defer inoMu.Unlock()

	ow.mu.Lock()
	if ow.refs <= 0 {
		ow.mu.Unlock()
		return nil
	}
	dirty := ow.dirty
	sz := ow.size
	mt := ow.mtimeNS
	ow.unsyncedByte = 0
	ow.mu.Unlock()

	if dirty {
		if _, err := wh.fs.meta.MarkDirty(wh.ino, sz, mt, ""); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		wh.fs.invalidateExtents([]int64{wh.ino})
	}
	return nil
}

func (wh *WriteHandle) Close() error {
	wh.mu.Lock()
	if wh.closed {
		wh.mu.Unlock()
		return nil
	}
	wh.closed = true
	ow := wh.w
	wh.mu.Unlock()

	var finalErr error
	var shouldNotify bool
	var notifyCheck bool

	// Hold inoLock across MarkDirty + file.Close + MarkClosed + writers deletion so neither
	// Packer, OpenWrite, nor Truncate can race in the window between writers deletion and metadata commit!
	inoMu := wh.fs.inoLock(wh.ino)
	inoMu.Lock()

	wh.fs.writersMu.Lock()
	ow.mu.Lock()
	ow.refs--
	last := ow.refs <= 0
	dirty := ow.dirty
	sz := ow.size
	mt := ow.mtimeNS
	ow.mu.Unlock()
	wh.fs.writersMu.Unlock()

	if dirty {
		if _, err := wh.fs.meta.MarkDirty(wh.ino, sz, mt, ""); err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				finalErr = err
			}
		} else {
			shouldNotify = true
		}
		wh.fs.invalidateExtents([]int64{wh.ino})
	}
	if last {
		if cerr := ow.file.Close(); cerr != nil && finalErr == nil {
			finalErr = cerr
		}
		_ = wh.fs.meta.MarkClosed(wh.ino)
		wh.fs.writersMu.Lock()
		if wh.fs.writers[wh.ino] == ow {
			delete(wh.fs.writers, wh.ino)
		}
		wh.fs.writersMu.Unlock()
		if !shouldNotify {
			if n, err := wh.fs.meta.GetInode(wh.ino); err == nil && n.State == meta.StateLocalDirty {
				notifyCheck = true
			}
		}
	}
	inoMu.Unlock()

	if last && (shouldNotify || notifyCheck) {
		wh.fs.packer.Notify()
	}
	return finalErr
}
