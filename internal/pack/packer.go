package pack

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zan/hollow/internal/cache"
	"github.com/zan/hollow/internal/crypto"
	"github.com/zan/hollow/internal/meta"
	"github.com/zan/hollow/internal/store"
)

type Config struct {
	ChunkSize      int64         // max blob size for chunking large files (default 4 MiB)
	TargetPackSize int64         // target .hpk pack size (default 32 MiB)
	MaxUploads     int           // concurrent pack uploads (default 4)
	Quiescence     time.Duration // wait after close before packing (default 2s)
	KeepInCache    bool          // keep uploaded blobs in local clean cache (default true)
}

func DefaultConfig() Config {
	return Config{
		ChunkSize:      4 * 1024 * 1024,
		TargetPackSize: 32 * 1024 * 1024,
		MaxUploads:     4,
		Quiescence:     10 * time.Second,
		KeepInCache:    true,
	}
}

type Packer struct {
	cfg           Config
	masterKey     [32]byte
	meta          *meta.Store
	cache         *cache.Store
	backend       store.Backend
	onCommit      func(inos []int64) // callback to invalidate VFS extent caches
	isOpenWriter  func(ino int64) bool

	mu       sync.Mutex
	inFlight map[int64]bool
	wakeCh   chan struct{}
	sem      chan struct{}
	wg       sync.WaitGroup
	stopCh   chan struct{}

	activeUploads  atomic.Int64
	lastActivityNS atomic.Int64 // updated on any file close/mutation across vault so multi-dir copies don't shatter into tiny packs
	lastErrMu      sync.Mutex
	lastErr        error
}

func NewPacker(cfg Config, masterKey [32]byte, m *meta.Store, c *cache.Store, b store.Backend, onCommit func([]int64)) *Packer {
	if cfg.ChunkSize <= 0 {
		cfg.ChunkSize = 4 * 1024 * 1024
	}
	if cfg.TargetPackSize <= 0 {
		cfg.TargetPackSize = 32 * 1024 * 1024
	}
	if cfg.MaxUploads <= 0 {
		cfg.MaxUploads = 4
	}
	return &Packer{
		cfg:       cfg,
		masterKey: masterKey,
		meta:      m,
		cache:     c,
		backend:   b,
		onCommit:  onCommit,
		inFlight:  make(map[int64]bool),
		wakeCh:    make(chan struct{}, 1),
		sem:       make(chan struct{}, cfg.MaxUploads),
		stopCh:    make(chan struct{}),
	}
}

// SetOpenWriteChecker installs a guard so the packer never packs files actively open for writing.
func (p *Packer) SetOpenWriteChecker(fn func(ino int64) bool) {
	p.mu.Lock()
	p.isOpenWriter = fn
	p.mu.Unlock()
}

func (p *Packer) Start(ctx context.Context) {
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		ticker := time.NewTicker(1 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-p.stopCh:
				return
			case <-p.wakeCh:
				p.runPass(ctx, false)
			case <-ticker.C:
				p.runPass(ctx, false)
			}
		}
	}()
}

func (p *Packer) Stop() {
	select {
	case <-p.stopCh:
	default:
		close(p.stopCh)
	}
	p.wg.Wait()
}

func (p *Packer) Notify() {
	p.lastActivityNS.Store(time.Now().UnixNano())
	select {
	case p.wakeCh <- struct{}{}:
	default:
	}
}

// FlushAll packs and uploads all currently dirty files immediately (ignoring quiescence)
// and waits until every upload finishes.
func (p *Packer) FlushAll(ctx context.Context) error {
	p.setLastErr(nil)
	for {
		dispatched := p.runPass(ctx, true)
		p.waitInFlight()
		if err := p.LastError(); err != nil {
			return err
		}
		if dispatched == 0 {
			// Double check if any dirty files remain.
			rem, err := p.meta.ListDirtyReady(time.Now().Add(time.Hour).UnixNano(), 10)
			if err != nil {
				return err
			}
			if len(rem) == 0 {
				return nil
			}
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
}

func (p *Packer) ActiveUploads() int64 { return p.activeUploads.Load() }

func (p *Packer) LastError() error {
	p.lastErrMu.Lock()
	defer p.lastErrMu.Unlock()
	return p.lastErr
}

func (p *Packer) setLastErr(err error) {
	p.lastErrMu.Lock()
	p.lastErr = err
	p.lastErrMu.Unlock()
}

func (p *Packer) waitInFlight() {
	for {
		p.mu.Lock()
		n := len(p.inFlight)
		p.mu.Unlock()
		if n == 0 && p.activeUploads.Load() == 0 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func newPackID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "p_" + hex.EncodeToString(b[:])
}

func (p *Packer) runPass(ctx context.Context, ignoreQuiescence bool) int {
	// Fetch closed dirty files (at least 500ms closed unless flushing) so we can form full TargetPackSize
	// packs immediately while holding partial tails until their directory has been quiet for Quiescence.
	now := time.Now()
	minCloseCutoff := now.Add(-500 * time.Millisecond).UnixNano()
	quietCutoff := now.Add(-p.cfg.Quiescence).UnixNano()
	if ignoreQuiescence {
		minCloseCutoff = now.Add(time.Hour).UnixNano()
		quietCutoff = minCloseCutoff
	}

	candidates, err := p.meta.ListDirtyReady(minCloseCutoff, 4000)
	if err != nil {
		log.Printf("packer: list dirty error: %v", err)
		return 0
	}

	// Select small-file batches and ready large files before marking them inFlight.
	var smallBatches [][]meta.DirtyFile
	var readyLarge []meta.DirtyFile

	p.mu.Lock()
	var curBatch []meta.DirtyFile
	var curBytes int64
	for _, df := range candidates {
		if p.inFlight[df.Inode.Ino] {
			continue
		}
		if p.isOpenWriter != nil && p.isOpenWriter(df.Inode.Ino) {
			continue
		}
		if df.Inode.Size > p.cfg.ChunkSize {
			if ignoreQuiescence || df.Inode.ClosedAtNS <= quietCutoff {
				p.inFlight[df.Inode.Ino] = true
				readyLarge = append(readyLarge, df)
			}
			continue
		}
		curBatch = append(curBatch, df)
		curBytes += df.Inode.Size
		if curBytes >= p.cfg.TargetPackSize {
			for _, x := range curBatch {
				p.inFlight[x.Inode.Ino] = true
			}
			smallBatches = append(smallBatches, curBatch)
			curBatch = nil
			curBytes = 0
		}
	}
	// Partial tail batch (< TargetPackSize): flush only on explicit FlushAll OR once the ENTIRE vault
	// and every file/parent in the batch have been quiet for Quiescence (prevents shattering during
	// multi-directory copies like node_modules where early subdirs finish seconds before later subdirs!).
	if len(curBatch) > 0 {
		tailQuiet := ignoreQuiescence
		if !tailQuiet && p.lastActivityNS.Load() <= quietCutoff {
			tailQuiet = true
			for _, x := range curBatch {
				if x.Inode.ClosedAtNS > quietCutoff || x.ParentMtimeNS > quietCutoff {
					tailQuiet = false
					break
				}
			}
		}
		if tailQuiet {
			for _, x := range curBatch {
				p.inFlight[x.Inode.Ino] = true
			}
			smallBatches = append(smallBatches, curBatch)
		}
	}
	p.mu.Unlock()

	dispatched := 0
	for _, b := range smallBatches {
		bCopy := b
		dispatched++
		p.wg.Add(1)
		p.activeUploads.Add(1)
		go func() {
			defer p.wg.Done()
			defer p.activeUploads.Add(-1)
			defer p.clearInFlight(bCopy)
			if err := p.processSmallBatch(ctx, bCopy); err != nil {
				log.Printf("packer: small batch upload failed: %v", err)
				p.setLastErr(err)
			}
		}()
	}

	for _, df := range readyLarge {
		dfCopy := df
		dispatched++
		p.wg.Add(1)
		p.activeUploads.Add(1)
		go func() {
			defer p.wg.Done()
			defer p.activeUploads.Add(-1)
			defer p.clearInFlight([]meta.DirtyFile{dfCopy})
			if err := p.processLargeFile(ctx, dfCopy); err != nil {
				log.Printf("packer: large file %s (ino=%d) upload failed: %v", dfCopy.Name, dfCopy.Inode.Ino, err)
				p.setLastErr(err)
			}
		}()
	}

	return dispatched
}

func (p *Packer) clearInFlight(dfs []meta.DirtyFile) {
	p.mu.Lock()
	for _, df := range dfs {
		delete(p.inFlight, df.Inode.Ino)
	}
	p.mu.Unlock()
}

type stagedBlob struct {
	hash string
	raw  []byte
}

func (p *Packer) processSmallBatch(ctx context.Context, files []meta.DirtyFile) error {
	packID := newPackID()
	var packBuf bytes.Buffer
	var newBlobs []meta.Blob
	seenInPack := make(map[string]bool)
	var fileCommits []meta.FileExtentCommit
	var toCache []stagedBlob

	for _, df := range files {
		stgPath := p.cache.StagingFilePath(df.Inode.Ino, df.Inode.LocalPath)
		raw, err := os.ReadFile(stgPath)
		if err != nil {
			if os.IsNotExist(err) {
				// Empty newly created file whose staging file hasn't been written yet
				if df.Inode.Size == 0 {
					fileCommits = append(fileCommits, meta.FileExtentCommit{
						Ino:         df.Inode.Ino,
						ExpectedGen: df.Inode.DirtyGen,
						Size:        0,
						Extents:     nil,
						NewState:    meta.StateCachedClean,
					})
				}
				continue
			}
			return fmt.Errorf("read staging %s: %w", stgPath, err)
		}
		if len(raw) == 0 {
			fileCommits = append(fileCommits, meta.FileExtentCommit{
				Ino:         df.Inode.Ino,
				ExpectedGen: df.Inode.DirtyGen,
				Size:        0,
				Extents:     nil,
				NewState:    meta.StateCachedClean,
			})
			continue
		}

		h := crypto.HashBytes(raw)
		hHex := crypto.HashHex(h)

		// Dedup check against existing DB blobs and current pack.
		alreadyExists := seenInPack[hHex]
		if !alreadyExists {
			if _, err := p.meta.GetBlob(hHex); err == nil {
				alreadyExists = true
			}
		}
		if !alreadyExists {
			enc, flags, err := crypto.EncryptBlob(p.masterKey, h, raw, crypto.ShouldTryCompress(df.Name, len(raw)))
			if err != nil {
				return err
			}
			off := int64(packBuf.Len())
			packBuf.Write(enc)
			newBlobs = append(newBlobs, meta.Blob{
				Hash:       hHex,
				PackID:     packID,
				PackOffset: off,
				EncLen:     int64(len(enc)),
				RawLen:     int64(len(raw)),
				Flags:      flags,
			})
			seenInPack[hHex] = true
		}

		newState := meta.StateCloudOnly
		if p.cfg.KeepInCache {
			newState = meta.StateCachedClean
			toCache = append(toCache, stagedBlob{hash: hHex, raw: raw})
		}
		fileCommits = append(fileCommits, meta.FileExtentCommit{
			Ino:         df.Inode.Ino,
			ExpectedGen: df.Inode.DirtyGen,
			Size:        int64(len(raw)),
			Extents:     []meta.Extent{{FileOffset: 0, Length: int64(len(raw)), BlobHash: hHex}},
			NewState:    newState,
		})
	}

	if len(fileCommits) == 0 {
		return nil
	}

	var uploadedPack *meta.Pack
	if len(newBlobs) > 0 {
		p.sem <- struct{}{}
		t0 := time.Now()
		remoteID, err := p.backend.PutPack(ctx, packID, packBuf.Bytes())
		dt := time.Since(t0)
		<-p.sem
		if err != nil {
			return err
		}
		mb := float64(packBuf.Len()) / (1 << 20)
		log.Printf("packer: uploaded small pack %s (%.1f MiB, %d blobs) in %.1fs (%.1f MiB/s)", packID, mb, len(newBlobs), dt.Seconds(), mb/max(dt.Seconds(), 0.01))
		uploadedPack = &meta.Pack{
			PackID:    packID,
			RemoteID:  remoteID,
			Size:      int64(packBuf.Len()),
			BlobCount: len(newBlobs),
			CreatedNS: time.Now().UnixNano(),
		}
	}

	if p.cfg.KeepInCache {
		for _, sb := range toCache {
			_ = p.cache.PutBlob(sb.hash, sb.raw)
		}
	}

	committed, err := p.meta.CommitPack(uploadedPack, newBlobs, fileCommits)
	if err != nil {
		return err
	}
	committedSet := make(map[int64]bool, len(committed))
	for _, ino := range committed {
		committedSet[ino] = true
	}
	for _, df := range files {
		if committedSet[df.Inode.Ino] {
			p.cache.RemoveStagingFile(df.Inode.Ino, df.Inode.LocalPath)
		}
	}
	if p.onCommit != nil && len(committed) > 0 {
		p.onCommit(committed)
	}
	return nil
}

func (p *Packer) processLargeFile(ctx context.Context, df meta.DirtyFile) error {
	stgPath := p.cache.StagingFilePath(df.Inode.Ino, df.Inode.LocalPath)
	f, err := os.Open(stgPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	fi, err := f.Stat()
	if err != nil {
		return err
	}
	totalSize := fi.Size()

	var extents []meta.Extent
	var uploadWG sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	setErr := func(e error) {
		errMu.Lock()
		if firstErr == nil {
			firstErr = e
		}
		errMu.Unlock()
	}
	hasErr := func() bool {
		errMu.Lock()
		defer errMu.Unlock()
		return firstErr != nil
	}

	curPackID := newPackID()
	var curBuf bytes.Buffer
	var curBlobs []meta.Blob
	seenGlobal := make(map[string]bool)

	dispatchCurPack := func() {
		if len(curBlobs) == 0 {
			return
		}
		pid := curPackID
		data := append([]byte(nil), curBuf.Bytes()...)
		blobs := curBlobs
		curPackID = newPackID()
		curBuf.Reset()
		curBlobs = nil

		// Acquire upload slot BEFORE launching goroutine so in-flight RAM stays <= MaxUploads * TargetPackSize.
		p.sem <- struct{}{}
		uploadWG.Add(1)
		go func() {
			defer uploadWG.Done()
			defer func() { <-p.sem }()
			if hasErr() {
				return
			}
			t0 := time.Now()
			rid, err := p.backend.PutPack(ctx, pid, data)
			dt := time.Since(t0)
			if err != nil {
				setErr(err)
				return
			}
			mb := float64(len(data)) / (1 << 20)
			log.Printf("packer: uploaded large pack %s (%.1f MiB, %d blobs) in %.1fs (%.1f MiB/s)", pid, mb, len(blobs), dt.Seconds(), mb/max(dt.Seconds(), 0.01))
			pk := meta.Pack{
				PackID:    pid,
				RemoteID:  rid,
				Size:      int64(len(data)),
				BlobCount: len(blobs),
				CreatedNS: time.Now().UnixNano(),
			}
			if _, err := p.meta.CommitPack(&pk, blobs, nil); err != nil {
				setErr(err)
			}
		}()
	}

	buf := make([]byte, p.cfg.ChunkSize)
	var fileOff int64
	for !hasErr() {
		n, rerr := io.ReadFull(f, buf)
		if n > 0 {
			chunk := buf[:n]
			h := crypto.HashBytes(chunk)
			hHex := crypto.HashHex(h)

			already := seenGlobal[hHex]
			if !already {
				if _, err := p.meta.GetBlob(hHex); err == nil {
					already = true
				}
			}
			if !already {
				// Large-file chunks always use FlagFramedRaw (tryCompress=false) for 64 KiB random seek.
				enc, flags, err := crypto.EncryptBlob(p.masterKey, h, chunk, false)
				if err != nil {
					setErr(err)
					break
				}
				// Allow tiny AEAD tag overhead (+64 KiB) so exact multiples of ChunkSize fit cleanly in TargetPackSize.
				if int64(curBuf.Len()) > 0 && int64(curBuf.Len()+len(enc)) > p.cfg.TargetPackSize+64*1024 {
					dispatchCurPack()
				}
				off := int64(curBuf.Len())
				curBuf.Write(enc)
				curBlobs = append(curBlobs, meta.Blob{
					Hash:       hHex,
					PackID:     curPackID,
					PackOffset: off,
					EncLen:     int64(len(enc)),
					RawLen:     int64(n),
					Flags:      flags,
				})
				seenGlobal[hHex] = true
			}
			if p.cfg.KeepInCache {
				_ = p.cache.PutBlob(hHex, chunk)
			}
			extents = append(extents, meta.Extent{
				FileOffset: fileOff,
				Length:     int64(n),
				BlobHash:   hHex,
			})
			fileOff += int64(n)
		}
		if errors.Is(rerr, io.EOF) || errors.Is(rerr, io.ErrUnexpectedEOF) {
			break
		}
		if rerr != nil {
			setErr(rerr)
			break
		}
	}
	if !hasErr() {
		dispatchCurPack()
	}
	uploadWG.Wait()
	if firstErr != nil {
		return firstErr
	}
	newState := meta.StateCloudOnly
	if p.cfg.KeepInCache {
		newState = meta.StateCachedClean
	}
	committed, err := p.meta.CommitPack(nil, nil, []meta.FileExtentCommit{{
		Ino:         df.Inode.Ino,
		ExpectedGen: df.Inode.DirtyGen,
		Size:        totalSize,
		Extents:     extents,
		NewState:    newState,
	}})
	if err != nil {
		return err
	}
	if len(committed) > 0 {
		p.cache.RemoveStagingFile(df.Inode.Ino, df.Inode.LocalPath)
		if p.onCommit != nil {
			p.onCommit(committed)
		}
	}
	return nil
}
