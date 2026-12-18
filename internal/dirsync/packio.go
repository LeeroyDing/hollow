package dirsync

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

var errFileChangedMidRead = errors.New("file changed while reading")

func newPackID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "p_" + hex.EncodeToString(b[:])
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// hashFileOnly streams a file via sparse-aware FastCDC to compute its exact Hollow
// ExtentRefs and ContentFingerprint without allocating or uploading any packs.
func hashFileOnly(absPath string, chunkSize int64) (extents []hsync.ExtentRef, contentHash string, size int64, mtimeNS int64, err error) {
	fi1, err := os.Lstat(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	if fi1.Size() == 0 {
		return nil, hsync.ContentFingerprint(meta.KindFile, 0, "", nil), 0, fi1.ModTime().UnixNano(), nil
	}
	f, err := os.Open(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	defer f.Close()

	if err := streamFileChunks(context.Background(), f, fi1.Size(), chunkSize, func(fileOff int64, chunk []byte) error {
		h := crypto.HashBytes(chunk)
		extents = append(extents, hsync.ExtentRef{
			FileOffset: fileOff,
			Length:     int64(len(chunk)),
			BlobHash:   crypto.HashHex(h),
		})
		return nil
	}); err != nil {
		return nil, "", 0, 0, err
	}

	fi2, err := os.Lstat(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	if fi2.Size() != fi1.Size() || fi2.ModTime().UnixNano() != fi1.ModTime().UnixNano() {
		return nil, "", 0, 0, errFileChangedMidRead
	}
	ch := hsync.ContentFingerprint(meta.KindFile, fi1.Size(), "", extents)
	return extents, ch, fi1.Size(), fi1.ModTime().UnixNano(), nil
}

// localBlobCache is a simple bounded content-addressed disk cache under <dataDir>/dirsync/blobs.
type localBlobCache struct {
	mu       sync.Mutex
	root     string
	maxBytes int64
	curBytes int64
}

func newLocalBlobCache(root string, maxBytes int64) (*localBlobCache, error) {
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	c := &localBlobCache{root: root, maxBytes: maxBytes}
	c.curBytes = c.measureBytes()
	return c, nil
}

func (c *localBlobCache) blobPath(hashHex string) string {
	if len(hashHex) < 4 {
		return filepath.Join(c.root, hashHex)
	}
	return filepath.Join(c.root, hashHex[:2], hashHex)
}

func (c *localBlobCache) measureBytes() int64 {
	var total int64
	_ = filepath.WalkDir(c.root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, ierr := d.Info(); ierr == nil {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func (c *localBlobCache) Get(hashHex string) ([]byte, bool) {
	if c == nil || hashHex == "" {
		return nil, false
	}
	raw, err := os.ReadFile(c.blobPath(hashHex))
	if err != nil {
		return nil, false
	}
	if crypto.HashHex(crypto.HashBytes(raw)) != hashHex {
		_ = os.Remove(c.blobPath(hashHex))
		return nil, false
	}
	return raw, true
}

func (c *localBlobCache) Put(hashHex string, raw []byte) {
	if c == nil || hashHex == "" || int64(len(raw)) > c.maxBytes {
		return
	}
	p := c.blobPath(hashHex)
	if _, err := os.Stat(p); err == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return
	}
	tmp := p + "." + randomHex(4) + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		_ = os.Remove(tmp)
		return
	}
	if err := replaceFileAtomic(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return
	}
	c.curBytes += int64(len(raw))
	if c.curBytes > c.maxBytes {
		c.evictLocked()
	}
}

func (c *localBlobCache) evictLocked() {
	type item struct {
		path  string
		size  int64
		mtime int64
	}
	var items []item
	var total int64
	_ = filepath.WalkDir(c.root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if fi, ierr := d.Info(); ierr == nil {
			items = append(items, item{path: p, size: fi.Size(), mtime: fi.ModTime().UnixNano()})
			total += fi.Size()
		}
		return nil
	})
	sort.Slice(items, func(i, j int) bool { return items[i].mtime < items[j].mtime })
	target := (c.maxBytes * 3) / 4
	for _, it := range items {
		if total <= target {
			break
		}
		if os.Remove(it.path) == nil {
			total -= it.size
		}
	}
	c.curBytes = total
}

// packSink abstracts deduplication lookup and pack registration so both CRDT sync
// (hsync.Engine) and low-memory SQLite snapshot-only backups share the exact same
// sparse FastCDC + SQLite-backup + encrypted pack batcher.
type packSink interface {
	CanDedupBlob(hashHex string) bool
	RegisterPack(rec hsync.PackRecord) error
	DeviceID() string
}

type enginePackSink struct {
	eng *hsync.Engine
}

func (s enginePackSink) CanDedupBlob(hashHex string) bool {
	_, ok := s.eng.CanDedupAgainstBlob(hashHex)
	return ok
}

func (s enginePackSink) RegisterPack(rec hsync.PackRecord) error {
	s.eng.RegisterLocalPack(rec)
	return nil
}

func (s enginePackSink) DeviceID() string {
	return s.eng.DeviceID()
}

const packBatcherMaxInFlight = 2

// packBatcher streams local files into deduplicated, encrypted TargetPackSize packs
// with a bounded async upload pool (max 2 concurrent packs in flight) and registers
// every uploaded pack with its sink on the caller goroutine BEFORE metadata references its blobs.
type readyPack struct {
	seq uint64
	rec hsync.PackRecord
}

type packBatcher struct {
	cfg         Config
	sink        packSink
	backend     store.Backend
	blobCache   *localBlobCache
	onFlushed   func() error
	onWatermark func(committedSeq uint64) error

	curPackID      string
	curPackSeq     uint64
	nextPackSeq    uint64
	lastTouchedSeq uint64
	curBuf         bytes.Buffer
	curBlobs       []hsync.BlobRecord
	inCurPack      map[string]bool

	committedSeqs      map[uint64]bool
	committedWatermark uint64

	sem          chan struct{}
	wg           sync.WaitGroup
	mu           sync.Mutex
	inFlight     int
	inFlightBlob map[string]int
	ready        []readyPack
	asyncErr     error
	upCtx        context.Context
	upCancel     context.CancelFunc

	uploadedPacks   int
	uploadedBytes   int64
	dedupSavedBytes int64
}

func newPackBatcher(cfg Config, eng *hsync.Engine, backend store.Backend, cache *localBlobCache) *packBatcher {
	return newPackBatcherWithSink(cfg, enginePackSink{eng: eng}, backend, cache)
}

func newPackBatcherWithSink(cfg Config, sink packSink, backend store.Backend, cache *localBlobCache) *packBatcher {
	return &packBatcher{
		cfg:           cfg,
		sink:          sink,
		backend:       backend,
		blobCache:     cache,
		inCurPack:     make(map[string]bool),
		committedSeqs: make(map[uint64]bool),
		sem:           make(chan struct{}, packBatcherMaxInFlight),
		inFlightBlob:  make(map[string]int),
	}
}

// LastTouchedSeq returns the highest pack sequence number referenced by blobs staged so far.
// Entries tagged with this seq are safe to commit to SQLite once CommittedWatermark() >= seq.
func (b *packBatcher) LastTouchedSeq() uint64 { return b.lastTouchedSeq }

// CommittedWatermark returns the highest contiguous pack sequence W where all packs 1..W are durable.
func (b *packBatcher) CommittedWatermark() uint64 { return b.committedWatermark }

// HasUncommitted reports whether any staged or in-flight pack has not yet been durably registered.
func (b *packBatcher) HasUncommitted() bool {
	if b.curBuf.Len() > 0 {
		return true
	}
	b.mu.Lock()
	pending := b.inFlight > 0 || len(b.ready) > 0
	b.mu.Unlock()
	return pending
}

// Abort cancels and waits for any in-flight async pack uploads, then drains & checkpoints
// any packs that already completed before cancellation (safe to defer on error paths).
func (b *packBatcher) Abort() {
	b.mu.Lock()
	cancel := b.upCancel
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	b.wg.Wait()
	b.mu.Lock()
	b.upCtx = nil
	b.upCancel = nil
	b.mu.Unlock()
	_ = b.drainReady()
}

func (b *packBatcher) isBlobInFlight(hashHex string) bool {
	b.mu.Lock()
	ok := b.inFlightBlob[hashHex] > 0
	b.mu.Unlock()
	return ok
}

// DrainReady registers completed async pack uploads on the caller goroutine (single-threaded SQLite/Engine access)
// and advances the contiguous committedWatermark so crash-resume checkpoints can persist safely.
func (b *packBatcher) DrainReady() error { return b.drainReady() }

func (b *packBatcher) drainReady() error {
	b.mu.Lock()
	ready := b.ready
	b.ready = nil
	aerr := b.asyncErr
	b.mu.Unlock()

	prevWM := b.committedWatermark
	for _, rp := range ready {
		if err := b.sink.RegisterPack(rp.rec); err != nil {
			return fmt.Errorf("register pack %s: %w", rp.rec.PackID, err)
		}
		b.uploadedPacks++
		b.uploadedBytes += rp.rec.Size
		b.committedSeqs[rp.seq] = true
		b.mu.Lock()
		for _, br := range rp.rec.Blobs {
			if c := b.inFlightBlob[br.Hash]; c <= 1 {
				delete(b.inFlightBlob, br.Hash)
			} else {
				b.inFlightBlob[br.Hash] = c - 1
			}
		}
		b.mu.Unlock()
	}
	for b.committedSeqs[b.committedWatermark+1] {
		b.committedWatermark++
		delete(b.committedSeqs, b.committedWatermark)
	}
	if b.committedWatermark > prevWM && b.onWatermark != nil {
		if err := b.onWatermark(b.committedWatermark); err != nil {
			return err
		}
	}
	return aerr
}

func (b *packBatcher) ensurePackLocked() {
	if b.curPackID == "" {
		b.nextPackSeq++
		b.curPackSeq = b.nextPackSeq
		b.curPackID = newPackID()
	}
}

// StageFile streams absPath via sparse-aware FastCDC, verifies stability before & after reading,
// deduplicates against live non-tombstoned vault blobs (respecting Offline Dedup Guard),
// and queues/flushes encrypted packs.
func (b *packBatcher) StageFile(ctx context.Context, absPath, relPath string) (extents []hsync.ExtentRef, contentHash string, size int64, mtimeNS int64, err error) {
	return b.stageFileInternal(ctx, absPath, relPath, true)
}

// stageFileInternal stages absPath (or a consistent snapshot temp file when checkStability=false).
func (b *packBatcher) stageFileInternal(ctx context.Context, absPath, relPath string, checkStability bool) (extents []hsync.ExtentRef, contentHash string, size int64, mtimeNS int64, err error) {
	fi1, err := os.Lstat(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	if fi1.Size() == 0 {
		return nil, hsync.ContentFingerprint(meta.KindFile, 0, "", nil), 0, fi1.ModTime().UnixNano(), nil
	}
	f, err := os.Open(absPath)
	if err != nil {
		return nil, "", 0, 0, err
	}
	defer f.Close()

	_, _, maxSz, _, _ := cdcParams(b.cfg.ChunkSize)
	isMultiChunk := fi1.Size() > int64(maxSz)

	type pendingChunk struct {
		hashHex string
		raw     []byte
		rawLen  int64
		enc     []byte
		flags   uint8
	}
	var buffered []pendingChunk

	if err := streamFileChunks(ctx, f, fi1.Size(), b.cfg.ChunkSize, func(fileOff int64, chunk []byte) error {
		n := len(chunk)
		h := crypto.HashBytes(chunk)
		hHex := crypto.HashHex(h)
		extents = append(extents, hsync.ExtentRef{
			FileOffset: fileOff,
			Length:     int64(n),
			BlobHash:   hHex,
		})

		alreadyHave := b.inCurPack[hHex] || b.isBlobInFlight(hHex)
		if !alreadyHave {
			if b.sink.CanDedupBlob(hHex) {
				alreadyHave = true
			}
		}
		if !alreadyHave {
			for _, pc := range buffered {
				if pc.hashHex == hHex {
					alreadyHave = true
					break
				}
			}
		}

		if alreadyHave {
			b.dedupSavedBytes += int64(n)
			return nil
		}

		compMode := b.cfg.Compression
		if n > cdcMaxChunk || !crypto.ShouldTryCompress(filepath.Base(relPath), n) {
			compMode = crypto.CompressionOff
		}
		enc, flags, eerr := crypto.EncryptBlobWithMode(b.cfg.MasterKey, h, chunk, compMode)
		if eerr != nil {
			return eerr
		}
		if !isMultiChunk && checkStability {
			var rawCopy []byte
			if b.blobCache != nil {
				rawCopy = make([]byte, n)
				copy(rawCopy, chunk)
			}
			buffered = append(buffered, pendingChunk{hashHex: hHex, raw: rawCopy, enc: enc, flags: flags, rawLen: int64(n)})
			return nil
		}
		var rawForCache []byte
		if b.blobCache != nil {
			rawForCache = make([]byte, n)
			copy(rawForCache, chunk)
		}
		return b.appendEncryptedChunk(ctx, hHex, rawForCache, int64(n), enc, flags)
	}); err != nil {
		return nil, "", 0, 0, err
	}

	if checkStability {
		fi2, err := os.Lstat(absPath)
		if err != nil {
			return nil, "", 0, 0, err
		}
		if fi2.Size() != fi1.Size() || fi2.ModTime().UnixNano() != fi1.ModTime().UnixNano() {
			return nil, "", 0, 0, errFileChangedMidRead
		}
	}

	for _, pc := range buffered {
		if err := b.appendEncryptedChunk(ctx, pc.hashHex, pc.raw, pc.rawLen, pc.enc, pc.flags); err != nil {
			return nil, "", 0, 0, err
		}
	}

	ch := hsync.ContentFingerprint(meta.KindFile, fi1.Size(), "", extents)
	return extents, ch, fi1.Size(), fi1.ModTime().UnixNano(), nil
}

func (b *packBatcher) appendEncryptedChunk(ctx context.Context, hashHex string, raw []byte, rawLen int64, enc []byte, flags uint8) error {
	b.ensurePackLocked()
	if b.curBuf.Len() > 0 && int64(b.curBuf.Len()+len(enc)) > b.cfg.TargetPackSize+64*1024 {
		if err := b.enqueueCurPack(ctx); err != nil {
			return err
		}
		b.ensurePackLocked()
	}
	off := int64(b.curBuf.Len())
	b.curBuf.Write(enc)
	b.curBlobs = append(b.curBlobs, hsync.BlobRecord{
		Hash:       hashHex,
		PackID:     b.curPackID,
		PackOffset: off,
		EncLen:     int64(len(enc)),
		RawLen:     rawLen,
		Flags:      flags,
	})
	b.inCurPack[hashHex] = true
	if b.curPackSeq > b.lastTouchedSeq {
		b.lastTouchedSeq = b.curPackSeq
	}
	if b.blobCache != nil && len(raw) > 0 {
		b.blobCache.Put(hashHex, raw)
	}

	const maxBlobsPerPack = 16384
	if int64(b.curBuf.Len()) >= b.cfg.TargetPackSize || len(b.curBlobs) >= maxBlobsPerPack {
		return b.enqueueCurPack(ctx)
	}
	return nil
}

// enqueueCurPack hands the current sealed pack buffer to the bounded async uploader pool.
func (b *packBatcher) enqueueCurPack(ctx context.Context) error {
	if err := b.drainReady(); err != nil {
		return err
	}
	if b.curBuf.Len() == 0 {
		return nil
	}

	// Acquire bounded upload slot (backpressure keeps peak heap bounded at <= 3 packs).
	select {
	case b.sem <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := b.drainReady(); err != nil {
		<-b.sem
		return err
	}

	packID := b.curPackID
	packSeq := b.curPackSeq
	// Trim payload to exact length if buffer over-grew by doubling, preventing 2x peak RSS spikes.
	rawBytes := b.curBuf.Bytes()
	var payload []byte
	if cap(rawBytes) > len(rawBytes)+len(rawBytes)/4 {
		payload = make([]byte, len(rawBytes))
		copy(payload, rawBytes)
	} else {
		payload = rawBytes
	}
	blobs := b.curBlobs
	createdNS := b.cfg.NowFn().UnixNano()
	originDev := b.sink.DeviceID()

	// Hand ownership of payload & blobs to the uploader goroutine; start fresh buffer.
	b.curPackID = ""
	b.curPackSeq = 0
	b.curBuf = bytes.Buffer{}
	b.curBlobs = nil
	b.inCurPack = make(map[string]bool)

	b.mu.Lock()
	if b.upCtx == nil {
		b.upCtx, b.upCancel = context.WithCancel(ctx)
	}
	uctx := b.upCtx
	b.inFlight++
	for _, br := range blobs {
		b.inFlightBlob[br.Hash]++
	}
	b.mu.Unlock()

	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		defer func() { <-b.sem }()

		rid, err := b.backend.PutPack(uctx, packID, payload)
		b.mu.Lock()
		defer b.mu.Unlock()
		b.inFlight--
		if err != nil {
			if b.asyncErr == nil {
				b.asyncErr = fmt.Errorf("upload pack %s: %w", packID, err)
				if b.upCancel != nil {
					b.upCancel()
				}
			}
			return
		}
		for i := range blobs {
			blobs[i].RemoteID = rid
		}
		size := int64(len(payload))
		payload = nil // release ciphertext buffer immediately upon PutPack completion
		b.ready = append(b.ready, readyPack{
			seq: packSeq,
			rec: hsync.PackRecord{
				PackID:       packID,
				RemoteID:     rid,
				Size:         size,
				BlobCount:    len(blobs),
				CreatedNS:    createdNS,
				OriginDevice: originDev,
				Blobs:        blobs,
			},
		})
	}()
	return nil
}

// Flush uploads any staged encrypted blobs, waits for all in-flight pack uploads to complete,
// registers every pack with its sink, and invokes onFlushed once durable.
func (b *packBatcher) Flush(ctx context.Context) error {
	enqErr := b.enqueueCurPack(ctx)
	b.wg.Wait()
	b.mu.Lock()
	cancel := b.upCancel
	b.upCtx = nil
	b.upCancel = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	drainErr := b.drainReady()
	if enqErr != nil {
		return enqErr
	}
	if drainErr != nil {
		return drainErr
	}
	if b.onFlushed != nil {
		if err := b.onFlushed(); err != nil {
			return err
		}
	}
	return nil
}

// blobFetcher downloads and decrypts blobs using (1) local blob cache,
// (2) zero-bandwidth copy from existing local baseline files, and
// (3) pack-coalesced concurrent cloud range downloads.
type blobFetcher struct {
	masterKey    [32]byte
	backend      store.Backend
	blobCache    *localBlobCache
	maxDownloads int
	downBytes    atomic.Int64
}

func newBlobFetcher(masterKey [32]byte, backend store.Backend, cache *localBlobCache, maxDownloads int) *blobFetcher {
	if maxDownloads <= 0 {
		maxDownloads = 4
	}
	return &blobFetcher{
		masterKey:    masterKey,
		backend:      backend,
		blobCache:    cache,
		maxDownloads: maxDownloads,
	}
}

func (f *blobFetcher) DownloadedBytes() int64 { return f.downBytes.Load() }

func readVerifiedLocalBlob(loc localBlobLoc, expectedHash string) ([]byte, bool) {
	fp, err := os.Open(loc.AbsPath)
	if err != nil {
		return nil, false
	}
	defer fp.Close()
	buf := make([]byte, loc.Length)
	if _, err := fp.ReadAt(buf, loc.Offset); err != nil {
		return nil, false
	}
	if crypto.HashHex(crypto.HashBytes(buf)) != expectedHash {
		return nil, false
	}
	return buf, true
}

// Prefetch coalesces cloud range downloads by PackID for small/medium batches so downloading
// hundreds of small files only issues a few range GETs instead of one per file.
func (f *blobFetcher) Prefetch(ctx context.Context, records []hsync.BlobRecord, localSources map[string]localBlobLoc) error {
	if len(records) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(records))
	byPack := make(map[string][]hsync.BlobRecord)
	for _, r := range records {
		if r.Hash == "" || seen[r.Hash] {
			continue
		}
		seen[r.Hash] = true
		if _, ok := f.blobCache.Get(r.Hash); ok {
			continue
		}
		if loc, ok := localSources[r.Hash]; ok {
			if raw, ok := readVerifiedLocalBlob(loc, r.Hash); ok {
				f.blobCache.Put(r.Hash, raw)
				continue
			}
		}
		byPack[r.PackID] = append(byPack[r.PackID], r)
	}
	if len(byPack) == 0 {
		return nil
	}

	type rangeJob struct {
		remoteID string
		start    int64
		end      int64
		blobs    []hsync.BlobRecord
	}
	const maxGap = 256 * 1024
	const maxSpan = 16 * 1024 * 1024

	var jobs []rangeJob
	for _, list := range byPack {
		sort.Slice(list, func(i, j int) bool { return list[i].PackOffset < list[j].PackOffset })
		var cur *rangeJob
		for _, br := range list {
			brEnd := br.PackOffset + br.EncLen
			if cur == nil || br.PackOffset-cur.end > maxGap || brEnd-cur.start > maxSpan {
				jobs = append(jobs, rangeJob{
					remoteID: br.RemoteID,
					start:    br.PackOffset,
					end:      brEnd,
					blobs:    []hsync.BlobRecord{br},
				})
				cur = &jobs[len(jobs)-1]
			} else {
				if brEnd > cur.end {
					cur.end = brEnd
				}
				cur.blobs = append(cur.blobs, br)
			}
		}
	}

	sem := make(chan struct{}, f.maxDownloads)
	var wg sync.WaitGroup
	var firstErr error
	var errMu sync.Mutex

	for _, job := range jobs {
		job := job
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				errMu.Lock()
				if firstErr == nil {
					firstErr = ctx.Err()
				}
				errMu.Unlock()
				return
			}
			spanLen := job.end - job.start
			encSpan, err := f.backend.GetRange(ctx, job.remoteID, job.start, spanLen)
			if err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = fmt.Errorf("fetch range %s [%d+%d]: %w", job.remoteID, job.start, spanLen, err)
				}
				errMu.Unlock()
				return
			}
			f.downBytes.Add(int64(len(encSpan)))
			for _, br := range job.blobs {
				relOff := br.PackOffset - job.start
				if relOff < 0 || relOff+br.EncLen > int64(len(encSpan)) {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("short cloud range for blob %s", br.Hash)
					}
					errMu.Unlock()
					return
				}
				h, herr := crypto.ParseHashHex(br.Hash)
				if herr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = herr
					}
					errMu.Unlock()
					return
				}
				raw, derr := crypto.DecryptBlob(f.masterKey, h, encSpan[relOff:relOff+br.EncLen], br.RawLen, br.Flags)
				if derr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("decrypt blob %s: %w", br.Hash, derr)
					}
					errMu.Unlock()
					return
				}
				if crypto.HashHex(crypto.HashBytes(raw)) != br.Hash {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("integrity mismatch for blob %s", br.Hash)
					}
					errMu.Unlock()
					return
				}
				f.blobCache.Put(br.Hash, raw)
			}
		}()
	}
	wg.Wait()
	return firstErr
}

// FetchOne returns verified plaintext bytes for one blob (hitting cache, local disk, or cloud).
func (f *blobFetcher) FetchOne(ctx context.Context, br hsync.BlobRecord, localSources map[string]localBlobLoc) ([]byte, error) {
	if raw, ok := f.blobCache.Get(br.Hash); ok {
		return raw, nil
	}
	if loc, ok := localSources[br.Hash]; ok {
		if raw, ok := readVerifiedLocalBlob(loc, br.Hash); ok {
			f.blobCache.Put(br.Hash, raw)
			return raw, nil
		}
	}
	enc, err := f.backend.GetRange(ctx, br.RemoteID, br.PackOffset, br.EncLen)
	if err != nil {
		return nil, fmt.Errorf("fetch blob %s from %s: %w", br.Hash, br.RemoteID, err)
	}
	f.downBytes.Add(int64(len(enc)))
	h, err := crypto.ParseHashHex(br.Hash)
	if err != nil {
		return nil, err
	}
	raw, err := crypto.DecryptBlob(f.masterKey, h, enc, br.RawLen, br.Flags)
	if err != nil {
		return nil, fmt.Errorf("decrypt blob %s: %w", br.Hash, err)
	}
	if crypto.HashHex(crypto.HashBytes(raw)) != br.Hash {
		return nil, fmt.Errorf("integrity mismatch for blob %s", br.Hash)
	}
	f.blobCache.Put(br.Hash, raw)
	return raw, nil
}
