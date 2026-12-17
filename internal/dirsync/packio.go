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

// packBatcher streams local files into deduplicated, encrypted TargetPackSize packs
// and registers every pack with its sink BEFORE any metadata references its blobs.
type packBatcher struct {
	cfg       Config
	sink      packSink
	backend   store.Backend
	blobCache *localBlobCache
	onFlushed func() error

	curPackID string
	curBuf    bytes.Buffer
	curBlobs  []hsync.BlobRecord
	inCurPack map[string]bool

	uploadedPacks   int
	uploadedBytes   int64
	dedupSavedBytes int64
}

func newPackBatcher(cfg Config, eng *hsync.Engine, backend store.Backend, cache *localBlobCache) *packBatcher {
	return newPackBatcherWithSink(cfg, enginePackSink{eng: eng}, backend, cache)
}

func newPackBatcherWithSink(cfg Config, sink packSink, backend store.Backend, cache *localBlobCache) *packBatcher {
	return &packBatcher{
		cfg:       cfg,
		sink:      sink,
		backend:   backend,
		blobCache: cache,
		inCurPack: make(map[string]bool),
	}
}

func (b *packBatcher) ensurePackLocked() {
	if b.curPackID == "" {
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

		alreadyHave := b.inCurPack[hHex]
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
		rawCopy := make([]byte, n)
		copy(rawCopy, chunk)
		if !isMultiChunk && checkStability {
			buffered = append(buffered, pendingChunk{hashHex: hHex, raw: rawCopy, enc: enc, flags: flags})
			return nil
		}
		return b.appendEncryptedChunk(ctx, hHex, rawCopy, enc, flags)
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
		if err := b.appendEncryptedChunk(ctx, pc.hashHex, pc.raw, pc.enc, pc.flags); err != nil {
			return nil, "", 0, 0, err
		}
	}

	ch := hsync.ContentFingerprint(meta.KindFile, fi1.Size(), "", extents)
	return extents, ch, fi1.Size(), fi1.ModTime().UnixNano(), nil
}

func (b *packBatcher) appendEncryptedChunk(ctx context.Context, hashHex string, raw, enc []byte, flags uint8) error {
	b.ensurePackLocked()
	if b.curBuf.Len() > 0 && int64(b.curBuf.Len()+len(enc)) > b.cfg.TargetPackSize+64*1024 {
		if err := b.Flush(ctx); err != nil {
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
		RawLen:     int64(len(raw)),
		Flags:      flags,
	})
	b.inCurPack[hashHex] = true
	b.blobCache.Put(hashHex, raw)

	const maxBlobsPerPack = 16384
	if int64(b.curBuf.Len()) >= b.cfg.TargetPackSize || len(b.curBlobs) >= maxBlobsPerPack {
		return b.Flush(ctx)
	}
	return nil
}

// Flush uploads any staged encrypted blobs as an immutable pack and registers it in Engine.
func (b *packBatcher) Flush(ctx context.Context) error {
	if b.curBuf.Len() == 0 {
		return nil
	}
	packID := b.curPackID
	payload := b.curBuf.Bytes()
	rid, err := b.backend.PutPack(ctx, packID, payload)
	if err != nil {
		return fmt.Errorf("upload pack %s: %w", packID, err)
	}
	blobs := make([]hsync.BlobRecord, len(b.curBlobs))
	for i, br := range b.curBlobs {
		br.RemoteID = rid
		blobs[i] = br
	}
	if err := b.sink.RegisterPack(hsync.PackRecord{
		PackID:       packID,
		RemoteID:     rid,
		Size:         int64(len(payload)),
		BlobCount:    len(blobs),
		CreatedNS:    b.cfg.NowFn().UnixNano(),
		OriginDevice: b.sink.DeviceID(),
		Blobs:        blobs,
	}); err != nil {
		return fmt.Errorf("register pack %s: %w", packID, err)
	}
	b.uploadedPacks++
	b.uploadedBytes += int64(len(payload))
	b.curPackID = ""
	b.curBuf.Reset()
	b.curBlobs = nil
	b.inCurPack = make(map[string]bool)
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
