package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zan/hollow/internal/cache"
	"github.com/zan/hollow/internal/crypto"
	"github.com/zan/hollow/internal/ignore"
	"github.com/zan/hollow/internal/meta"
	"github.com/zan/hollow/internal/pack"
	"github.com/zan/hollow/internal/store"
)

// sfGroup is a lightweight single-flight deduplicator keyed by string.
type sfCall struct {
	wg  sync.WaitGroup
	val any
	err error
}

type sfGroup struct {
	mu    sync.Mutex
	calls map[string]*sfCall
}

func (g *sfGroup) Do(key string, fn func() (any, error)) (any, error) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall)
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err
	}
	c := &sfCall{}
	c.wg.Add(1)
	g.calls[key] = c
	g.mu.Unlock()

	c.val, c.err = fn()
	c.wg.Done()

	g.mu.Lock()
	delete(g.calls, key)
	g.mu.Unlock()
	return c.val, c.err
}

type packHitRecord struct {
	lastHit time.Time
	hits    int
	fetched bool
}

type seqState struct {
	winStart  int64
	winEnd    int64
	seqBytes  int64
	inSeq     bool
	updatedAt time.Time
}

type Config struct {
	PrefetchWorkers int           // async sequential lookahead concurrency (default 4 packs = ~128 MiB in flight)
	LookaheadPacks  int           // number of upcoming 32 MiB packs to prefetch sequentially (default 4)
	PackHitWindow   time.Duration // window for 2nd cold read in a pack to trigger whole-pack fetch (default 30s)
	AutoSnapshot    bool          // automatically upload encrypted metadata snapshot after upload batches settle
	AutoGCInterval  time.Duration // Gear-1 automatic dead-pack GC interval (0 = disabled; 0 bandwidth!)
	AutoGCGrace     time.Duration // minimum pack age before automatic GC touches it (default 24h)
	AutoRepack      bool          // Gear-2 automatic sparse-pack compaction (false by default to protect home bandwidth)
}

func DefaultConfig() Config {
	return Config{
		PrefetchWorkers: 4,
		LookaheadPacks:  4,
		PackHitWindow:   30 * time.Second,
		AutoSnapshot:    false, // enabled explicitly in hollow mount daemon
		AutoGCInterval:  0,
		AutoGCGrace:     24 * time.Hour,
		AutoRepack:      false,
	}
}

type Metrics struct {
	LocalHits       atomic.Int64
	FrameFetches    atomic.Int64
	BlobFetches     atomic.Int64
	WholePackFetches atomic.Int64
	PrefetchHits    atomic.Int64
}

// FS is the platform-agnostic Hollow virtual filesystem core.
type FS struct {
	cfg       Config
	masterKey [32]byte
	meta      *meta.Store
	cache     *cache.Store
	backend   store.Backend
	packer    *pack.Packer

	// Fixed striped inode locks (zero allocations, zero leak over millions of temp files).
	inoStripes [1024]sync.Mutex

	// Active open write handles (keeps staging *os.File open & blocks packer until closed).
	writersMu sync.Mutex
	writers   map[int64]*openWriter

	// Pinned blob hashes kept in RAM for O(1) LRU eviction protection.
	pinMu       sync.RWMutex
	pinnedBlobs map[string]bool

	// Cached extents for clean/cloud files (invalidated on write/commit/unlink).
	extMu    sync.RWMutex
	extCache map[int64][]meta.ExtentWithBlob

	// Pack metadata cache: packID -> blobCount (avoids extra queries on hot cold-read path).
	packInfoMu sync.RWMutex
	packBlobs  map[string][]meta.Blob

	// Adaptive cold-read trackers.
	hitMu      sync.Mutex
	packHits   map[string]*packHitRecord
	packCached map[string]bool // packs already fully hydrated into local blob cache
	seqMu      sync.Mutex
	seqTrack   map[int64]*seqState

	sf          sfGroup
	prefetchSem chan struct{}
	gcMu        sync.Mutex

	snapDirtyMu      sync.Mutex
	metaDirtyForSnap bool
	lastCommitAt     time.Time
	maintStop        chan struct{}
	maintWG          sync.WaitGroup

	Metrics Metrics
}

func New(cfg Config, packCfg pack.Config, masterKey [32]byte, m *meta.Store, c *cache.Store, b store.Backend) *FS {
	if cfg.PrefetchWorkers <= 0 {
		cfg.PrefetchWorkers = 4
	}
	if cfg.LookaheadPacks <= 0 {
		cfg.LookaheadPacks = 4
	}
	if cfg.PackHitWindow <= 0 {
		cfg.PackHitWindow = 30 * time.Second
	}
	f := &FS{
		cfg:         cfg,
		masterKey:   masterKey,
		meta:        m,
		cache:       c,
		backend:     b,
		writers:     make(map[int64]*openWriter),
		pinnedBlobs: make(map[string]bool),
		extCache:    make(map[int64][]meta.ExtentWithBlob),
		packBlobs:   make(map[string][]meta.Blob),
		packHits:    make(map[string]*packHitRecord),
		packCached:  make(map[string]bool),
		seqTrack:    make(map[int64]*seqState),
		prefetchSem: make(chan struct{}, cfg.PrefetchWorkers),
	}
	c.SetPinChecker(f.isBlobPinned)
	f.packer = pack.NewPacker(packCfg, masterKey, m, c, b, func(inos []int64) {
		f.invalidateExtents(inos)
		f.refreshPinnedBlobs()
		f.snapDirtyMu.Lock()
		f.metaDirtyForSnap = true
		f.lastCommitAt = time.Now()
		f.snapDirtyMu.Unlock()
	})
	f.packer.SetOpenWriteChecker(f.isOpenForWrite)
	return f
}

func (f *FS) isBlobPinned(hash string) bool {
	f.pinMu.RLock()
	ok := f.pinnedBlobs[hash]
	f.pinMu.RUnlock()
	return ok
}

func (f *FS) refreshPinnedBlobs() {
	m, err := f.meta.ListPinnedBlobHashes()
	if err != nil {
		return
	}
	f.pinMu.Lock()
	f.pinnedBlobs = m
	f.pinMu.Unlock()
}

// RecoverOnStartup cleans partial crash files, reconciles dirty staging files, and reloads pinned blob protection.
func (f *FS) RecoverOnStartup() {
	if removed := f.cache.CleanTempFiles(); removed > 0 {
		log.Printf("recovery: removed %d stale temp files", removed)
	}
	dirty, err := f.meta.ListAllDirtyInodes()
	if err == nil && len(dirty) > 0 {
		reconciled := 0
		rolledBack := 0
		for _, n := range dirty {
			stg := f.cache.StagingFilePath(n.Ino, n.LocalPath)
			fi, serr := os.Stat(stg)
			if serr == nil {
				if fi.Size() != n.Size {
					_, _ = f.meta.MarkDirty(n.Ino, fi.Size(), fi.ModTime().UnixNano(), n.LocalPath)
					reconciled++
				}
				_ = f.meta.MarkClosed(n.Ino)
				continue
			}
			// Staging file missing: if clean extents exist in cloud, roll back safely to CLOUD_ONLY.
			if exts, eerr := f.meta.GetExtents(n.Ino); eerr == nil && len(exts) > 0 {
				_ = f.meta.SetState(n.Ino, meta.StateCloudOnly)
				rolledBack++
			} else if n.Size == 0 {
				if sf, cerr := os.OpenFile(stg, os.O_CREATE|os.O_RDWR, 0o600); cerr == nil {
					_ = sf.Close()
				}
				_ = f.meta.MarkClosed(n.Ino)
			} else {
				log.Printf("recovery: WARNING dirty inode %d missing staging file %s (size=%d)", n.Ino, stg, n.Size)
			}
		}
		if reconciled > 0 || rolledBack > 0 {
			log.Printf("recovery: checked %d dirty inodes (reconciled=%d, rolled_back_to_cloud=%d)", len(dirty), reconciled, rolledBack)
		}
	}
	f.refreshPinnedBlobs()
}

func (f *FS) Start(ctx context.Context) {
	f.RecoverOnStartup()
	f.packer.Start(ctx)
	f.startMaintenance(ctx)
}

func (f *FS) Stop() {
	if f.maintStop != nil {
		select {
		case <-f.maintStop:
		default:
			close(f.maintStop)
		}
		f.maintWG.Wait()
	}
	f.packer.Stop()
}
func (f *FS) FlushAll(ctx context.Context) error {
	return f.packer.FlushAll(ctx)
}
func (f *FS) Meta() *meta.Store      { return f.meta }
func (f *FS) Cache() *cache.Store    { return f.cache }
func (f *FS) Backend() store.Backend { return f.backend }
func (f *FS) Packer() *pack.Packer   { return f.packer }

func (f *FS) inoLock(ino int64) *sync.Mutex {
	return &f.inoStripes[uint64(ino)%uint64(len(f.inoStripes))]
}

func (f *FS) invalidateExtents(inos []int64) {
	f.extMu.Lock()
	for _, ino := range inos {
		delete(f.extCache, ino)
	}
	f.extMu.Unlock()
}

func (f *FS) getExtents(ino int64) ([]meta.ExtentWithBlob, error) {
	f.extMu.RLock()
	exts, ok := f.extCache[ino]
	f.extMu.RUnlock()
	if ok {
		return exts, nil
	}
	exts, err := f.meta.GetExtents(ino)
	if err != nil {
		return nil, err
	}
	f.extMu.Lock()
	f.extCache[ino] = exts
	f.extMu.Unlock()
	return exts, nil
}

func (f *FS) getPackBlobs(packID string) ([]meta.Blob, error) {
	f.packInfoMu.RLock()
	blobs, ok := f.packBlobs[packID]
	f.packInfoMu.RUnlock()
	if ok {
		return blobs, nil
	}
	blobs, _, err := f.meta.GetPackBlobs(packID)
	if err != nil {
		return nil, err
	}
	f.packInfoMu.Lock()
	f.packBlobs[packID] = blobs
	f.packInfoMu.Unlock()
	return blobs, nil
}

// Metadata operations (all <0.1ms local SQLite), including virtual read-only /.snapshots/.
func (f *FS) GetAttr(ino int64) (*meta.Inode, error) {
	if isSnapIno(ino) {
		return f.snapGetAttr(ino)
	}
	n, err := f.meta.GetInode(ino)
	if err != nil {
		// Handle POSIX fstat() on an open-but-unlinked file handle!
		if errors.Is(err, meta.ErrNotFound) {
			if sz, mt, ok := f.liveOpenSize(ino); ok {
				return &meta.Inode{
					Ino:     ino,
					Kind:    meta.KindFile,
					Mode:    0o600,
					Size:    sz,
					MtimeNS: mt,
					CtimeNS: mt,
					State:   meta.StateLocalDirty,
				}, nil
			}
		}
		return nil, err
	}
	if sz, mt, ok := f.liveOpenSize(ino); ok {
		n.Size = sz
		if mt > 0 {
			n.MtimeNS = mt
		}
	}
	return n, nil
}

func (f *FS) Lookup(parent int64, name string) (*meta.Inode, error) {
	if parent == 1 && name == ".snapshots" {
		return f.snapGetAttr(snapRootIno)
	}
	if isSnapIno(parent) {
		return f.snapLookup(parent, name)
	}
	return f.meta.Lookup(parent, name)
}

func (f *FS) LookupPath(relPath string) (*meta.Inode, error) {
	clean := path.Clean("/" + relPath)
	if clean == "/.snapshots" || strings.HasPrefix(clean, "/.snapshots/") {
		return f.snapLookupPath(clean)
	}
	return f.meta.LookupPath(clean)
}

func (f *FS) ReadDir(parent int64) ([]meta.DirEntry, error) {
	if isSnapIno(parent) {
		return f.snapReadDir(parent)
	}
	entries, err := f.meta.ListDir(parent)
	if err != nil {
		return nil, err
	}
	if parent == 1 {
		if snaps, serr := f.meta.ListSnapshots(); serr == nil && len(snaps) > 0 {
			snode, _ := f.snapGetAttr(snapRootIno)
			entries = append(entries, meta.DirEntry{Name: ".snapshots", Inode: *snode})
		}
	}
	return entries, nil
}

func (f *FS) Mkdir(parent int64, name string, mode uint32) (*meta.Inode, error) {
	if isSnapIno(parent) || (parent == 1 && name == ".snapshots") {
		return nil, meta.ErrReadOnly
	}
	return f.meta.Mkdir(parent, name, mode)
}
func (f *FS) MkdirAll(relPath string, mode uint32) (*meta.Inode, error) {
	return f.meta.MkdirAll(relPath, mode)
}
func (f *FS) Symlink(parent int64, name, target string) (*meta.Inode, error) {
	if isSnapIno(parent) {
		return nil, meta.ErrReadOnly
	}
	return f.meta.Symlink(parent, name, target)
}
func (f *FS) SetAttr(ino int64, mode *uint32, mtimeNS *int64) error {
	if isSnapIno(ino) {
		return meta.ErrReadOnly
	}
	return f.meta.SetAttr(ino, mode, mtimeNS)
}

func (f *FS) CreateFile(parent int64, name string, mode uint32) (*meta.Inode, error) {
	if isSnapIno(parent) || (parent == 1 && name == ".snapshots") {
		return nil, meta.ErrReadOnly
	}
	n, err := f.meta.CreateFile(parent, name, mode)
	if err != nil {
		return nil, err
	}
	// Create empty staging file immediately so subsequent opens/writes find it.
	stg := f.cache.StagingFilePath(n.Ino, "")
	sf, err := os.OpenFile(stg, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err == nil {
		_ = sf.Close()
	}
	return n, nil
}

func (f *FS) Unlink(parent int64, name string) error {
	if isSnapIno(parent) {
		return meta.ErrReadOnly
	}
	child, err := f.meta.Lookup(parent, name)
	if err != nil {
		return err
	}
	mu := f.inoLock(child.Ino)
	mu.Lock()
	defer mu.Unlock()
	removed, err := f.meta.Unlink(parent, name)
	if err != nil {
		return err
	}
	f.invalidateExtents([]int64{removed})
	if child.State == meta.StateLocalDirty {
		f.cache.RemoveStagingFile(child.Ino, child.LocalPath)
	}
	return nil
}

func (f *FS) Rmdir(parent int64, name string) error {
	if isSnapIno(parent) {
		return meta.ErrReadOnly
	}
	return f.meta.Rmdir(parent, name)
}

func (f *FS) Rename(oldParent int64, oldName string, newParent int64, newName string) error {
	if isSnapIno(oldParent) || isSnapIno(newParent) {
		return meta.ErrReadOnly
	}
	replaced, err := f.meta.Rename(oldParent, oldName, newParent, newName)
	if err != nil {
		return err
	}
	if replaced != 0 {
		f.invalidateExtents([]int64{replaced})
		f.cache.RemoveStagingFile(replaced, "")
	}
	return nil
}

// ReadAt reads len(dest) bytes from ino at file offset off.
func (f *FS) ReadAt(ctx context.Context, ino int64, dest []byte, off int64) (int, error) {
	if len(dest) == 0 {
		return 0, nil
	}
	snapView := isSnapIno(ino)
	var node *meta.Inode
	var err error
	if snapView {
		node, err = f.snapGetAttr(ino)
	} else {
		node, err = f.meta.GetInode(ino)
	}
	if err != nil {
		return 0, err
	}
	if node.Kind != meta.KindFile {
		return 0, meta.ErrIsDir
	}
	if off >= node.Size {
		return 0, io.EOF
	}
	if off+int64(len(dest)) > node.Size {
		dest = dest[:node.Size-off]
	}

	// Fast path 0: actively open writer in RAM -> read directly from its open *os.File.
	f.writersMu.Lock()
	if ow, ok := f.writers[ino]; ok {
		ow.mu.Lock()
		n, rerr := ow.file.ReadAt(dest, off)
		ow.mu.Unlock()
		f.writersMu.Unlock()
		if rerr == nil || errors.Is(rerr, io.EOF) {
			f.Metrics.LocalHits.Add(1)
			return n, rerr
		}
	} else {
		f.writersMu.Unlock()
	}

	// Fast path 1: dirty/local-only file lives right in staging on local disk.
	if node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly {
		stg := f.cache.StagingFilePath(node.Ino, node.LocalPath)
		sf, err := os.Open(stg)
		if err == nil {
			n, rerr := sf.ReadAt(dest, off)
			_ = sf.Close()
			if rerr == nil || errors.Is(rerr, io.EOF) {
				f.Metrics.LocalHits.Add(1)
				return n, rerr
			}
		}
		// Race: packer might have just committed it while we read; re-fetch inode!
		node, err = f.meta.GetInode(ino)
		if err != nil {
			return 0, err
		}
		if node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly {
			return 0, fmt.Errorf("missing staging file for dirty inode %d", ino)
		}
	}

	var exts []meta.ExtentWithBlob
	if snapView {
		sid, origIno := decodeSnapIno(ino)
		exts, err = f.meta.SnapGetExtents(sid, origIno)
	} else {
		exts, err = f.getExtents(ino)
	}
	if err != nil {
		return 0, err
	}
	if len(exts) == 0 {
		return 0, io.EOF
	}

	// Track sequential access on multi-extent (large) files.
	isSequential := false
	if len(exts) > 1 {
		isSequential = f.recordSeqAccess(ino, off, int64(len(dest)))
	}

	// Binary search first extent whose end > off.
	idx := sort.Search(len(exts), func(i int) bool {
		return exts[i].FileOffset+exts[i].Length > off
	})

	totalRead := 0
	for idx < len(exts) && totalRead < len(dest) {
		ex := exts[idx]
		curFileOff := off + int64(totalRead)
		if curFileOff < ex.FileOffset {
			// Sparse hole -> zero fill.
			gap := int(min(int64(len(dest)-totalRead), ex.FileOffset-curFileOff))
			clear(dest[totalRead : totalRead+gap])
			totalRead += gap
			continue
		}
		offInBlob := curFileOff - ex.FileOffset
		want := int(min(int64(len(dest)-totalRead), ex.Length-offInBlob))
		if want <= 0 {
			idx++
			continue
		}

		// Trigger async lookahead for sequential large-file reads.
		if isSequential && len(exts) > 1 {
			f.scheduleSequentialPrefetch(exts, idx+1)
		}

		n, err := f.readFromBlob(ctx, ex.Blob, offInBlob, dest[totalRead:totalRead+want], len(exts) == 1, isSequential)
		if err != nil {
			return totalRead, err
		}
		totalRead += n
		if n < want {
			break
		}
		idx++
	}
	return totalRead, nil
}

func (f *FS) recordSeqAccess(ino, off, length int64) bool {
	now := time.Now()
	f.seqMu.Lock()
	defer f.seqMu.Unlock()

	st, ok := f.seqTrack[ino]
	if !ok || now.Sub(st.updatedAt) > 30*time.Second {
		f.seqTrack[ino] = &seqState{winStart: off, winEnd: off + length, seqBytes: length, inSeq: false, updatedAt: now}
		return false
	}
	end := off + length
	// Tolerate out-of-order concurrent FUSE kernel readahead reads within [-256 KiB, +512 KiB]
	// of the active forward window, while resetting immediately on true random seeks (> 2 MiB jump).
	if st.inSeq {
		if off >= st.winEnd-2*1024*1024 && off <= st.winEnd+8*1024*1024 {
			if end > st.winEnd {
				st.winEnd = end
			}
			st.updatedAt = now
			return true
		}
		// True random jump away from sequential stream.
		f.seqTrack[ino] = &seqState{winStart: off, winEnd: end, seqBytes: length, inSeq: false, updatedAt: now}
		return false
	}

	if off >= st.winStart-128*1024 && off <= st.winEnd+512*1024 {
		if off < st.winStart {
			st.winStart = off
		}
		if end > st.winEnd {
			st.winEnd = end
		}
		st.seqBytes += length
		st.updatedAt = now
		if st.seqBytes >= 384*1024 && (st.winEnd-st.winStart) >= 256*1024 {
			st.inSeq = true
		}
		return st.inSeq
	}
	f.seqTrack[ino] = &seqState{winStart: off, winEnd: end, seqBytes: length, inSeq: false, updatedAt: now}
	return false
}

func (f *FS) isPackCached(packID string) bool {
	f.hitMu.Lock()
	ok := f.packCached[packID]
	f.hitMu.Unlock()
	return ok
}

func (f *FS) scheduleSequentialPrefetch(exts []meta.ExtentWithBlob, startIdx int) {
	// Collect up to LookaheadPacks distinct upcoming packs (each ~32 MiB) instead of individual 4 MiB blobs.
	seen := make(map[string]bool, f.cfg.LookaheadPacks)
	type targetPack struct {
		packID   string
		remoteID string
	}
	var targets []targetPack
	for i := startIdx; i < len(exts) && len(targets) < f.cfg.LookaheadPacks; i++ {
		b := exts[i].Blob
		if seen[b.PackID] || f.isPackCached(b.PackID) || f.cache.HasBlob(b.Hash) {
			continue
		}
		seen[b.PackID] = true
		targets = append(targets, targetPack{packID: b.PackID, remoteID: b.RemoteID})
	}

	for _, tp := range targets {
		select {
		case f.prefetchSem <- struct{}{}:
			go func(packID, remoteID string) {
				defer func() { <-f.prefetchSem }()
				pBlobs, err := f.getPackBlobs(packID)
				if err != nil || len(pBlobs) == 0 {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
				defer cancel()
				_ = f.fetchWholePack(ctx, packID, remoteID, pBlobs)
			}(tp.packID, tp.remoteID)
		default:
			return
		}
	}
}

func (f *FS) shouldFetchWholePack(packID string, blobCount int) bool {
	if blobCount <= 1 {
		return false
	}
	now := time.Now()
	f.hitMu.Lock()
	defer f.hitMu.Unlock()
	rec, ok := f.packHits[packID]
	if !ok || now.Sub(rec.lastHit) > f.cfg.PackHitWindow {
		f.packHits[packID] = &packHitRecord{lastHit: now, hits: 1}
		return false
	}
	rec.lastHit = now
	rec.hits++
	if rec.fetched {
		return false
	}
	// 2nd cold read (serial or concurrent) within window -> fetch the whole pack!
	return rec.hits >= 2
}

func (f *FS) readFromBlob(ctx context.Context, b meta.Blob, offInBlob int64, dest []byte, isSmallFile bool, isSequential bool) (int, error) {
	// 1. Full blob cache hit on local SSD.
	if n, hit, err := f.cache.ReadBlob(b.Hash, offInBlob, dest); err == nil && hit {
		f.Metrics.LocalHits.Add(1)
		return n, nil
	}

	// 2. For small files inside multi-file packs: adaptive directory-pack prefetch!
	if isSmallFile && b.RawLen <= 2*1024*1024 {
		pBlobs, err := f.getPackBlobs(b.PackID)
		if err == nil && f.shouldFetchWholePack(b.PackID, len(pBlobs)) {
			if err := f.fetchWholePack(ctx, b.PackID, b.RemoteID, pBlobs); err == nil {
				if n, hit, rerr := f.cache.ReadBlob(b.Hash, offInBlob, dest); rerr == nil && hit {
					return n, nil
				}
			}
		}
		// Isolated 1st cold read: fetch just this single blob (no read amplification).
		raw, err := f.fetchFullBlob(ctx, b)
		if err != nil {
			return 0, err
		}
		if offInBlob >= int64(len(raw)) {
			return 0, io.EOF
		}
		return copy(dest, raw[offInBlob:]), nil
	}

	// 3. Large-file cold random read on framed blob (<= 256 KiB and not sequential):
	//    fetch ONLY the exact 64 KiB frame(s) needed!
	if b.Flags == crypto.FlagFramedRaw && !isSequential && len(dest) <= 256*1024 {
		if n, hit, err := f.cache.ReadFrames(b.Hash, offInBlob, dest); err == nil && hit {
			f.Metrics.LocalHits.Add(1)
			return n, nil
		}
		return f.fetchFrames(ctx, b, offInBlob, dest)
	}

	// 4. Sequential read on a multi-blob pack: fetch the whole 32 MiB pack in 1 HTTP GET
	//    instead of paying a 1.5s Drive TTFB on every single 4 MiB chunk!
	if isSequential {
		if pBlobs, err := f.getPackBlobs(b.PackID); err == nil && len(pBlobs) > 1 {
			if err := f.fetchWholePack(ctx, b.PackID, b.RemoteID, pBlobs); err == nil {
				if n, hit, rerr := f.cache.ReadBlob(b.Hash, offInBlob, dest); rerr == nil && hit {
					return n, nil
				}
			}
		}
	}

	// Fallback: full-blob read.
	raw, err := f.fetchFullBlob(ctx, b)
	if err != nil {
		return 0, err
	}
	if offInBlob >= int64(len(raw)) {
		return 0, io.EOF
	}
	return copy(dest, raw[offInBlob:]), nil
}

func (f *FS) fetchFrames(ctx context.Context, b meta.Blob, offInBlob int64, dest []byte) (int, error) {
	sf, fps, coff, clen, err := crypto.FrameCipherRange(b.RawLen, offInBlob, int64(len(dest)))
	if err != nil {
		return 0, err
	}
	key := fmt.Sprintf("frame:%s:%d:%d", b.Hash, sf, clen)
	val, err := f.sf.Do(key, func() (any, error) {
		enc, err := f.backend.GetRange(ctx, b.RemoteID, b.PackOffset+coff, clen)
		if err != nil {
			return nil, err
		}
		h, err := crypto.ParseHashHex(b.Hash)
		if err != nil {
			return nil, err
		}
		plain, err := crypto.DecryptFrames(f.masterKey, h, sf, enc)
		if err != nil {
			return nil, err
		}
		f.Metrics.FrameFetches.Add(1)
		_ = f.cache.PutFrames(b.Hash, sf, plain)
		return plain, nil
	})
	if err != nil {
		return 0, err
	}
	plain := val.([]byte)
	sliceStart := int(offInBlob - fps)
	if sliceStart >= len(plain) {
		return 0, io.EOF
	}
	return copy(dest, plain[sliceStart:]), nil
}

func (f *FS) fetchFullBlob(ctx context.Context, b meta.Blob) ([]byte, error) {
	// Re-check local cache before singleflight.
	if b.RawLen > 0 {
		buf := make([]byte, b.RawLen)
		if n, hit, err := f.cache.ReadBlob(b.Hash, 0, buf); err == nil && hit && int64(n) == b.RawLen {
			return buf, nil
		}
	}
	val, err := f.sf.Do("blob:"+b.Hash, func() (any, error) {
		enc, err := f.backend.GetRange(ctx, b.RemoteID, b.PackOffset, b.EncLen)
		if err != nil {
			return nil, err
		}
		h, err := crypto.ParseHashHex(b.Hash)
		if err != nil {
			return nil, err
		}
		raw, err := crypto.DecryptBlob(f.masterKey, h, enc, b.RawLen, b.Flags)
		if err != nil {
			return nil, err
		}
		f.Metrics.BlobFetches.Add(1)
		_ = f.cache.PutBlob(b.Hash, raw)
		return raw, nil
	})
	if err != nil {
		return nil, err
	}
	return val.([]byte), nil
}

func (f *FS) fetchWholePack(ctx context.Context, packID, remoteID string, blobs []meta.Blob) error {
	_, err := f.sf.Do("pack:"+packID, func() (any, error) {
		data, err := f.backend.GetRange(ctx, remoteID, 0, -1)
		if err != nil {
			return nil, err
		}
		f.Metrics.WholePackFetches.Add(1)

		// Decrypt & cache all blobs in this pack in parallel across CPU cores.
		workers := min(runtime.NumCPU(), len(blobs))
		if workers < 1 {
			workers = 1
		}
		ch := make(chan meta.Blob, len(blobs))
		for _, b := range blobs {
			ch <- b
		}
		close(ch)

		var wg sync.WaitGroup
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for b := range ch {
					if f.cache.HasBlob(b.Hash) {
						continue
					}
					if b.PackOffset+b.EncLen > int64(len(data)) {
						continue
					}
					h, err := crypto.ParseHashHex(b.Hash)
					if err != nil {
						continue
					}
					raw, err := crypto.DecryptBlob(f.masterKey, h, data[b.PackOffset:b.PackOffset+b.EncLen], b.RawLen, b.Flags)
					if err != nil {
						continue
					}
					_ = f.cache.PutBlob(b.Hash, raw)
				}
			}()
		}
		wg.Wait()

		f.hitMu.Lock()
		if rec, ok := f.packHits[packID]; ok {
			rec.fetched = true
		}
		f.packCached[packID] = true
		f.hitMu.Unlock()
		return nil, nil
	})
	return err
}

// materializeLocked ensures a non-dirty file has a mutable staging copy before write/truncate.
func (f *FS) materializeLocked(ctx context.Context, node *meta.Inode) (string, error) {
	stg := f.cache.StagingFilePath(node.Ino, node.LocalPath)
	if node.State == meta.StateLocalDirty || node.State == meta.StateLocalOnly {
		// Ensure file exists on disk.
		if _, err := os.Stat(stg); err != nil {
			sf, err := os.OpenFile(stg, os.O_CREATE|os.O_RDWR, 0o600)
			if err != nil {
				return "", err
			}
			_ = sf.Close()
		}
		return stg, nil
	}

	// Copy-on-Write: reconstruct full file into staging/<ino>.
	exts, err := f.getExtents(node.Ino)
	if err != nil {
		return "", err
	}
	tmp := stg + ".cow"
	sf, err := os.OpenFile(tmp, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	for _, ex := range exts {
		raw, err := f.fetchFullBlob(ctx, ex.Blob)
		if err != nil {
			_ = sf.Close()
			_ = os.Remove(tmp)
			return "", err
		}
		if _, err := sf.WriteAt(raw, ex.FileOffset); err != nil {
			_ = sf.Close()
			_ = os.Remove(tmp)
			return "", err
		}
	}
	if err := sf.Truncate(node.Size); err != nil {
		_ = sf.Close()
		_ = os.Remove(tmp)
		return "", err
	}
	if err := sf.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := os.Rename(tmp, stg); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if _, err := f.meta.MarkDirty(node.Ino, node.Size, 0, ""); err != nil {
		return "", err
	}
	f.invalidateExtents([]int64{node.Ino})
	return stg, nil
}

// WriteAt writes data to ino at off (always on local SSD staging, marked dirty).
func (f *FS) WriteAt(ctx context.Context, ino int64, data []byte, off int64) (int, error) {
	if isSnapIno(ino) {
		return 0, meta.ErrReadOnly
	}
	mu := f.inoLock(ino)
	mu.Lock()
	defer mu.Unlock()

	node, err := f.meta.GetInode(ino)
	if err != nil {
		return 0, err
	}
	if node.Kind != meta.KindFile {
		return 0, meta.ErrIsDir
	}
	stg, err := f.materializeLocked(ctx, node)
	if err != nil {
		return 0, err
	}
	sf, err := os.OpenFile(stg, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return 0, err
	}
	n, werr := sf.WriteAt(data, off)
	var newSize int64
	if fi, serr := sf.Stat(); serr == nil {
		newSize = fi.Size()
	}
	cerr := sf.Close()
	if werr != nil {
		return n, werr
	}
	if cerr != nil {
		return n, cerr
	}
	if _, err := f.meta.MarkDirty(ino, newSize, 0, ""); err != nil {
		return n, err
	}
	f.invalidateExtents([]int64{ino})
	return n, nil
}

func (f *FS) Truncate(ctx context.Context, ino int64, size int64) error {
	if isSnapIno(ino) {
		return meta.ErrReadOnly
	}
	mu := f.inoLock(ino)
	mu.Lock()
	defer mu.Unlock()

	node, err := f.meta.GetInode(ino)
	if err != nil {
		return err
	}
	if node.Kind != meta.KindFile {
		return meta.ErrIsDir
	}
	var stg string
	if size == 0 {
		// Fast path: truncating to 0 doesn't need downloading cold data!
		stg = f.cache.StagingFilePath(node.Ino, node.LocalPath)
		sf, err := os.OpenFile(stg, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		_ = sf.Close()
	} else {
		var err error
		stg, err = f.materializeLocked(ctx, node)
		if err != nil {
			return err
		}
		if err := os.Truncate(stg, size); err != nil {
			return err
		}
	}
	if _, err := f.meta.MarkDirty(ino, size, 0, ""); err != nil {
		return err
	}
	f.invalidateExtents([]int64{ino})
	f.packer.Notify()
	return nil
}

func (f *FS) CloseFile(ino int64) {
	_ = f.meta.MarkClosed(ino)
	f.packer.Notify()
}

// Pin marks a file or entire directory subtree as pinned (protected from LRU eviction).
// If pinned && hydrate is true, all CLOUD_ONLY files in the subtree are hydrated into local cache.
func (f *FS) Pin(ctx context.Context, relPath string, pinned bool, hydrate bool) (int, error) {
	root, err := f.meta.LookupPath(relPath)
	if err != nil {
		return 0, err
	}
	nodes, err := f.meta.ListSubtreeInodes(root.Ino)
	if err != nil {
		return 0, err
	}
	for _, n := range nodes {
		if err := f.meta.SetPinned(n.Ino, pinned); err != nil {
			return 0, err
		}
	}
	f.refreshPinnedBlobs()

	if pinned && hydrate {
		// Group missing blobs by packID so hydrating a pinned directory fetches whole packs efficiently.
		packsNeeded := make(map[string]string) // packID -> remoteID
		var singleBlobs []meta.Blob
		for _, n := range nodes {
			if n.Kind != meta.KindFile || n.State == meta.StateLocalDirty || n.State == meta.StateLocalOnly {
				continue
			}
			exts, err := f.getExtents(n.Ino)
			if err != nil {
				return len(nodes), err
			}
			for _, ex := range exts {
				if f.cache.HasBlob(ex.Blob.Hash) {
					continue
				}
				if pBlobs, err := f.getPackBlobs(ex.Blob.PackID); err == nil && len(pBlobs) > 1 {
					packsNeeded[ex.Blob.PackID] = ex.Blob.RemoteID
				} else {
					singleBlobs = append(singleBlobs, ex.Blob)
				}
			}
		}
		for pid, rid := range packsNeeded {
			pBlobs, err := f.getPackBlobs(pid)
			if err != nil {
				return len(nodes), err
			}
			if err := f.fetchWholePack(ctx, pid, rid, pBlobs); err != nil {
				return len(nodes), err
			}
		}
		for _, b := range singleBlobs {
			if _, err := f.fetchFullBlob(ctx, b); err != nil {
				return len(nodes), err
			}
		}
		for _, n := range nodes {
			if n.Kind == meta.KindFile && n.State == meta.StateCloudOnly {
				_ = f.meta.SetState(n.Ino, meta.StateCachedClean)
			}
		}
	}
	return len(nodes), nil
}

// SnapshotMeta takes an atomic online SQLite backup (VACUUM INTO), Zstd-compresses + AEAD-encrypts it,
// and uploads it to the cloud backend's meta/ folder for disaster recovery.
func (f *FS) SnapshotMeta(ctx context.Context) (name string, remoteID string, rawBytes int64, encBytes int64, err error) {
	tmpFile, err := os.CreateTemp(f.cache.StagingDir(), ".tmp_snap_*.db")
	if err != nil {
		return "", "", 0, 0, err
	}
	tmpPath := tmpFile.Name()
	_ = tmpFile.Close()
	defer os.Remove(tmpPath)

	if err := f.meta.BackupTo(tmpPath); err != nil {
		return "", "", 0, 0, fmt.Errorf("sqlite backup: %w", err)
	}
	raw, err := os.ReadFile(tmpPath)
	if err != nil {
		return "", "", 0, 0, err
	}
	enc, err := crypto.EncryptSnapshot(f.masterKey, raw)
	if err != nil {
		return "", "", 0, 0, err
	}
	name = fmt.Sprintf("snap_%s.db.enc", time.Now().UTC().Format("20060102T150405.000Z"))
	rid, err := f.backend.PutSnapshot(ctx, name, bytes.NewReader(enc), int64(len(enc)))
	if err != nil {
		return "", "", 0, 0, err
	}
	return name, rid, int64(len(raw)), int64(len(enc)), nil
}

// RecoverMetaDB downloads and decrypts the newest (or named) cloud metadata snapshot into destDBPath,
// verifies SQLite integrity, and marks all clean cached files as CLOUD_ONLY for a fresh machine.
func RecoverMetaDB(ctx context.Context, masterKey [32]byte, backend store.Backend, destDBPath string, snapshotName string) (chosen store.SnapshotInfo, cloudFiles int64, err error) {
	snaps, err := backend.ListSnapshots(ctx)
	if err != nil {
		return chosen, 0, fmt.Errorf("list snapshots: %w", err)
	}
	if len(snaps) == 0 {
		return chosen, 0, errors.New("no metadata snapshots found on backend")
	}
	found := false
	if snapshotName == "" {
		chosen = snaps[0]
		found = true
	} else {
		for _, s := range snaps {
			if s.Name == snapshotName {
				chosen = s
				found = true
				break
			}
		}
	}
	if !found {
		return chosen, 0, fmt.Errorf("snapshot %q not found on backend", snapshotName)
	}

	enc, err := backend.GetRange(ctx, chosen.RemoteID, 0, -1)
	if err != nil {
		return chosen, 0, fmt.Errorf("download snapshot %s: %w", chosen.Name, err)
	}
	raw, err := crypto.DecryptSnapshot(masterKey, enc)
	if err != nil {
		return chosen, 0, err
	}
	if err := os.MkdirAll(filepath.Dir(destDBPath), 0o700); err != nil {
		return chosen, 0, err
	}
	tmp := destDBPath + ".recover.tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return chosen, 0, err
	}
	st, err := meta.Open(tmp)
	if err != nil {
		_ = os.Remove(tmp)
		return chosen, 0, fmt.Errorf("open recovered db: %w", err)
	}
	if err := st.IntegrityCheck(); err != nil {
		_ = st.Close()
		_ = os.Remove(tmp)
		return chosen, 0, err
	}
	_, _ = st.ResetAllCachedToCloud()
	stats, _ := st.Stats()
	if stats != nil {
		cloudFiles = stats.CloudFiles
	}
	_ = st.Close()
	// Remove any WAL/SHM sidecars of tmp and atomically move into destDBPath.
	_ = os.Remove(tmp + "-wal")
	_ = os.Remove(tmp + "-shm")
	_ = os.Remove(destDBPath + "-wal")
	_ = os.Remove(destDBPath + "-shm")
	if err := os.Rename(tmp, destDBPath); err != nil {
		_ = os.Remove(tmp)
		return chosen, 0, err
	}
	return chosen, cloudFiles, nil
}

// Evict removes clean local cache entries for relPath (skipping dirty and pinned files),
// freeing local disk space while leaving metadata intact in SQLite.
func (f *FS) Evict(relPath string) (evictedFiles int, freedBytes int64, err error) {
	root, err := f.meta.LookupPath(relPath)
	if err != nil {
		return 0, 0, err
	}
	nodes, err := f.meta.ListSubtreeInodes(root.Ino)
	if err != nil {
		return 0, 0, err
	}
	for _, n := range nodes {
		if n.Kind != meta.KindFile || n.State != meta.StateCachedClean || n.Pinned {
			continue
		}
		exts, err := f.meta.GetExtents(n.Ino)
		if err != nil {
			continue
		}
		for _, ex := range exts {
			freedBytes += f.cache.EvictBlob(ex.Blob.Hash)
		}
		if err := f.meta.SetState(n.Ino, meta.StateCloudOnly); err == nil {
			evictedFiles++
		}
	}
	// Reset adaptive pack hit state so subsequent reads after eviction behave as fresh cold reads.
	f.hitMu.Lock()
	f.packHits = make(map[string]*packHitRecord)
	f.packCached = make(map[string]bool)
	f.hitMu.Unlock()
	return evictedFiles, freedBytes, nil
}

// ResetColdReadState clears in-memory hit/extent/seq trackers (used after clearing cache for benchmarks).
func (f *FS) ResetColdReadState() {
	f.extMu.Lock()
	f.extCache = make(map[int64][]meta.ExtentWithBlob)
	f.extMu.Unlock()
	f.hitMu.Lock()
	f.packHits = make(map[string]*packHitRecord)
	f.packCached = make(map[string]bool)
	f.hitMu.Unlock()
	f.seqMu.Lock()
	f.seqTrack = make(map[int64]*seqState)
	f.seqMu.Unlock()
}

// OffloadLocalDir performs zero-copy takeover of an existing local directory:
// 1. Atomic os.Rename(srcDir -> staging/offload_<ts>_<base>) (0 extra disk space on same volume).
// 2. Indexes all files/dirs into SQLite under vaultPath (e.g. "offloads/<name>") with LOCAL_DIRTY state.
// 3. Places a symlink at srcDir -> <mountPoint>/<vaultPath>.
func (f *FS) OffloadLocalDir(srcDir, mountPoint, vaultRelPath string) (fileCount int, totalBytes int64, err error) {
	absSrc, err := filepath.Abs(srcDir)
	if err != nil {
		return 0, 0, err
	}
	fi, err := os.Lstat(absSrc)
	if err != nil {
		return 0, 0, err
	}
	if !fi.IsDir() {
		return 0, 0, fmt.Errorf("%s is not a real directory (symlink or file)", absSrc)
	}
	if vaultRelPath == "" {
		vaultRelPath = path.Join("offloads", filepath.Base(absSrc))
	}
	// Ensure target doesn't already exist in vault.
	if _, err := f.meta.LookupPath(vaultRelPath); err == nil {
		return 0, 0, fmt.Errorf("vault path %q already exists", vaultRelPath)
	}

	importRel := fmt.Sprintf("import_%d_%s", time.Now().UnixNano(), filepath.Base(absSrc))
	stagedRoot := filepath.Join(f.cache.StagingDir(), importRel)

	// Atomic same-volume move!
	if err := os.Rename(absSrc, stagedRoot); err != nil {
		return 0, 0, fmt.Errorf("atomic move %s -> %s (cross-device?): %w", absSrc, stagedRoot, err)
	}

	rollback := func() {
		_ = os.Remove(absSrc)
		_ = os.Rename(stagedRoot, absSrc)
	}

	rootDir, err := f.meta.MkdirAll(vaultRelPath, uint32(fi.Mode().Perm()))
	if err != nil {
		rollback()
		return 0, 0, err
	}

	matcher := ignore.LoadFromDir(stagedRoot)
	ignoredDirs := make(map[string]bool)
	dirInos := map[string]int64{".": rootDir.Ino}
	err = filepath.WalkDir(stagedRoot, func(p string, d os.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if p == stagedRoot {
			return nil
		}
		rel, err := filepath.Rel(stagedRoot, p)
		if err != nil {
			return err
		}
		parentRel := filepath.Dir(rel)
		parentIno, ok := dirInos[parentRel]
		if !ok {
			return fmt.Errorf("missing parent dir %q", parentRel)
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		name := d.Name()
		isIgnored := ignoredDirs[parentRel] || matcher.Match(name, rel)
		if info.Mode()&os.ModeSymlink != 0 {
			target, err := os.Readlink(p)
			if err != nil {
				return err
			}
			_, err = f.meta.Symlink(parentIno, name, target)
			return err
		}
		if d.IsDir() {
			n, err := f.meta.Mkdir(parentIno, name, uint32(info.Mode().Perm()))
			if err != nil {
				return err
			}
			dirInos[rel] = n.Ino
			if isIgnored {
				ignoredDirs[rel] = true
			}
			return nil
		}
		if info.Mode().IsRegular() {
			stgRel := filepath.Join(importRel, rel)
			// Ignored build artifacts (target/, node_modules/, DerivedData/, etc.) stay LOCAL_ONLY:
			// still readable locally, never uploaded to cloud packs or snapshots!
			state := meta.StateLocalDirty
			if isIgnored {
				state = meta.StateLocalOnly
			}
			_, err := f.meta.CreateNode(parentIno, name, meta.KindFile, uint32(info.Mode().Perm()),
				state, info.Size(), info.ModTime().UnixNano(), "", stgRel)
			if err != nil {
				return err
			}
			if !isIgnored {
				fileCount++
				totalBytes += info.Size()
			}
		}
		return nil
	})
	if err != nil {
		rollback()
		return 0, 0, fmt.Errorf("index offloaded dir: %w", err)
	}

	targetInMount := filepath.Join(mountPoint, filepath.FromSlash(strings.TrimPrefix(vaultRelPath, "/")))
	if err := createDirLink(absSrc, targetInMount); err != nil {
		rollback()
		return 0, 0, fmt.Errorf("create link %s -> %s: %w", absSrc, targetInMount, err)
	}
	_ = f.meta.AddOffload(absSrc, rootDir.Ino)
	f.packer.Notify()
	return fileCount, totalBytes, nil
}
