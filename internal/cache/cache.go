package cache

import (
	"container/list"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/zan/hollow/internal/crypto"
)

type lruEntry struct {
	key  string // relative path under cacheDir
	size int64
}

// Store manages local staging (dirty, never evicted) and clean read cache (blobs + frames, LRU evicted).
type Store struct {
	stagingDir   string
	cacheDir     string
	maxBytes     int64
	minFreeBytes int64
	isPinned     func(blobHash string) bool

	mu             sync.Mutex
	curBytes       int64
	lru            *list.List
	entries        map[string]*list.Element
	lastFreeCheck  time.Time
	cachedFreeByte int64
}

func New(stagingDir, cacheDir string, maxBytes int64) (*Store, error) {
	for _, d := range []string{
		stagingDir,
		filepath.Join(cacheDir, "blobs"),
		filepath.Join(cacheDir, "frames"),
	} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return nil, err
		}
	}
	if maxBytes <= 0 {
		maxBytes = 20 * 1024 * 1024 * 1024 // 20 GiB default
	}
	s := &Store{
		stagingDir: stagingDir,
		cacheDir:   cacheDir,
		maxBytes:   maxBytes,
		lru:        list.New(),
		entries:    make(map[string]*list.Element),
	}
	_ = s.scanExisting()
	return s, nil
}

// SetPinChecker installs a callback that protects pinned blob hashes from LRU eviction.
func (s *Store) SetPinChecker(fn func(blobHash string) bool) {
	s.mu.Lock()
	s.isPinned = fn
	s.mu.Unlock()
}

// SetMinFreeBytes configures the minimum free disk space floor on the cache volume.
func (s *Store) SetMinFreeBytes(minFree int64) {
	s.mu.Lock()
	s.minFreeBytes = minFree
	s.mu.Unlock()
}

// CleanTempFiles removes leftover .tmp* / .cow partial files after an unclean shutdown.
func (s *Store) CleanTempFiles() int {
	removed := 0
	for _, root := range []string{s.stagingDir, s.cacheDir} {
		_ = filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			name := d.Name()
			if strings.HasPrefix(name, ".tmp_") || strings.HasSuffix(name, ".cow") {
				if os.Remove(p) == nil {
					removed++
				}
			}
			return nil
		})
	}
	return removed
}

func (s *Store) StagingDir() string { return s.stagingDir }
func (s *Store) CacheDir() string   { return s.cacheDir }

func (s *Store) StagingFilePath(ino int64, customLocalPath string) string {
	if customLocalPath != "" {
		if filepath.IsAbs(customLocalPath) {
			return customLocalPath
		}
		return filepath.Join(s.stagingDir, customLocalPath)
	}
	return filepath.Join(s.stagingDir, fmt.Sprintf("ino_%d", ino))
}

func (s *Store) RemoveStagingFile(ino int64, customLocalPath string) {
	p := s.StagingFilePath(ino, customLocalPath)
	_ = os.Remove(p)
	// Prune empty parent directories left under staging/import_* trees after offload upload/restore.
	if customLocalPath != "" {
		s.PruneStagingParents(filepath.Dir(p))
	}
}

// PruneStagingParents removes empty subdirectories walking upward until reaching stagingDir.
func (s *Store) PruneStagingParents(dir string) {
	root := filepath.Clean(s.stagingDir)
	cur := filepath.Clean(dir)
	for cur != root && strings.HasPrefix(cur, root+string(filepath.Separator)) {
		if err := os.Remove(cur); err != nil {
			break // non-empty or already removed
		}
		cur = filepath.Dir(cur)
	}
}

func (s *Store) scanExisting() error {
	for _, sub := range []string{"blobs", "frames"} {
		base := filepath.Join(s.cacheDir, sub)
		_ = filepath.WalkDir(base, func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			fi, err := d.Info()
			if err != nil {
				return nil
			}
			rel, err := filepath.Rel(s.cacheDir, p)
			if err != nil {
				return nil
			}
			s.trackLocked(rel, fi.Size())
			return nil
		})
	}
	return nil
}

func (s *Store) blobRel(hash string) string {
	shard := "00"
	if len(hash) >= 2 {
		shard = hash[:2]
	}
	return filepath.Join("blobs", shard, hash)
}

func (s *Store) frameRel(hash string, frameIdx uint64) string {
	shard := "00"
	if len(hash) >= 2 {
		shard = hash[:2]
	}
	return filepath.Join("frames", shard, fmt.Sprintf("%s.%d", hash, frameIdx))
}

func (s *Store) HasBlob(hash string) bool {
	p := filepath.Join(s.cacheDir, s.blobRel(hash))
	_, err := os.Stat(p)
	return err == nil
}

// ReadBlob reads [off, off+len(dest)) from a fully cached blob. Returns (n, true, nil) on hit.
func (s *Store) ReadBlob(hash string, off int64, dest []byte) (int, bool, error) {
	rel := s.blobRel(hash)
	p := filepath.Join(s.cacheDir, rel)
	f, err := os.Open(p)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, false, nil
		}
		return 0, false, err
	}
	defer f.Close()
	n, err := f.ReadAt(dest, off)
	if err != nil && err != io.EOF {
		return 0, false, err
	}
	s.touch(rel)
	return n, true, nil
}

// PutBlob atomically stores a full decrypted blob in the clean cache.
func (s *Store) PutBlob(hash string, data []byte) error {
	rel := s.blobRel(hash)
	return s.putAtomic(rel, data)
}

// ReadFrames tries to satisfy [off, off+len(dest)) purely from cached 64 KiB frames.
func (s *Store) ReadFrames(hash string, off int64, dest []byte) (int, bool, error) {
	if len(dest) == 0 {
		return 0, true, nil
	}
	sf := uint64(off / crypto.FramePlainSize)
	ef := uint64((off + int64(len(dest)) - 1) / crypto.FramePlainSize)
	written := 0
	curOff := off
	for fidx := sf; fidx <= ef; fidx++ {
		rel := s.frameRel(hash, fidx)
		p := filepath.Join(s.cacheDir, rel)
		b, err := os.ReadFile(p)
		if err != nil {
			if os.IsNotExist(err) {
				return 0, false, nil
			}
			return 0, false, err
		}
		s.touch(rel)
		inFrameOff := int(curOff - int64(fidx)*crypto.FramePlainSize)
		if inFrameOff >= len(b) {
			break
		}
		n := copy(dest[written:], b[inFrameOff:])
		written += n
		curOff += int64(n)
		if written >= len(dest) {
			break
		}
	}
	return written, true, nil
}

// PutFrames stores one or more consecutive decrypted 64 KiB frames starting at startFrame.
func (s *Store) PutFrames(hash string, startFrame uint64, plain []byte) error {
	idx := startFrame
	for pos := 0; pos < len(plain); pos += crypto.FramePlainSize {
		end := pos + crypto.FramePlainSize
		if end > len(plain) {
			end = len(plain)
		}
		if err := s.putAtomic(s.frameRel(hash, idx), plain[pos:end]); err != nil {
			return err
		}
		idx++
	}
	return nil
}

// EvictBlob removes cached blob and any cached frames for hash.
func (s *Store) EvictBlob(hash string) int64 {
	var freed int64
	rel := s.blobRel(hash)
	freed += s.removeRel(rel)

	// Remove any frames for this hash in its shard dir.
	shard := "00"
	if len(hash) >= 2 {
		shard = hash[:2]
	}
	dir := filepath.Join(s.cacheDir, "frames", shard)
	matches, _ := filepath.Glob(filepath.Join(dir, hash+".*"))
	for _, m := range matches {
		if r, err := filepath.Rel(s.cacheDir, m); err == nil {
			freed += s.removeRel(r)
		}
	}
	return freed
}

// ClearCleanCache removes all clean cached blobs and frames (never touches staging).
func (s *Store) ClearCleanCache() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, sub := range []string{"blobs", "frames"} {
		d := filepath.Join(s.cacheDir, sub)
		_ = os.RemoveAll(d)
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}
	s.lru.Init()
	s.entries = make(map[string]*list.Element)
	s.curBytes = 0
	return nil
}

func (s *Store) CacheBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.curBytes
}

func (s *Store) putAtomic(rel string, data []byte) error {
	p := filepath.Join(s.cacheDir, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d", p, os.Getpid())
	// Unique temp file to avoid collisions across goroutines.
	f, err := os.CreateTemp(filepath.Dir(p), ".tmp_*")
	if err != nil {
		return err
	}
	tmp = f.Name()
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		_ = os.Remove(tmp)
		return werr
	}
	if cerr != nil {
		_ = os.Remove(tmp)
		return cerr
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	s.mu.Lock()
	s.trackLocked(rel, int64(len(data)))
	s.evictLocked()
	s.mu.Unlock()
	return nil
}

func (s *Store) touch(rel string) {
	s.mu.Lock()
	if el, ok := s.entries[rel]; ok {
		s.lru.MoveToFront(el)
	}
	s.mu.Unlock()
}

func (s *Store) trackLocked(rel string, size int64) {
	if el, ok := s.entries[rel]; ok {
		e := el.Value.(*lruEntry)
		s.curBytes += size - e.size
		e.size = size
		s.lru.MoveToFront(el)
		return
	}
	el := s.lru.PushFront(&lruEntry{key: rel, size: size})
	s.entries[rel] = el
	s.curBytes += size
}

func (s *Store) removeRel(rel string) int64 {
	p := filepath.Join(s.cacheDir, rel)
	var freed int64
	if fi, err := os.Stat(p); err == nil {
		freed = fi.Size()
	}
	_ = os.Remove(p)
	s.mu.Lock()
	if el, ok := s.entries[rel]; ok {
		e := el.Value.(*lruEntry)
		s.curBytes -= e.size
		s.lru.Remove(el)
		delete(s.entries, rel)
	}
	s.mu.Unlock()
	return freed
}

func blobHashFromRel(rel string) string {
	base := filepath.Base(rel)
	if dot := strings.IndexByte(base, '.'); dot >= 0 {
		return base[:dot]
	}
	return base
}

func (s *Store) needsFreeSpaceLocked() bool {
	if s.minFreeBytes <= 0 {
		return false
	}
	now := time.Now()
	if now.Sub(s.lastFreeCheck) > 2*time.Second {
		if avail, err := diskAvailableBytes(s.cacheDir); err == nil {
			s.cachedFreeByte = avail
		}
		s.lastFreeCheck = now
	}
	return s.cachedFreeByte > 0 && s.cachedFreeByte < s.minFreeBytes
}

func (s *Store) evictLocked() {
	lowDisk := s.needsFreeSpaceLocked()
	if s.curBytes <= s.maxBytes && !lowDisk {
		return
	}
	// Walk from oldest (Back) towards newest, skipping pinned blobs.
	for el := s.lru.Back(); el != nil && (s.curBytes > s.maxBytes || lowDisk); {
		prev := el.Prev()
		e := el.Value.(*lruEntry)
		if s.isPinned != nil && s.isPinned(blobHashFromRel(e.key)) {
			el = prev
			continue
		}
		s.lru.Remove(el)
		delete(s.entries, e.key)
		s.curBytes -= e.size
		_ = os.Remove(filepath.Join(s.cacheDir, e.key))
		if lowDisk {
			s.cachedFreeByte += e.size
			lowDisk = s.cachedFreeByte < s.minFreeBytes
		}
		el = prev
	}
}
