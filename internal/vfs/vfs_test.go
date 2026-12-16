package vfs

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

func newTestFS(t *testing.T, packCfg pack.Config) (*FS, *store.LocalDir) {
	t.Helper()
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 256*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 99
	fs := New(DefaultConfig(), packCfg, mk, m, c, b)
	return fs, b
}

func TestEndToEndAdaptivePackAndFramedReads(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 2 * 1024 * 1024      // 2 MiB chunks for fast test
	pcfg.TargetPackSize = 8 * 1024 * 1024 // 8 MiB packs
	pcfg.Quiescence = 0
	fs, backend := newTestFS(t, pcfg)

	// 1. Write 60 small "thumbnails" (64 KiB each = ~3.8 MiB total -> 1 single pack!)
	thumbsDir, err := fs.Mkdir(1, "thumbs", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	expectedThumbs := make([][]byte, 60)
	for i := 0; i < 60; i++ {
		raw, _ := crypto.RandomBytes(64 * 1024)
		expectedThumbs[i] = raw
		n, err := fs.CreateFile(thumbsDir.Ino, fmt.Sprintf("img_%03d.jpg", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fs.WriteAt(ctx, n.Ino, raw, 0); err != nil {
			t.Fatal(err)
		}
		fs.CloseFile(n.Ino)
	}

	// 2. Write 1 large 10 MiB random file (5 x 2 MiB chunks -> 2 packs).
	bigData, _ := crypto.RandomBytes(10 * 1024 * 1024)
	bigNode, err := fs.CreateFile(1, "big.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, bigNode.Ino, bigData, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(bigNode.Ino)

	// 3. Flush all to cloud backend.
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := fs.Meta().Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.DirtyFiles != 0 {
		t.Fatalf("expected 0 dirty files, got %d", st.DirtyFiles)
	}
	if st.PackCount > 4 {
		t.Fatalf("expected <=4 packs for 60 thumbs + 10MiB file, got %d", st.PackCount)
	}

	// 4. Evict everything -> 0 bytes local cache!
	evicted, _, err := fs.Evict("/")
	if err != nil {
		t.Fatal(err)
	}
	if evicted != 61 {
		t.Fatalf("expected 61 evicted files, got %d", evicted)
	}
	if fs.Cache().CacheBytes() != 0 {
		t.Fatalf("expected 0 cache bytes after evict, got %d", fs.Cache().CacheBytes())
	}

	// 5. Cold serial read of 30 thumbs -> MUST take only 2 backend GETs (1 single Range + 1 whole Pack)!
	getsBefore := backend.Stats().GetRequests.Load()
	buf := make([]byte, 64*1024)
	for i := 0; i < 30; i++ {
		n, err := fs.Lookup(thumbsDir.Ino, fmt.Sprintf("img_%03d.jpg", i))
		if err != nil {
			t.Fatal(err)
		}
		gotN, err := fs.ReadAt(ctx, n.Ino, buf, 0)
		if err != nil || gotN != len(expectedThumbs[i]) {
			t.Fatalf("thumb %d read err=%v n=%d", i, err, gotN)
		}
		if !bytes.Equal(buf[:gotN], expectedThumbs[i]) {
			t.Fatalf("thumb %d content mismatch", i)
		}
	}
	getsFor30 := backend.Stats().GetRequests.Load() - getsBefore
	if getsFor30 != 2 {
		t.Fatalf("expected exactly 2 backend GETs for 30 serial cold thumbs (1 isolated + 1 whole pack), got %d", getsFor30)
	}

	// 6. Evict again, then 32-parallel cold read of 50 thumbs -> should take <= 2 GETs!
	_, _, _ = fs.Evict("/thumbs")
	fs.ResetColdReadState()
	getsBefore = backend.Stats().GetRequests.Load()
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := fs.Lookup(thumbsDir.Ino, fmt.Sprintf("img_%03d.jpg", i))
			if err != nil {
				t.Errorf("lookup %d: %v", i, err)
				return
			}
			b := make([]byte, 64*1024)
			gotN, err := fs.ReadAt(ctx, n.Ino, b, 0)
			if err != nil || !bytes.Equal(b[:gotN], expectedThumbs[i]) {
				t.Errorf("parallel thumb %d mismatch err=%v", i, err)
			}
		}()
	}
	wg.Wait()
	getsParallel := backend.Stats().GetRequests.Load() - getsBefore
	if getsParallel > 3 {
		t.Fatalf("expected <=3 backend GETs for 50 parallel cold thumbs, got %d", getsParallel)
	}

	// 7. Cold random 4K read on 10 MiB big.bin -> must fetch ONLY 64 KiB frame, NOT full 2 MiB chunk!
	bytesBefore := backend.Stats().GetBytes.Load()
	smallBuf := make([]byte, 4096)
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < 5; i++ {
		off := int64(rng.IntN(len(bigData) - 4096))
		gotN, err := fs.ReadAt(ctx, bigNode.Ino, smallBuf, off)
		if err != nil || gotN != 4096 || !bytes.Equal(smallBuf, bigData[off:off+4096]) {
			t.Fatalf("random 4K read %d failed err=%v", i, err)
		}
	}
	bytesFor5Random := backend.Stats().GetBytes.Load() - bytesBefore
	if bytesFor5Random > 5*2*crypto.FrameCipherSize {
		t.Fatalf("random 4K reads downloaded too much: %d bytes (expected <= ~650KB)", bytesFor5Random)
	}

	// 8. Cold sequential read of entire 10 MiB big.bin -> byte-for-byte match!
	_, _, _ = fs.Evict("/big.bin")
	fs.ResetColdReadState()
	gotBig := make([]byte, len(bigData))
	for off := int64(0); off < int64(len(bigData)); {
		chunk := min(int64(128*1024), int64(len(bigData))-off)
		n, err := fs.ReadAt(ctx, bigNode.Ino, gotBig[off:off+chunk], off)
		if err != nil {
			t.Fatalf("seq read at %d: %v", off, err)
		}
		off += int64(n)
	}
	if !bytes.Equal(gotBig, bigData) {
		t.Fatal("sequential read mismatch on big.bin")
	}

	// 9. Copy-on-Write edit on a cloud-only file!
	_, _, _ = fs.Evict("/thumbs")
	t0Node, _ := fs.Lookup(thumbsDir.Ino, "img_000.jpg")
	patch := []byte("MODIFIED_HEADER!")
	if _, err := fs.WriteAt(ctx, t0Node.Ino, patch, 100); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(t0Node.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = fs.Evict("/thumbs")
	verify := make([]byte, len(expectedThumbs[0]))
	if _, err := fs.ReadAt(ctx, t0Node.Ino, verify, 0); err != nil {
		t.Fatal(err)
	}
	expectedMod := append([]byte(nil), expectedThumbs[0]...)
	copy(expectedMod[100:], patch)
	if !bytes.Equal(verify, expectedMod) {
		t.Fatal("COW modified file mismatch after re-upload and evict")
	}
}

func TestZeroCopyOffload(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	work := t.TempDir()
	src := filepath.Join(work, "hair2")
	mnt := filepath.Join(work, "mnt")
	_ = os.MkdirAll(filepath.Join(src, "sub"), 0o755)
	_ = os.MkdirAll(mnt, 0o755)
	_ = os.WriteFile(filepath.Join(src, "a.txt"), []byte("hello hollow"), 0o644)
	_ = os.WriteFile(filepath.Join(src, "sub", "b.bin"), bytes.Repeat([]byte{7}, 5000), 0o644)

	cnt, sz, err := fs.OffloadLocalDir(src, mnt, "")
	if err != nil {
		t.Fatal(err)
	}
	if cnt != 2 || sz != 5012 {
		t.Fatalf("unexpected offload counts: cnt=%d sz=%d", cnt, sz)
	}
	// Original path must now be a symlink pointing into mountPoint!
	target, err := os.Readlink(src)
	if err != nil {
		t.Fatalf("expected symlink at %s: %v", src, err)
	}
	if target != filepath.Join(mnt, "offloads", "hair2") {
		t.Fatalf("unexpected symlink target: %s", target)
	}
	// Readable immediately (while still dirty) and after flushing + evicting!
	nodeA, err := fs.LookupPath("/offloads/hair2/a.txt")
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 12)
	if _, err := fs.ReadAt(ctx, nodeA.Ino, buf, 0); err != nil || string(buf) != "hello hollow" {
		t.Fatalf("read before flush failed: %q err=%v", string(buf), err)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := fs.Evict("/offloads/hair2"); err != nil {
		t.Fatal(err)
	}
	// Read again after full eviction (cloud-only!)
	buf2 := make([]byte, 12)
	if _, err := fs.ReadAt(ctx, nodeA.Ino, buf2, 0); err != nil || string(buf2) != "hello hollow" {
		t.Fatalf("read after evict failed: %q err=%v", string(buf2), err)
	}
	// Wait briefly to ensure no background panic
	time.Sleep(10 * time.Millisecond)
}

func TestWriteHandleSpeedAndOpenGuard(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	n, err := fs.CreateFile(1, "stream.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	wh, err := fs.OpenWrite(ctx, n.Ino)
	if err != nil {
		t.Fatal(err)
	}
	chunk := bytes.Repeat([]byte("A"), 1<<20) // 1 MiB
	t0 := time.Now()
	for i := 0; i < 64; i++ {
		if _, err := wh.WriteAt(chunk, int64(i)<<20); err != nil {
			t.Fatal(err)
		}
	}
	dt := time.Since(t0)
	t.Logf("WriteHandle 64 MiB wrote in %v (%.0f MiB/s)", dt, 64.0/dt.Seconds())

	// Live GetAttr must reflect 64 MiB BEFORE Close().
	attr, err := fs.GetAttr(n.Ino)
	if err != nil || attr.Size != 64<<20 {
		t.Fatalf("live GetAttr expected 64MiB, got %d err=%v", attr.Size, err)
	}
	// Packer must NOT pack while handle is still open!
	if fs.Packer().ActiveUploads() != 0 {
		t.Fatal("unexpected active upload while handle open")
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	st, _ := fs.Meta().Stats()
	if st.DirtyFiles != 0 || st.CachedFiles != 1 {
		t.Fatalf("expected clean flush after close: %+v", st)
	}
}

func TestPinnedBlobsSurviveLRUEviction(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	// Tiny 2 MiB cache cap!
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 2*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 7
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs := New(DefaultConfig(), pcfg, mk, m, c, b)

	// Create 1 pinned 1 MiB file + 5 unpinned 1 MiB files.
	pinData, _ := crypto.RandomBytes(1 << 20)
	pinNode, _ := fs.CreateFile(1, "pinned.bin", 0o644)
	_, _ = fs.WriteAt(ctx, pinNode.Ino, pinData, 0)
	fs.CloseFile(pinNode.Ino)

	var unpinned []*meta.Inode
	for i := 0; i < 5; i++ {
		d, _ := crypto.RandomBytes(1 << 20)
		n, _ := fs.CreateFile(1, fmt.Sprintf("cold_%d.bin", i), 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, d, 0)
		fs.CloseFile(n.Ino)
		unpinned = append(unpinned, n)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	// Evict all, then pin+hydrate pinned.bin!
	_, _, _ = fs.Evict("/")
	if _, err := fs.Pin(ctx, "/pinned.bin", true, true); err != nil {
		t.Fatal(err)
	}
	// Now read all 5 unpinned 1 MiB files (5 MiB > 2 MiB cache cap) -> forces aggressive LRU eviction!
	buf := make([]byte, 1<<20)
	for _, n := range unpinned {
		if _, err := fs.ReadAt(ctx, n.Ino, buf, 0); err != nil {
			t.Fatal(err)
		}
	}
	// Reading pinned.bin MUST be a 100% local cache hit (0 backend GETs)!
	getsBefore := b.Stats().GetRequests.Load()
	got := make([]byte, 1<<20)
	if _, err := fs.ReadAt(ctx, pinNode.Ino, got, 0); err != nil {
		t.Fatal(err)
	}
	if b.Stats().GetRequests.Load() != getsBefore {
		t.Fatalf("pinned blob was evicted! extra backend GETs=%d", b.Stats().GetRequests.Load()-getsBefore)
	}
	if !bytes.Equal(got, pinData) {
		t.Fatal("pinned data mismatch")
	}
}

func TestSnapshotAndDisasterRecovery(t *testing.T) {
	ctx := context.Background()
	cloudDir := t.TempDir()
	backend, err := store.NewLocalDir(cloudDir, 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 55

	// Machine A: write files, flush, upload encrypted snapshot.
	dirA := t.TempDir()
	mA, _ := meta.Open(filepath.Join(dirA, "meta.db"))
	cA, _ := cache.New(filepath.Join(dirA, "staging"), filepath.Join(dirA, "cache"), 64<<20)
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fsA := New(DefaultConfig(), pcfg, mk, mA, cA, backend)

	d, _ := fsA.MkdirAll("albums/tokyo", 0o755)
	payload, _ := crypto.RandomBytes(300 * 1024)
	fn, _ := fsA.CreateFile(d.Ino, "shibuya.jpg", 0o644)
	_, _ = fsA.WriteAt(ctx, fn.Ino, payload, 0)
	fsA.CloseFile(fn.Ino)
	if err := fsA.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	snapName, _, rawB, encB, err := fsA.SnapshotMeta(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("snapshot %s raw=%d enc=%d", snapName, rawB, encB)
	_ = mA.Close()

	// Machine B (completely blank local disk, only masterKey + cloud backend!):
	dirB := t.TempDir()
	chosen, cloudFiles, err := RecoverMetaDB(ctx, mk, backend, filepath.Join(dirB, "meta.db"), "")
	if err != nil {
		t.Fatal(err)
	}
	if chosen.Name != snapName || cloudFiles != 1 {
		t.Fatalf("unexpected recover result: snap=%s files=%d", chosen.Name, cloudFiles)
	}
	mB, err := meta.Open(filepath.Join(dirB, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer mB.Close()
	cB, _ := cache.New(filepath.Join(dirB, "staging"), filepath.Join(dirB, "cache"), 64<<20)
	fsB := New(DefaultConfig(), pcfg, mk, mB, cB, backend)

	recNode, err := fsB.LookupPath("/albums/tokyo/shibuya.jpg")
	if err != nil {
		t.Fatal(err)
	}
	if recNode.State != meta.StateCloudOnly {
		t.Fatalf("expected CLOUD_ONLY on fresh machine, got %s", recNode.State)
	}
	got := make([]byte, len(payload))
	if _, err := fsB.ReadAt(ctx, recNode.Ino, got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("recovered file content mismatch")
	}
}

func TestStartupCrashRecovery(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	// 1. Clean uploaded file, later marked dirty during a crash that lost staging -> must roll back to CLOUD_ONLY.
	orig := []byte("safe cloud version")
	n1, _ := fs.CreateFile(1, "rollback.txt", 0o644)
	_, _ = fs.WriteAt(ctx, n1.Ino, orig, 0)
	fs.CloseFile(n1.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	// Simulate crash mid-COW: mark dirty without staging file present.
	_, _ = fs.Meta().MarkDirty(n1.Ino, 999, 0, "")
	fs.Cache().RemoveStagingFile(n1.Ino, "")

	// 2. Dirty file whose staging file grew past recorded SQLite size before power loss -> size reconciled.
	n2, _ := fs.CreateFile(1, "partial.bin", 0o644)
	stg2 := fs.Cache().StagingFilePath(n2.Ino, "")
	_ = os.WriteFile(stg2, bytes.Repeat([]byte("X"), 4096), 0o600)
	// Also drop a stale .tmp_ file to verify cleanup.
	stale := filepath.Join(fs.Cache().StagingDir(), ".tmp_crash_leftover")
	_ = os.WriteFile(stale, []byte("junk"), 0o600)

	fs.RecoverOnStartup()

	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("stale temp file not cleaned on startup recovery")
	}
	a1, _ := fs.GetAttr(n1.Ino)
	if a1.State != meta.StateCloudOnly {
		t.Fatalf("expected n1 rolled back to CLOUD_ONLY, got %s", a1.State)
	}
	buf := make([]byte, len(orig))
	if _, err := fs.ReadAt(ctx, n1.Ino, buf, 0); err != nil || !bytes.Equal(buf, orig) {
		t.Fatalf("rolled back file read mismatch: %q err=%v", string(buf), err)
	}
	a2, _ := fs.GetAttr(n2.Ino)
	if a2.Size != 4096 {
		t.Fatalf("expected n2 size reconciled to 4096, got %d", a2.Size)
	}
}
