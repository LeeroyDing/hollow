package vfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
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

// Regression test for Module 4 (Adaptive VFS Pack-Prefetch Locality Detector):
//   - High-locality thumbnail directory (/thumbs) MUST stay at <= 2 GETs (zero degradation!)
//   - Low-locality random-hash blob store (/blobs) MUST automatically suppress whole-pack prefetch
//     after observing <5% neighbor usefulness, keeping random cold reads at single-blob Range GETs
//   - Per-directory isolation: /blobs entering randomMode MUST NOT degrade /thumbs
//   - Sequential recovery: scanning a pack sequentially in /blobs exits randomMode cleanly
func TestVFS_AdaptiveLocality_RandomBlobStoreVsThumbnailDir(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	pcfg.TargetPackSize = 32 * 1024 * 1024
	fs, backend := newSlowTestFS(t, pcfg, 0)

	// 1. Populate /thumbs with 80 thumbnail files (32 KiB each -> 1 single pack of ~2.5 MiB).
	thumbsDir, err := fs.Mkdir(1, "thumbs", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	const numThumbs = 80
	thumbData := make([][]byte, numThumbs)
	thumbInos := make([]int64, numThumbs)
	for i := 0; i < numThumbs; i++ {
		buf := make([]byte, 32*1024)
		_, _ = rand.Read(buf)
		thumbData[i] = buf
		n, err := fs.CreateFile(thumbsDir.Ino, fmt.Sprintf("pic_%03d.jpg", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fs.WriteAt(ctx, n.Ino, buf, 0); err != nil {
			t.Fatal(err)
		}
		fs.CloseFile(n.Ino)
		thumbInos[i] = n.Ino
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// 2. Populate /blobs with 8 separate packs of 30 random-hash 32 KiB blobs each (240 blobs total).
	blobsDir, err := fs.Mkdir(1, "blobs", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	const numBlobPacks = 8
	const blobsPerPack = 30
	blobInos := make([][]int64, numBlobPacks)
	blobData := make([][][]byte, numBlobPacks)
	for p := 0; p < numBlobPacks; p++ {
		blobInos[p] = make([]int64, blobsPerPack)
		blobData[p] = make([][]byte, blobsPerPack)
		for j := 0; j < blobsPerPack; j++ {
			buf := make([]byte, 32*1024)
			_, _ = rand.Read(buf)
			h := crypto.HashHex(crypto.HashBytes(buf))
			n, err := fs.CreateFile(blobsDir.Ino, h, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := fs.WriteAt(ctx, n.Ino, buf, 0); err != nil {
				t.Fatal(err)
			}
			fs.CloseFile(n.Ino)
			blobInos[p][j] = n.Ino
			blobData[p][j] = buf
		}
		// Flush each batch as its own pack so /blobs spans 8 distinct multi-blob packs.
		if err := fs.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
	}

	// Part A: Cold read all 80 thumbnails in /thumbs -> MUST stay at <= 2 GETs (zero degradation!).
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	getsA0 := backend.Stats().GetRequests.Load()
	for i := 0; i < numThumbs; i++ {
		got := make([]byte, len(thumbData[i]))
		if _, err := fs.ReadAt(ctx, thumbInos[i], got, 0); err != nil || !bytes.Equal(got, thumbData[i]) {
			t.Fatalf("cold thumb read %d failed: %v", i, err)
		}
	}
	getsA := backend.Stats().GetRequests.Load() - getsA0
	t.Logf("Part A (/thumbs cold read 80 files): %d GETs", getsA)
	if getsA > 2 {
		t.Fatalf("regression! /thumbs cold read took %d GETs (must be <= 2)", getsA)
	}
	if fs.Metrics.PrefetchSuppressed.Load() != 0 {
		t.Fatalf("unexpected prefetch suppression on high-locality /thumbs: %d", fs.Metrics.PrefetchSuppressed.Load())
	}

	// Part B: Interleaved random cold reads across all 8 packs in /blobs (3 random files per pack = 24 reads).
	// Round 0 touches 1 blob per pack (8 single GETs).
	// Round 1 touches a 2nd blob per pack: first 2 packs probe whole-pack fetch (0% neighbor use),
	// then /blobs automatically suppresses whole-pack prefetch for packs 2..7!
	// Round 2 touches a 3rd blob per pack: packs 2..7 stay single-blob Range GETs!
	bytesB0 := backend.Stats().GetBytes.Load()
	wholeB0 := fs.Metrics.WholePackFetches.Load()
	suppB0 := fs.Metrics.PrefetchSuppressed.Load()
	for round := 0; round < 3; round++ {
		for p := 0; p < numBlobPacks; p++ {
			idx := round * 7
			got := make([]byte, 32*1024)
			if _, err := fs.ReadAt(ctx, blobInos[p][idx], got, 0); err != nil || !bytes.Equal(got, blobData[p][idx]) {
				t.Fatalf("random blob read pack=%d idx=%d failed: %v", p, idx, err)
			}
		}
	}
	bytesB := backend.Stats().GetBytes.Load() - bytesB0
	wholeB := fs.Metrics.WholePackFetches.Load() - wholeB0
	suppB := fs.Metrics.PrefetchSuppressed.Load() - suppB0
	t.Logf("Part B (/blobs 24 random reads across 8 packs): wholePacks=%d suppressed=%d downloaded=%.2f MiB (vs ~7.6 MiB unsuppressed)",
		wholeB, suppB, float64(bytesB)/(1<<20))
	if wholeB > 2 {
		t.Fatalf("expected at most 2 probe whole-pack fetches on random /blobs, got %d", wholeB)
	}
	if suppB < 10 {
		t.Fatalf("expected >= 10 suppressed whole-pack prefetches on random /blobs, got %d", suppB)
	}
	// 2 probe packs (~1.9 MiB) + ~18 single 32 KiB blobs (~0.6 MiB) <= 3.0 MiB (vs ~7.6 MiB if all 8 packs downloaded!).
	if bytesB > 3200*1024 {
		t.Fatalf("random /blobs read amplification too high: downloaded %.2f MiB", float64(bytesB)/(1<<20))
	}

	// Part C: Per-directory isolation! Clear cache WITHOUT resetting locality state (/blobs stays in randomMode),
	// and verify /thumbs STILL warms in <= 2 GETs!
	_ = fs.Cache().ClearCleanCache()
	fs.hitMu.Lock()
	fs.packHits = make(map[string]*packHitRecord)
	fs.hitMu.Unlock()
	getsC0 := backend.Stats().GetRequests.Load()
	for i := 0; i < numThumbs; i++ {
		got := make([]byte, len(thumbData[i]))
		if _, err := fs.ReadAt(ctx, thumbInos[i], got, 0); err != nil || !bytes.Equal(got, thumbData[i]) {
			t.Fatalf("isolated thumb read %d failed: %v", i, err)
		}
	}
	getsC := backend.Stats().GetRequests.Load() - getsC0
	t.Logf("Part C (/thumbs while /blobs in randomMode): %d GETs", getsC)
	if getsC > 2 {
		t.Fatalf("/blobs randomMode leaked into /thumbs! got %d GETs (expected <= 2)", getsC)
	}

	// Part D: Sequential scan recovery on /blobs! While /blobs is STILL in randomMode, scan all 30 files
	// of pack 5 sequentially -> samePackStreak >= 6 exits randomMode and fetches the rest in 1 whole-pack GET!
	getsD0 := backend.Stats().GetRequests.Load()
	for j := 0; j < blobsPerPack; j++ {
		got := make([]byte, 32*1024)
		if _, err := fs.ReadAt(ctx, blobInos[5][j], got, 0); err != nil || !bytes.Equal(got, blobData[5][j]) {
			t.Fatalf("sequential recovery read pack=5 j=%d failed: %v", j, err)
		}
	}
	getsD := backend.Stats().GetRequests.Load() - getsD0
	t.Logf("Part D (/blobs sequential recovery on 30-blob pack): %d GETs (vs 30 if stuck in randomMode)", getsD)
	if getsD > 8 {
		t.Fatalf("expected /blobs sequential scan to exit randomMode (<= 8 GETs), got %d", getsD)
	}
}

// Regression test for Module 5 (--auto-compact-tiny):
//   - Background AutoGC loop automatically compacts accumulated tiny (<4 MiB) packs into 1 pack
//   - Large sparse packs are left untouched when AutoRepack=false & AutoCompactTiny=true (TinyOnlyRepack)
//   - Cold reads after background tiny-pack compaction remain bit-exact
func TestVFS_AutoCompactTinyPacksBackground(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	backend, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64*1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	var key [32]byte
	_, _ = rand.Read(key[:])

	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	pcfg.TargetPackSize = 32 * 1024 * 1024

	vcfg := DefaultConfig()
	vcfg.AutoSnapshot = false
	vcfg.AutoGCInterval = 100 * time.Millisecond
	vcfg.AutoGCGrace = 0
	vcfg.AutoRepack = false
	vcfg.AutoCompactTiny = true
	vcfg.AutoCompactTinyMinPacks = 8
	vcfg.AutoCompactTinyMaxSize = 4 * 1024 * 1024

	// Create 12 tiny packs BEFORE starting background auto-gc (using a non-auto-gc FS first),
	// plus 1 large (>4 MiB) 50%-live sparse pack to verify TinyOnlyRepack leaves large sparse packs alone!
	initCfg := DefaultConfig()
	initFS := New(initCfg, pcfg, key, m, c, backend)
	initFS.Start(ctx)

	// 1. Large >4 MiB pack made 50% sparse (2 x 3 MiB files -> delete 1 -> 6 MiB pack with 3 MiB live).
	bigDir, err := initFS.Mkdir(1, "big", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	bigKeep := make([]byte, 3*1024*1024)
	bigDel := make([]byte, 3*1024*1024)
	_, _ = rand.Read(bigKeep)
	_, _ = rand.Read(bigDel)
	nKeep, _ := initFS.CreateFile(bigDir.Ino, "keep.bin", 0o644)
	_, _ = initFS.WriteAt(ctx, nKeep.Ino, bigKeep, 0)
	initFS.CloseFile(nKeep.Ino)
	nDel, _ := initFS.CreateFile(bigDir.Ino, "del.bin", 0o644)
	_, _ = initFS.WriteAt(ctx, nDel.Ino, bigDel, 0)
	initFS.CloseFile(nDel.Ino)
	if err := initFS.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if err := initFS.Unlink(bigDir.Ino, "del.bin"); err != nil {
		t.Fatal(err)
	}
	largeExtsBefore, err := m.GetExtents(nKeep.Ino)
	if err != nil || len(largeExtsBefore) == 0 {
		t.Fatalf("expected extents for big keep.bin: %v", err)
	}
	largePackIDBefore := largeExtsBefore[0].Blob.PackID

	// 2. 12 separate tiny packs (simulating continuous server drip uploading small tail packs).
	dripDir, err := initFS.Mkdir(1, "drip", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[int64][]byte, 12)
	for i := 0; i < 12; i++ {
		buf := make([]byte, 8*1024)
		_, _ = rand.Read(buf)
		n, err := initFS.CreateFile(dripDir.Ino, fmt.Sprintf("b_%02d.bin", i), 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := initFS.WriteAt(ctx, n.Ino, buf, 0); err != nil {
			t.Fatal(err)
		}
		initFS.CloseFile(n.Ino)
		if err := initFS.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		want[n.Ino] = buf
	}
	initFS.Stop()

	// Total packs before background AutoCompactTiny: 1 large sparse pack + 12 tiny packs = 13 packs.
	stBefore, _ := m.Stats()
	if stBefore.PackCount != 13 {
		t.Fatalf("expected 13 packs before auto-compact, got %d", stBefore.PackCount)
	}

	// Now start FS with AutoCompactTiny=true, AutoRepack=false!
	fs := New(vcfg, pcfg, key, m, c, backend)
	fs.Start(ctx)
	defer fs.Stop()

	// Wait for background AutoCompactTiny to compact the 12 tiny packs into 1 (leaving 1 large sparse + 1 merged = 2 packs).
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := fs.Meta().Stats()
		if st.PackCount == 2 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	st, err := fs.Meta().Stats()
	if err != nil {
		t.Fatal(err)
	}
	if st.PackCount != 2 {
		t.Fatalf("expected AutoCompactTiny to merge 12 tiny packs into 1 while preserving 1 large sparse pack (total 2), got %d packs", st.PackCount)
	}
	// Verify the large sparse pack was NOT repacked (TinyOnlyRepack honored!).
	largeExtsAfter, err := m.GetExtents(nKeep.Ino)
	if err != nil || len(largeExtsAfter) == 0 || largeExtsAfter[0].Blob.PackID != largePackIDBefore {
		t.Fatalf("TinyOnlyRepack should not have repacked large sparse pack %s!", largePackIDBefore)
	}

	// Clear local cache and verify all 12 files read back bit-exact from the newly compacted pack!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	for ino, expected := range want {
		got := make([]byte, len(expected))
		if _, err := fs.ReadAt(ctx, ino, got, 0); err != nil || !bytes.Equal(got, expected) {
			t.Fatalf("post-auto-compact read ino=%d failed: err=%v", ino, err)
		}
	}
}

// Regression test for VFS sparse file reading (leading, interior, trailing holes, and 100% sparse files).
func TestVFS_SparseFileReadHoles(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs, _ := newSlowTestFS(t, pcfg, 0)

	// 1. Create a file with a real data blob, then replace its extents with sparse gaps (leading + interior + trailing holes).
	n, err := fs.CreateFile(1, "sparse.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	segA := bytes.Repeat([]byte("A"), 4096)
	segB := bytes.Repeat([]byte("B"), 4096)
	if _, err := fs.WriteAt(ctx, n.Ino, segA, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n.Ino)
	n2, err := fs.CreateFile(1, "segb.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, n2.Ino, segB, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n2.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	extsA, err := fs.Meta().GetExtents(n.Ino)
	if err != nil || len(extsA) != 1 {
		t.Fatalf("get extents A: %v len=%d", err, len(extsA))
	}
	extsB, err := fs.Meta().GetExtents(n2.Ino)
	if err != nil || len(extsB) != 1 {
		t.Fatalf("get extents B: %v len=%d", err, len(extsB))
	}

	// Build a 32 KiB sparse file:
	//   [0..4K): leading hole (zeros)
	//   [4K..8K): segA
	//   [8K..20K): interior hole (zeros)
	//   [20K..24K): segB
	//   [24K..32K): trailing hole (zeros)
	sparseNode, err := fs.CreateFile(1, "sparse_holes.img", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Meta().CommitPack(nil, nil, []meta.FileExtentCommit{{
		Ino:         sparseNode.Ino,
		ExpectedGen: sparseNode.DirtyGen,
		Size:        32 * 1024,
		Extents: []meta.Extent{
			{FileOffset: 4096, Length: 4096, BlobHash: extsA[0].Blob.Hash},
			{FileOffset: 20480, Length: 4096, BlobHash: extsB[0].Blob.Hash},
		},
		NewState: meta.StateCloudOnly,
	}}); err != nil {
		t.Fatal(err)
	}

	// Also build a 100% all-zero 16 KiB sparse file (0 extents, size = 16 KiB).
	allZeroNode, err := fs.CreateFile(1, "all_zero_vfs.img", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Meta().CommitPack(nil, nil, []meta.FileExtentCommit{{
		Ino:         allZeroNode.Ino,
		ExpectedGen: allZeroNode.DirtyGen,
		Size:        16 * 1024,
		Extents:     nil,
		NewState:    meta.StateCloudOnly,
	}}); err != nil {
		t.Fatal(err)
	}

	fs.ResetColdReadState()
	_ = fs.Cache().ClearCleanCache()

	want := make([]byte, 32*1024)
	copy(want[4096:8192], segA)
	copy(want[20480:24576], segB)

	// Full read across all leading/interior/trailing holes.
	got := make([]byte, 32*1024)
	rn, err := fs.ReadAt(ctx, sparseNode.Ino, got, 0)
	if err != nil || rn != len(want) || !bytes.Equal(got, want) {
		t.Fatalf("full sparse read mismatch: n=%d err=%v", rn, err)
	}
	// Read strictly inside the trailing hole [26K..32K).
	tail := bytes.Repeat([]byte{0xff}, 6*1024)
	rn, err = fs.ReadAt(ctx, sparseNode.Ino, tail, 26*1024)
	if err != nil || rn != len(tail) || !bytes.Equal(tail, make([]byte, len(tail))) {
		t.Fatalf("trailing hole read mismatch: n=%d err=%v", rn, err)
	}
	// Read 100% all-zero sparse file.
	zeroBuf := bytes.Repeat([]byte{0xee}, 16*1024)
	rn, err = fs.ReadAt(ctx, allZeroNode.Ino, zeroBuf, 0)
	if err != nil || rn != len(zeroBuf) || !bytes.Equal(zeroBuf, make([]byte, len(zeroBuf))) {
		t.Fatalf("all-zero sparse read mismatch: n=%d err=%v", rn, err)
	}
}

// Regression test verifying remote ZIP (tail EOCD -> backward CD -> mid entry) and remote SQLite
// (header -> index -> leaf) random access NEVER false-trigger multi-MiB sequential pack prefetch.
func TestVFS_RemoteSQLiteAndZipNoFalseSequentialPrefetch(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 4 * 1024 * 1024
	pcfg.TargetPackSize = 8 * 1024 * 1024 // 2 x 8 MiB packs for a 16 MiB file
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs, backend := newSlowTestFS(t, pcfg, 0)

	const fileSize = 16 * 1024 * 1024
	raw, _ := crypto.RandomBytes(fileSize)
	n, err := fs.CreateFile(1, "archive.zip", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, n.Ino, raw, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. ZIP pattern: tail 512 KiB -> backward 512 KiB (Central Dir) -> middle 64 KiB entry.
	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()
	whole0 := fs.Metrics.WholePackFetches.Load()
	bytes0 := backend.Stats().GetBytes.Load()
	for _, r := range []struct{ off, sz int64 }{
		{fileSize - 512*1024, 512 * 1024},
		{fileSize - 1024*1024, 512 * 1024},
		{8 * 1024 * 1024, 64 * 1024},
	} {
		buf := make([]byte, r.sz)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, r.off); err != nil || !bytes.Equal(buf, raw[r.off:r.off+r.sz]) {
			t.Fatalf("zip read at %d failed: %v", r.off, err)
		}
	}
	fs.WaitPrefetch()
	if wp := fs.Metrics.WholePackFetches.Load() - whole0; wp != 0 {
		t.Fatalf("ZIP random access false-triggered %d whole-pack sequential prefetches!", wp)
	}
	if dl := backend.Stats().GetBytes.Load() - bytes0; dl > 1600*1024 {
		t.Fatalf("ZIP random access downloaded %.2f MiB (expected <= 1.5 MiB)", float64(dl)/(1<<20))
	}

	// 2. SQLite pattern: header 512 KiB -> B-tree index at 10 MiB (64 KiB) -> leaf at 5 MiB (64 KiB).
	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()
	whole0 = fs.Metrics.WholePackFetches.Load()
	bytes0 = backend.Stats().GetBytes.Load()
	for _, r := range []struct{ off, sz int64 }{
		{0, 512 * 1024},
		{10 * 1024 * 1024, 64 * 1024},
		{5 * 1024 * 1024, 64 * 1024},
	} {
		buf := make([]byte, r.sz)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, r.off); err != nil || !bytes.Equal(buf, raw[r.off:r.off+r.sz]) {
			t.Fatalf("sqlite read at %d failed: %v", r.off, err)
		}
	}
	fs.WaitPrefetch()
	if wp := fs.Metrics.WholePackFetches.Load() - whole0; wp != 0 {
		t.Fatalf("SQLite random access false-triggered %d whole-pack sequential prefetches!", wp)
	}
	if dl := backend.Stats().GetBytes.Load() - bytes0; dl > 1024*1024 {
		t.Fatalf("SQLite random access downloaded %.2f MiB (expected <= 1 MiB)", float64(dl)/(1<<20))
	}
}

// TestVFS_LinuxFUSE128KZipAndMP4SeekNoWholePackBlast verifies that Linux FUSE3's 128 KiB read
// granularity does not false-trigger 16-32 MiB whole-pack sequential prefetch when extracting a
// 1 MiB ZIP entry or decoding a ~1.2 MiB MP4 GOP after an EOF moov/EOCD seek, while still
// escalating cleanly once sustained post-seek playback exceeds 4 MiB.
func TestVFS_LinuxFUSE128KZipAndMP4SeekNoWholePackBlast(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 4 * 1024 * 1024
	pcfg.TargetPackSize = 16 * 1024 * 1024
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs, backend := newSlowTestFS(t, pcfg, 25*time.Millisecond)

	const fileSize = 32 * 1024 * 1024
	raw, _ := crypto.RandomBytes(fileSize)
	n, err := fs.CreateFile(1, "media_or_zip.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, n.Ino, raw, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate EOF moov/EOCD seek followed by 10 x 128 KiB (1.25 MiB) contiguous reads at mid-file.
	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()
	whole0 := fs.Metrics.WholePackFetches.Load()
	bytes0 := backend.Stats().GetBytes.Load()
	gets0 := backend.Stats().GetRequests.Load()

	// Head probe + EOF moov/EOCD.
	for _, r := range []struct{ off, sz int64 }{
		{0, 64 * 1024},
		{fileSize - 64*1024, 64 * 1024},
	} {
		buf := make([]byte, r.sz)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, r.off); err != nil || !bytes.Equal(buf, raw[r.off:r.off+r.sz]) {
			t.Fatalf("head/tail probe off=%d failed: %v", r.off, err)
		}
	}
	// Mid-file 1.25 MiB burst in Linux FUSE3 128 KiB reads.
	const midStart = 12 * 1024 * 1024
	for i := int64(0); i < 10; i++ {
		off := midStart + i*128*1024
		buf := make([]byte, 128*1024)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, off); err != nil || !bytes.Equal(buf, raw[off:off+128*1024]) {
			t.Fatalf("mid burst read off=%d failed: %v", off, err)
		}
	}
	fs.WaitPrefetch()

	if wp := fs.Metrics.WholePackFetches.Load() - whole0; wp != 0 {
		t.Fatalf("1.25 MiB post-seek burst false-triggered %d whole-pack prefetches!", wp)
	}
	if dl := backend.Stats().GetBytes.Load() - bytes0; dl > 2400*1024 {
		t.Fatalf("1.25 MiB post-seek burst downloaded %.2f MiB (expected <= 2.35 MiB with forward read-ahead)", float64(dl)/(1<<20))
	}
	if gets := backend.Stats().GetRequests.Load() - gets0; gets > 5 {
		t.Fatalf("1.25 MiB post-seek burst took %d GETs (expected <= 5 with two-stage forward read-ahead)", gets)
	}

	// Continuing to stream past 4 MiB from midStart MUST escalate cleanly to whole-pack prefetch!
	for i := int64(10); i < 48; i++ {
		off := midStart + i*128*1024
		buf := make([]byte, 128*1024)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, off); err != nil || !bytes.Equal(buf, raw[off:off+128*1024]) {
			t.Fatalf("sustained stream read off=%d failed: %v", off, err)
		}
	}
	fs.WaitPrefetch()
	if wp := fs.Metrics.WholePackFetches.Load() - whole0; wp == 0 {
		t.Fatalf("sustained >4 MiB post-seek stream failed to engage whole-pack prefetch")
	}
}

// TestVFS_HighRTTEvidenceBasedForwardReadAheadAndCoalescing verifies:
//   - Tiny 4 KiB point reads (including B-tree hops 176 KiB apart and random IOPS) NEVER over-fetch
//     beyond exact 64 KiB AEAD frames (zero blind read amplification)
//   - Multi-stream tracking preserves head stream locality across an interleaved EOF probe
//   - Concurrent overlapping Range GETs on the same blob coalesce into 1 single cloud GET
func TestVFS_HighRTTEvidenceBasedForwardReadAheadAndCoalescing(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 4 * 1024 * 1024
	pcfg.TargetPackSize = 16 * 1024 * 1024
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs, backend := newSlowTestFS(t, pcfg, 35*time.Millisecond)

	const fileSize = 16 * 1024 * 1024
	raw, _ := crypto.RandomBytes(fileSize)
	n, err := fs.CreateFile(1, "structured.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, n.Ino, raw, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()

	// 1. Calibrate RTT EWMA (>= 20 ms) and test B-tree style 4 KiB hops 176 KiB apart:
	//    Must fetch exact 64 KiB frames only (zero speculative 1 MiB bloat!).
	bytes0 := backend.Stats().GetBytes.Load()
	for _, off := range []int64{0, 4*1024*1024 + 128*1024, 4*1024*1024 + 304*1024} {
		buf := make([]byte, 4096)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, off); err != nil || !bytes.Equal(buf, raw[off:off+4096]) {
			t.Fatalf("point read off=%d failed: %v", off, err)
		}
	}
	if dl := backend.Stats().GetBytes.Load() - bytes0; dl > 210*1024 {
		t.Fatalf("3 x 4 KiB point reads downloaded %d bytes (expected <= 210 KiB = 3 exact 64 KiB frames)", dl)
	}

	// 2. Concurrent overlapping reads hitting the same blob frames must coalesce into 1 GET:
	//    Reader A fetches [off, off+128K) (with 384K forward); Reader B concurrently reads 4 KiB inside it.
	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()
	overlapOff := int64(8 * 1024 * 1024)
	getsOv0 := backend.Stats().GetRequests.Load()
	var wg sync.WaitGroup
	var errA, errB error
	bufA := make([]byte, 128*1024)
	bufB := make([]byte, 4096)
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, errA = fs.ReadAt(ctx, n.Ino, bufA, overlapOff)
	}()
	go func() {
		defer wg.Done()
		time.Sleep(5 * time.Millisecond) // let Reader A register in-flight range first
		_, errB = fs.ReadAt(ctx, n.Ino, bufB, overlapOff+16*1024)
	}()
	wg.Wait()
	if errA != nil || !bytes.Equal(bufA, raw[overlapOff:overlapOff+128*1024]) {
		t.Fatalf("concurrent reader A failed: %v", errA)
	}
	if errB != nil || !bytes.Equal(bufB, raw[overlapOff+16*1024:overlapOff+20*1024]) {
		t.Fatalf("concurrent reader B failed: %v", errB)
	}
	if gets := backend.Stats().GetRequests.Load() - getsOv0; gets != 1 {
		t.Fatalf("overlapping concurrent reads issued %d GETs (expected 1 coalesced GET)", gets)
	}

	// 3. Multi-stream preservation: 64 KiB at head (384 KiB forward) -> EOF 4 KiB probe -> resume head
	//    continues stream 0 cleanly with 0 extra GETs for [64K..320K), while ONLY the requested 64 KiB
	//    head frame (not the 320 KiB speculative read-ahead suffix!) is written to SSD Main.
	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()
	getsMS0 := backend.Stats().GetRequests.Load()
	ssdWr0 := fs.Cache().Stats().SSDWriteBytes
	h0 := make([]byte, 64*1024)
	if _, err := fs.ReadAt(ctx, n.Ino, h0, 0); err != nil || !bytes.Equal(h0, raw[:64*1024]) {
		t.Fatalf("head0 read failed: %v", err)
	}
	if ssdDelta := fs.Cache().Stats().SSDWriteBytes - ssdWr0; ssdDelta > 64*1024 {
		t.Fatalf("64 KiB head read wrote %d bytes to SSD (speculative read-ahead leaked past KindPrefetch!)", ssdDelta)
	}
	eof4k := make([]byte, 4096)
	if _, err := fs.ReadAt(ctx, n.Ino, eof4k, fileSize-4096); err != nil || !bytes.Equal(eof4k, raw[fileSize-4096:]) {
		t.Fatalf("eof read failed: %v", err)
	}
	h1 := make([]byte, 128*1024)
	h2 := make([]byte, 128*1024)
	if _, err := fs.ReadAt(ctx, n.Ino, h1, 64*1024); err != nil || !bytes.Equal(h1, raw[64*1024:192*1024]) {
		t.Fatalf("head1 read failed: %v", err)
	}
	if _, err := fs.ReadAt(ctx, n.Ino, h2, 192*1024); err != nil || !bytes.Equal(h2, raw[192*1024:320*1024]) {
		t.Fatalf("head2 read failed: %v", err)
	}
	if gets := backend.Stats().GetRequests.Load() - getsMS0; gets != 2 {
		t.Fatalf("head+EOF+head-resume took %d GETs (expected 2: head 384 KiB + EOF 64 KiB)", gets)
	}

	// 4. 12 uncorrelated 4 KiB random reads across distinct 1 MiB offsets download ONLY 12 x 64 KiB!
	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()
	bytesR0 := backend.Stats().GetBytes.Load()
	for i := int64(0); i < 12; i++ {
		off := i * 1024 * 1024
		buf := make([]byte, 4096)
		if _, err := fs.ReadAt(ctx, n.Ino, buf, off); err != nil || !bytes.Equal(buf, raw[off:off+4096]) {
			t.Fatalf("rand4k read %d failed: %v", i, err)
		}
	}
	if dl := backend.Stats().GetBytes.Load() - bytesR0; dl > 820*1024 {
		t.Fatalf("12 x 4 KiB random reads downloaded %.2f KiB (want <= 820 KiB = 12 exact 64 KiB frames)", float64(dl)/1024)
	}
}

// Regression test verifying VFS Packer omits >= 64 KiB all-zero chunks on sparse large files
// and reads them back bit-exact after cache eviction.
func TestVFS_PackerSparseLargeFileZeroHoleElision(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 4 * 1024 * 1024
	pcfg.TargetPackSize = 16 * 1024 * 1024
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs, backend := newSlowTestFS(t, pcfg, 0)

	// 16 MiB file with 12 MiB of zeros and only 4 MiB of real random data at [4 MiB..8 MiB).
	raw := make([]byte, 16*1024*1024)
	payload, _ := crypto.RandomBytes(4 * 1024 * 1024)
	copy(raw[4*1024*1024:8*1024*1024], payload)

	n, err := fs.CreateFile(1, "vm_sparse.raw", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, n.Ino, raw, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n.Ino)

	puts0 := backend.Stats().PutBytes.Load()
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	uploaded := backend.Stats().PutBytes.Load() - puts0
	t.Logf("VFS Packer 16 MiB sparse file (4 MiB data) uploaded: %.2f MiB", float64(uploaded)/(1<<20))
	if uploaded > 5*1024*1024 {
		t.Fatalf("VFS Packer failed to elide 12 MiB of zero holes: uploaded %.2f MiB", float64(uploaded)/(1<<20))
	}

	_, _, _ = fs.Evict("/")
	fs.ResetColdReadState()
	got := make([]byte, len(raw))
	if rn, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || rn != len(raw) || !bytes.Equal(got, raw) {
		t.Fatalf("sparse VFS readback mismatch: rn=%d err=%v", rn, err)
	}
}
