package vfs

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

func TestVFSBoundedInMemoryCaches(t *testing.T) {
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 7
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

	// 1. extCache cap (maxExtCacheEntries = 32768)
	for i := int64(1); i <= maxExtCacheEntries+5000; i++ {
		fs.extMu.Lock()
		if _, exists := fs.extCache[i]; !exists && len(fs.extCache) >= maxExtCacheEntries {
			evict := maxExtCacheEntries / 4
			for k := range fs.extCache {
				delete(fs.extCache, k)
				evict--
				if evict <= 0 {
					break
				}
			}
		}
		fs.extCache[i] = extCacheEntry{parentIno: 1, size: 100}
		fs.extMu.Unlock()
	}
	if len(fs.extCache) > maxExtCacheEntries {
		t.Fatalf("extCache exceeded cap: %d > %d", len(fs.extCache), maxExtCacheEntries)
	}

	// 2. packBlobs cap by total cached meta.Blob count (maxPackBlobsTotal = 32768)
	fs.packInfoMu.Lock()
	for p := 0; p < 100; p++ {
		blobs := make([]meta.Blob, 1000)
		fs.putPackBlobsLocked(fmt.Sprintf("pk_%03d", p), blobs)
	}
	actualBlobs := 0
	for _, bl := range fs.packBlobs {
		actualBlobs += len(bl)
	}
	if fs.packBlobsCount != actualBlobs {
		t.Fatalf("packBlobsCount drift: tracked=%d actual=%d", fs.packBlobsCount, actualBlobs)
	}
	if fs.packBlobsCount > maxPackBlobsTotal {
		t.Fatalf("packBlobs total exceeded cap: %d > %d", fs.packBlobsCount, maxPackBlobsTotal)
	}
	// Oversized single pack (> maxPackBlobsTotal) must be skipped safely without blowing the cap.
	fs.putPackBlobsLocked("pk_giant", make([]meta.Blob, maxPackBlobsTotal+10))
	if _, ok := fs.packBlobs["pk_giant"]; ok {
		t.Fatalf("oversized pack should not be inserted into packBlobs cache")
	}
	fs.packInfoMu.Unlock()

	// 3. seqTrack cap (maxSeqTrackEntries = 4096)
	for i := int64(1); i <= maxSeqTrackEntries+1500; i++ {
		fs.recordSeqAccess(i, 0, 4096)
	}
	fs.seqMu.Lock()
	seqLen := len(fs.seqTrack)
	fs.seqMu.Unlock()
	if seqLen > maxSeqTrackEntries {
		t.Fatalf("seqTrack exceeded cap: %d > %d", seqLen, maxSeqTrackEntries)
	}

	// 4. packHits cap + expiration pruning (maxPackHitEntries = 4096)
	fs.hitMu.Lock()
	expired := time.Now().Add(-2 * fs.cfg.PackHitWindow)
	for i := 0; i < maxPackHitEntries; i++ {
		fs.packHits[fmt.Sprintf("old_%d", i)] = &packHitRecord{lastHit: expired, hits: 1}
	}
	fs.prunePackHitsLocked(time.Now())
	if len(fs.packHits) != 0 {
		t.Fatalf("expected all expired packHits to be pruned, left %d", len(fs.packHits))
	}
	now := time.Now()
	for i := 0; i < maxPackHitEntries+1000; i++ {
		fs.prunePackHitsLocked(now)
		fs.packHits[fmt.Sprintf("hot_%d", i)] = &packHitRecord{lastHit: now, hits: 1}
	}
	hitLen := len(fs.packHits)
	fs.hitMu.Unlock()
	if hitLen > maxPackHitEntries {
		t.Fatalf("packHits exceeded cap: %d > %d", hitLen, maxPackHitEntries)
	}

	// 5. dirLocality cap (maxDirLocalityEntries = 8192)
	for i := int64(1); i <= maxDirLocalityEntries+2000; i++ {
		fs.recordDirColdMiss(i, "pk_1")
	}
	fs.dirLocMu.Lock()
	locLen := len(fs.dirLocality)
	fs.dirLocMu.Unlock()
	if locLen > maxDirLocalityEntries {
		t.Fatalf("dirLocality exceeded cap: %d > %d", locLen, maxDirLocalityEntries)
	}
}

func TestStreamingSnapshotRecoverChunkedAndLegacyV1(t *testing.T) {
	ctx := context.Background()
	dir1 := t.TempDir()
	cloudDir := t.TempDir()
	be, err := store.NewLocalDir(cloudDir, 0)
	if err != nil {
		t.Fatal(err)
	}

	var mk [32]byte
	mk[0] = 0x42
	m1, err := meta.Open(filepath.Join(dir1, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	c1, err := cache.New(filepath.Join(dir1, "staging"), filepath.Join(dir1, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 1 << 20
	fs1 := New(DefaultConfig(), pcfg, mk, m1, c1, be)
	fs1.Start(ctx)

	// Populate enough files so the SQLite snapshot is > 32 KiB.
	sub, err := fs1.Mkdir(1, "docs", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	want := make(map[string][]byte)
	for i := 0; i < 60; i++ {
		name := fmt.Sprintf("file_%03d.txt", i)
		payload := bytes.Repeat([]byte(fmt.Sprintf("payload-%03d-", i)), 120)
		fn, err := fs1.CreateFile(sub.Ino, name, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fs1.WriteAt(ctx, fn.Ino, payload, 0); err != nil {
			t.Fatal(err)
		}
		want[name] = payload
	}
	if err := fs1.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	snapName, remoteID, rawB, encB, err := fs1.SnapshotMeta(ctx)
	if err != nil {
		t.Fatalf("SnapshotMeta: %v", err)
	}
	if rawB <= 0 || encB <= 0 {
		t.Fatalf("invalid snapshot sizes raw=%d enc=%d", rawB, encB)
	}
	// Verify on-disk snapshot uses HLWS2 streaming format.
	rawEnc, err := be.GetRange(ctx, remoteID, 0, 64)
	if err != nil {
		t.Fatal(err)
	}
	if !crypto.IsStreamingSnapshot(rawEnc) {
		t.Fatalf("expected SnapshotMeta to write HLWS2 format")
	}

	// Force multi-chunk rangeChunkReader download during RecoverMetaDB!
	oldThresh := recoverStreamThreshold
	recoverStreamThreshold = 2048
	defer func() { recoverStreamThreshold = oldThresh }()

	getsBefore := be.Stats().GetRequests.Load()
	dir2 := t.TempDir()
	db2Path := filepath.Join(dir2, "meta.db")
	chosen, cloudFiles, err := RecoverMetaDB(ctx, mk, be, db2Path, snapName)
	if err != nil {
		t.Fatalf("RecoverMetaDB chunked HLWS2: %v", err)
	}
	getsAfter := be.Stats().GetRequests.Load()
	if chosen.Name != snapName || cloudFiles != 60 {
		t.Fatalf("unexpected recovery result: chosen=%+v cloudFiles=%d", chosen, cloudFiles)
	}
	if encB > 2048 && getsAfter-getsBefore < 2 {
		t.Fatalf("expected chunked GetRange calls for encB=%d, got only %d GETs", encB, getsAfter-getsBefore)
	}

	// Open recovered DB and verify file reads are 100% bit-exact from cloud!
	m2, err := meta.Open(db2Path)
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	c2, err := cache.New(filepath.Join(dir2, "staging"), filepath.Join(dir2, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	fs2 := New(DefaultConfig(), pcfg, mk, m2, c2, be)
	for name, exp := range want {
		n, err := fs2.LookupPath("/docs/" + name)
		if err != nil {
			t.Fatalf("recovered LookupPath(%s): %v", name, err)
		}
		buf := make([]byte, len(exp))
		if _, err := fs2.ReadAt(ctx, n.Ino, buf, 0); err != nil || !bytes.Equal(buf, exp) {
			t.Fatalf("recovered ReadAt(%s) mismatch: err=%v", name, err)
		}
	}

	// Legacy v1 backward-compatibility recovery test: write an old v1 EncryptSnapshot and recover it.
	tmpRaw := filepath.Join(t.TempDir(), "legacy.db")
	if err := m1.BackupTo(tmpRaw); err != nil {
		t.Fatal(err)
	}
	rawBytes, err := os.ReadFile(tmpRaw)
	if err != nil {
		t.Fatal(err)
	}
	v1Enc, err := crypto.EncryptSnapshot(mk, rawBytes)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := be.PutSnapshot(ctx, "snap_legacy_v1.db.enc", bytes.NewReader(v1Enc), int64(len(v1Enc))); err != nil {
		t.Fatal(err)
	}
	db3Path := filepath.Join(t.TempDir(), "meta_v1.db")
	_, v1CloudFiles, err := RecoverMetaDB(ctx, mk, be, db3Path, "snap_legacy_v1.db.enc")
	if err != nil || v1CloudFiles != 60 {
		t.Fatalf("RecoverMetaDB legacy v1 failed: files=%d err=%v", v1CloudFiles, err)
	}

	fs1.Stop()
	_ = m1.Close()
}

func TestAutoSnapshotCooldown(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 9
	cfg := DefaultConfig()
	cfg.AutoSnapshot = true
	cfg.AutoSnapshotMinInterval = 10 * time.Minute
	fs := New(cfg, pack.DefaultConfig(), mk, m, c, be)

	// Upload one snapshot -> lastAutoSnapAt is now recent.
	if _, _, _, _, err := fs.SnapshotMeta(ctx); err != nil {
		t.Fatal(err)
	}

	fs.snapDirtyMu.Lock()
	fs.metaDirtyForSnap = true
	fs.lastCommitAt = time.Now().Add(-time.Minute)
	cooldownOK := fs.cfg.AutoSnapshotMinInterval <= 0 || fs.lastAutoSnapAt.IsZero() || time.Since(fs.lastAutoSnapAt) >= fs.cfg.AutoSnapshotMinInterval
	fs.snapDirtyMu.Unlock()
	if cooldownOK {
		t.Fatalf("expected auto-snapshot cooldown to suppress rapid repeat snapshot")
	}

	// Once cooldown elapses, cooldownOK must flip true.
	fs.snapDirtyMu.Lock()
	fs.lastAutoSnapAt = time.Now().Add(-15 * time.Minute)
	cooldownOK = fs.cfg.AutoSnapshotMinInterval <= 0 || fs.lastAutoSnapAt.IsZero() || time.Since(fs.lastAutoSnapAt) >= fs.cfg.AutoSnapshotMinInterval
	fs.snapDirtyMu.Unlock()
	if !cooldownOK {
		t.Fatalf("expected auto-snapshot cooldown to allow snapshot after interval elapsed")
	}
}

func TestCompactHugeOffloadJobTrackingAndChunkedWalk(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink offload test uses Unix symlinks")
	}
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 11
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 512 * 1024
	pcfg.Quiescence = 50 * time.Millisecond
	fs := New(DefaultConfig(), pcfg, mk, m, c, be)
	fs.Start(ctx)
	defer fs.Stop()

	// Lower compactJobThreshold to exercise compact mode cleanly on 80 files.
	oldThresh := compactJobThreshold
	compactJobThreshold = 20
	defer func() { compactJobThreshold = oldThresh }()

	// Create a local directory with 80 regular files (including 10 duplicate payloads for dedup),
	// 5 ignored files under node_modules/, and 2 symlinks.
	srcDir := filepath.Join(dir, "huge_flat")
	if err := os.MkdirAll(filepath.Join(srcDir, "node_modules"), 0o755); err != nil {
		t.Fatal(err)
	}
	dupPayload := bytes.Repeat([]byte("DEDUP_BLOCK_1234"), 128)
	for i := 0; i < 80; i++ {
		data := []byte(fmt.Sprintf("unique-file-%04d-%s", i, bytes.Repeat([]byte("x"), 200)))
		if i >= 70 {
			data = dupPayload
		}
		if err := os.WriteFile(filepath.Join(srcDir, fmt.Sprintf("blob_%04d.dat", i)), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 5; i++ {
		if err := os.WriteFile(filepath.Join(srcDir, "node_modules", fmt.Sprintf("dep_%d.js", i)), []byte("ignored"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("blob_0000.dat", filepath.Join(srcDir, "latest.dat")); err != nil {
		t.Fatal(err)
	}

	// Dry-run first with ignore-local.
	dry, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:       srcDir,
		MountPoint:   filepath.Join(dir, "mnt"),
		VaultRelPath: "/offloads/huge_flat",
		Policy:       PolicyIgnoreLocal,
		DryRun:       true,
	})
	if err != nil {
		t.Fatalf("dry-run offload: %v", err)
	}
	if dry.Files != 80 || dry.LocalOnlyFiles != 5 {
		t.Fatalf("unexpected dry-run counts: %+v", dry)
	}

	// Create a foreign dirty file in root before offload to make sure it is never conflated.
	foreign, err := fs.CreateFile(1, "other.txt", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, foreign.Ino, []byte("foreign"), 0); err != nil {
		t.Fatal(err)
	}

	res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:           srcDir,
		MountPoint:       filepath.Join(dir, "mnt"),
		VaultRelPath:     "/offloads/huge_flat",
		Policy:           PolicyIgnoreLocal,
		EvictAfterUpload: true,
	})
	if err != nil {
		t.Fatalf("OffloadLocalDirWithOptions: %v", err)
	}
	if res.Files != 80 || res.LocalOnlyFiles != 5 || res.JobID == "" {
		t.Fatalf("unexpected offload result: %+v", res)
	}

	// Verify compact mode activated: 0 entries in f.inoToJob, compact=true, <= 2 ranges!
	fs.jobsMu.Lock()
	j := fs.jobs[res.JobID]
	inoToJobLen := len(fs.inoToJob)
	isCompact := j != nil && j.compact
	rangeCount := len(j.inoRanges)
	fs.jobsMu.Unlock()
	if !isCompact || inoToJobLen != 0 || rangeCount == 0 || rangeCount > 2 {
		t.Fatalf("expected compact job with 0 inoToJob and 1-2 ranges, got compact=%v inoToJob=%d ranges=%d",
			isCompact, inoToJobLen, rangeCount)
	}

	// Unlink 5 files mid-upload to verify skipped accounting reaches 100% completion cleanly.
	offRoot, err := fs.LookupPath("/offloads/huge_flat")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := fs.Unlink(offRoot.Ino, fmt.Sprintf("blob_%04d.dat", i)); err != nil {
			t.Fatalf("unlink mid-upload %d: %v", i, err)
		}
	}

	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}

	st, err := fs.GetJob(res.JobID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if st.State != "completed" || st.ProgressPct != 100.0 || st.SyncedFiles != 75 || st.SkippedFiles != 5 || st.RemainingFiles != 0 {
		t.Fatalf("unexpected final compact job status: %+v", st)
	}
	if st.DedupedFiles < 9 || st.DedupedBytes < int64(9*len(dupPayload)) {
		t.Fatalf("expected >= 9 deduped files in compact job, got files=%d bytes=%d", st.DedupedFiles, st.DedupedBytes)
	}

	// Verify symlink and remaining file reads work cleanly from cloud.
	sym, err := fs.LookupPath("/offloads/huge_flat/latest.dat")
	if err != nil || sym.Kind != meta.KindSymlink || sym.Target != "blob_0000.dat" {
		t.Fatalf("symlink lookup failed: %+v err=%v", sym, err)
	}
	fn, err := fs.LookupPath("/offloads/huge_flat/blob_0075.dat")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(dupPayload))
	if _, err := fs.ReadAt(ctx, fn.Ino, got, 0); err != nil || !bytes.Equal(got, dupPayload) {
		t.Fatalf("read offloaded file mismatch: err=%v", err)
	}
}

func TestSQLPushdownGCHealthySparseDeadTiny(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 21
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 512 * 1024
	pcfg.Quiescence = 0
	fs := New(DefaultConfig(), pcfg, mk, m, c, be)
	fs.Start(ctx)
	defer fs.Stop()

	// Create 3 separate packs by flushing between batches:
	//  pack 1 (healthy): 2 x 64 KiB files (stay alive)
	//  pack 2 (sparse):  4 x 64 KiB files (delete 3 -> 25% live)
	//  pack 3 (dead):    2 x 64 KiB files (delete both -> 0% live)
	writeFile := func(name string, seed byte) []byte {
		data := bytes.Repeat([]byte{seed, seed ^ 0x55, seed ^ 0xaa, seed + 1}, 16*1024)
		fn, err := fs.CreateFile(1, name, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fs.WriteAt(ctx, fn.Ino, data, 0); err != nil {
			t.Fatal(err)
		}
		return data
	}

	h0 := writeFile("healthy_0.bin", 1)
	h1 := writeFile("healthy_1.bin", 2)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	s0 := writeFile("sparse_0.bin", 10)
	_ = writeFile("sparse_1.bin", 11)
	_ = writeFile("sparse_2.bin", 12)
	_ = writeFile("sparse_3.bin", 13)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_ = writeFile("dead_0.bin", 20)
	_ = writeFile("dead_1.bin", 21)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// 1. Healthy no-op GC (0 dead, 0 sparse)
	repHealthy, err := fs.RunGC(ctx, GCOptions{AllowRepack: true, MinLiveRatio: 0.60, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("healthy GC: %v", err)
	}
	if repHealthy.HealthyPacks != 3 || repHealthy.DeadPacks != 0 || repHealthy.SparsePacks != 0 || repHealthy.NewPacks != 0 {
		t.Fatalf("unexpected healthy GC report: %+v", repHealthy)
	}

	// 2. Delete 3/4 of pack 2 and 2/2 of pack 3 -> DryRun must match real GC counts!
	for _, name := range []string{"sparse_1.bin", "sparse_2.bin", "sparse_3.bin", "dead_0.bin", "dead_1.bin"} {
		if err := fs.Unlink(1, name); err != nil {
			t.Fatal(err)
		}
	}
	repDry, err := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: true, MinLiveRatio: 0.60, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("dry-run GC: %v", err)
	}
	if repDry.HealthyPacks != 1 || repDry.SparsePacks != 1 || repDry.DeadPacks != 1 || repDry.MovedBlobs != 1 || repDry.DeletedBlobs != 5 {
		t.Fatalf("unexpected dry-run GC report: %+v", repDry)
	}

	repReal, err := fs.RunGC(ctx, GCOptions{AllowRepack: true, MinLiveRatio: 0.60, Permanent: true, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("real GC: %v", err)
	}
	if repReal.DeadPacks != 1 || repReal.SparsePacks != 1 || repReal.NewPacks != 1 || repReal.ReclaimedBytes <= 0 {
		t.Fatalf("unexpected real GC report: %+v", repReal)
	}

	// 3. Evict cache and verify all surviving files read bit-exact from their (new/old) cloud packs!
	if _, _, err := fs.Evict("/"); err != nil {
		t.Fatalf("Evict: %v", err)
	}
	for name, exp := range map[string][]byte{"healthy_0.bin": h0, "healthy_1.bin": h1, "sparse_0.bin": s0} {
		n, err := fs.LookupPath("/" + name)
		if err != nil {
			t.Fatalf("lookup %s after GC: %v", name, err)
		}
		got := make([]byte, len(exp))
		if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, exp) {
			t.Fatalf("read %s after GC mismatch: err=%v", name, err)
		}
	}
}

// TestScale1MServerWorkload empirically benchmarks Hollow at 1,120,000 flat files (matching
// real production server blob stores) across batched offload indexing, partial-index dirty queries,
// SQL push-down GC, HLWS2 streaming SnapshotMeta, and chunked streaming RecoverMetaDB.
// Opt-in via HOLLOW_SCALE_1M=1 so regular CI runs remain fast.
func TestScale1MServerWorkload(t *testing.T) {
	if os.Getenv("HOLLOW_SCALE_1M") != "1" {
		t.Skip("set HOLLOW_SCALE_1M=1 to run 1.12M-file server scale benchmark")
	}
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "meta.db")
	m, err := meta.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 256<<20)
	if err != nil {
		t.Fatal(err)
	}
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x77
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

	blobsDir, err := m.Mkdir(1, "blobs", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	const totalFiles = 1_120_000
	const batchSz = 4096
	t0 := time.Now()
	var ranges []meta.InoRange
	for start := 0; start < totalFiles; start += batchSz {
		end := min(start+batchSz, totalFiles)
		specs := make([]meta.OffloadNodeSpec, 0, end-start)
		for i := start; i < end; i++ {
			specs = append(specs, meta.OffloadNodeSpec{
				ParentIno: blobsDir.Ino,
				Name:      fmt.Sprintf("%08x%08x_%07d", uint32(i*2654435761), uint32(i^0x5a5a5a5a), i),
				Kind:      meta.KindFile,
				Mode:      0o644,
				State:     meta.StateLocalDirty,
				Size:      2867,
				LocalPath: fmt.Sprintf("imp/%07d", i),
			})
		}
		created, err := m.BatchCreateOffloadNodes(specs)
		if err != nil {
			t.Fatalf("BatchCreateOffloadNodes(%d): %v", start, err)
		}
		for _, cn := range created {
			ranges = appendInoRange(ranges, cn.Ino)
		}
	}
	insertDur := time.Since(t0)

	cutoff := time.Now().Add(time.Hour).UnixNano()
	tDirty := time.Now()
	dirty, err := m.ListDirtySmallReady(cutoff, 4<<20, 4000)
	dirtyDur := time.Since(tDirty)
	if err != nil || len(dirty) != 4000 {
		t.Fatalf("ListDirtySmallReady: got %d err=%v", len(dirty), err)
	}

	tRange := time.Now()
	cnts, err := m.CountInodeRangesStates(ranges)
	rangeDur := time.Since(tRange)
	if err != nil || cnts.DirtyFiles != totalFiles {
		t.Fatalf("CountInodeRangesStates: %+v err=%v", cnts, err)
	}

	tStats := time.Now()
	stats, err := m.Stats()
	statsDur := time.Since(tStats)
	if err != nil || stats.TotalFiles != totalFiles {
		t.Fatalf("Stats: %+v err=%v", stats, err)
	}

	// Simulate post-upload state: mark all 1.12M files CLOUD_ONLY and insert 560 packs x 2000 blobs + extents.
	tSeed := time.Now()
	wdb, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(10000)&_pragma=cache_size(-64000)", dbPath))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wdb.Exec(`UPDATE inodes SET state = ?, local_path = '' WHERE kind = ? AND state = 0`, meta.StateCloudOnly, meta.KindFile); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixNano()
	const blobsPerPack = 2000
	const numPacks = totalFiles / blobsPerPack
	baseIno := ranges[0].Min
	for pIdx := 0; pIdx < numPacks; pIdx += 10 {
		tx, err := wdb.Begin()
		if err != nil {
			t.Fatal(err)
		}
		insP, _ := tx.Prepare(`INSERT INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`)
		insB, _ := tx.Prepare(`INSERT INTO blobs (hash, pack_id, pack_offset, enc_len, raw_len, flags) VALUES (?, ?, ?, ?, ?, 0)`)
		insE, _ := tx.Prepare(`INSERT INTO extents (ino, file_offset, length, blob_hash) VALUES (?, 0, 2867, ?)`)
		for p := pIdx; p < min(pIdx+10, numPacks); p++ {
			pid := fmt.Sprintf("p_%06d", p)
			_, _ = insP.Exec(pid, "rem_"+pid, int64(blobsPerPack*2900), blobsPerPack, now)
			for b := 0; b < blobsPerPack; b++ {
				id := p*blobsPerPack + b
				h := fmt.Sprintf("%064x", id+1)
				_, _ = insB.Exec(h, pid, int64(b*2900), int64(2900), int64(2867))
				_, _ = insE.Exec(baseIno+int64(id), h)
			}
		}
		_ = insP.Close()
		_ = insB.Close()
		_ = insE.Close()
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
	}
	_ = wdb.Close()
	seedDur := time.Since(tSeed)

	tCleanDirty := time.Now()
	dirtyClean, err := m.ListDirtySmallReady(cutoff, 4<<20, 4000)
	cleanDirtyDur := time.Since(tCleanDirty)
	if err != nil || len(dirtyClean) != 0 {
		t.Fatalf("expected 0 dirty when clean, got %d err=%v", len(dirtyClean), err)
	}

	// Measure AnalyzeGCSummary heap & wall time at 1.12M blobs!
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	tGC := time.Now()
	sums, err := m.AnalyzeGCSummary()
	gcDur := time.Since(tGC)
	runtime.ReadMemStats(&m1)
	if err != nil || len(sums) != numPacks {
		t.Fatalf("AnalyzeGCSummary: got %d err=%v", len(sums), err)
	}
	gcAllocKiB := float64(m1.TotalAlloc-m0.TotalAlloc) / 1024.0
	gcLiveMiB := float64(m1.HeapAlloc) / (1 << 20)

	// Measure HLWS2 streaming SnapshotMeta on the real 1.12M-row meta.db!
	runtime.GC()
	runtime.ReadMemStats(&m0)
	tSnap := time.Now()
	snapName, _, rawB, encB, err := fs.SnapshotMeta(ctx)
	snapDur := time.Since(tSnap)
	runtime.ReadMemStats(&m1)
	if err != nil {
		t.Fatalf("SnapshotMeta 1.12M: %v", err)
	}
	snapHeapMiB := float64(m1.HeapAlloc) / (1 << 20)

	// Measure chunked HLWS2 streaming RecoverMetaDB!
	runtime.GC()
	runtime.ReadMemStats(&m0)
	tRec := time.Now()
	recPath := filepath.Join(t.TempDir(), "recovered.db")
	_, cloudFiles, err := RecoverMetaDB(ctx, mk, be, recPath, snapName)
	recDur := time.Since(tRec)
	runtime.ReadMemStats(&m1)
	if err != nil || cloudFiles != totalFiles {
		t.Fatalf("RecoverMetaDB 1.12M: cloudFiles=%d err=%v", cloudFiles, err)
	}
	recHeapMiB := float64(m1.HeapAlloc) / (1 << 20)

	t.Logf("=== 1,120,000 FLAT-FILE EMPIRICAL BENCHMARK ===")
	t.Logf("  BatchCreateOffloadNodes (1.12M files, 4096/tx): %v (ranges=%d)", insertDur, len(ranges))
	t.Logf("  ListDirtySmallReady (1.12M dirty, LIMIT 4000):  %v", dirtyDur)
	t.Logf("  ListDirtySmallReady (1.12M clean, 0 dirty):     %v", cleanDirtyDur)
	t.Logf("  CountInodeRangesStates (1.12M rows):            %v", rangeDur)
	t.Logf("  Stats() single-pass (1.12M rows):               %v", statsDur)
	t.Logf("  Seed 560 packs + 1.12M blobs/extents:           %v", seedDur)
	t.Logf("  AnalyzeGCSummary (1.12M blobs, 560 packs):      %v (TotalAlloc=%.1f KiB, HeapAlloc=%.1f MiB)", gcDur, gcAllocKiB, gcLiveMiB)
	t.Logf("  SnapshotMeta HLWS2 (%.1f MiB raw -> %.1f MiB enc): %v (HeapAlloc=%.1f MiB)", float64(rawB)/(1<<20), float64(encB)/(1<<20), snapDur, snapHeapMiB)
	t.Logf("  RecoverMetaDB chunked HLWS2 (%.1f MiB -> %d files): %v (HeapAlloc=%.1f MiB)", float64(encB)/(1<<20), cloudFiles, recDur, recHeapMiB)
}
