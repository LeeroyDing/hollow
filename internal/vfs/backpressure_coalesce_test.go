package vfs

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// Regression test for Bug #1: applyStagingBackpressure previously queried ListDirtyReady(MaxInt64, 1)
// without filtering currently-open writers, causing an infinite self-deadlock on the very first write
// whenever IsLowDisk() was true or a single open writer exceeded stagingMaxBytes.
func TestBackpressureNoSelfDeadlockOnOpenWriterAndLowDisk(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x55
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = time.Hour
	pcfg.TinyQuiescence = time.Hour
	fs := New(DefaultConfig(), pcfg, mk, m, c, be)
	fs.Start(ctx)
	defer fs.Stop()

	// Subtest A: Open writer under IsLowDisk() must NEVER self-deadlock.
	c.SetMinFreeBytes(100 << 40)
	n1, err := fs.CreateFile(1, ".hollow_eval_tmp_0", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	wh1, err := fs.OpenWrite(ctx, n1.Ino)
	if err != nil {
		t.Fatal(err)
	}
	wctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("A"), 16*1024)
	if n, err := wh1.WriteAtContext(wctx, payload, 0); err != nil || n != len(payload) {
		t.Fatalf("open writer under IsLowDisk deadlocked or failed: n=%d err=%v", n, err)
	}
	if err := wh1.Sync(); err != nil {
		t.Fatalf("Sync failed: %v", err)
	}
	if err := wh1.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := fs.Rename(1, ".hollow_eval_tmp_0", 1, ".hollow_eval_blob_0"); err != nil {
		t.Fatalf("Rename failed: %v", err)
	}
	if err := fs.Unlink(1, ".hollow_eval_blob_0"); err != nil {
		t.Fatalf("Unlink failed: %v", err)
	}

	// Subtest B: Single giant open writer exceeding tight StagingMaxBytes must NEVER self-deadlock.
	c.SetMinFreeBytes(0)
	c.SetStagingMaxBytes(128 * 1024) // 128 KiB cap
	n2, err := fs.CreateFile(1, "giant_open.bin", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	wh2, err := fs.OpenWrite(ctx, n2.Ino)
	if err != nil {
		t.Fatal(err)
	}
	chunk := bytes.Repeat([]byte("G"), 64*1024)
	wctx2, cancel2 := context.WithTimeout(ctx, 2*time.Second)
	defer cancel2()
	for i := 0; i < 16; i++ { // 1 MiB = 8x staging cap on 1 open file
		if _, err := wh2.WriteAtContext(wctx2, chunk, int64(i*len(chunk))); err != nil {
			t.Fatalf("giant single open writer blocked at chunk %d: %v", i, err)
		}
	}
	if err := wh2.Close(); err != nil {
		t.Fatal(err)
	}
}

// Regression test for Bug #3: FastCDC multi-extent files packed inside mixed 32 MiB backup packs
// must coalesce their contiguous extents into 1 file-scoped Range GET (1.0x RA, 0 unrelated files,
// 0 DRAM wipeout) instead of serial per-chunk GETs followed by downloading the entire mixed pack.
func TestFastCDCMixedPackCoalescingAndNoDRAMPollution(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	var mk [32]byte
	mk[0] = 0x77
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	objStore, err := hsync.NewBackendObjectStore(be)
	if err != nil {
		t.Fatal(err)
	}

	// Build ONE mixed pack containing:
	// - 120 unrelated 32 KiB blobs (~3.8 MiB)
	// - ONE 1.5 MiB FastCDC-style multi-extent file (16 contiguous 96 KiB extents, non-framed!)
	var packBuf bytes.Buffer
	blobs := make(map[string]hsync.BlobRecord)
	var entries []hsync.BackupEntry
	const packID = "p_mixed_fastcdc"

	addBlob := func(raw []byte) hsync.BlobRecord {
		h := crypto.HashBytes(raw)
		hHex := crypto.HashHex(h)
		enc, flags, err := crypto.EncryptBlobWithMode(mk, h, raw, crypto.CompressionOff)
		if err != nil {
			t.Fatal(err)
		}
		off := int64(packBuf.Len())
		packBuf.Write(enc)
		br := hsync.BlobRecord{
			Hash:       hHex,
			PackID:     packID,
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		}
		return br
	}

	for i := 0; i < 60; i++ {
		d, _ := crypto.RandomBytes(32 * 1024)
		br := addBlob(d)
		blobs[br.Hash] = br
		entries = append(entries, hsync.BackupEntry{
			RelPath: fmt.Sprintf("u_%03d.bin", i), Kind: meta.KindFile, Mode: 0o600,
			Size: int64(len(d)), MtimeNS: time.Now().UnixNano(), ContentHash: br.Hash,
			Extents: []hsync.ExtentRef{{FileOffset: 0, Length: int64(len(d)), BlobHash: br.Hash}},
		})
	}

	bigData, _ := crypto.RandomBytes(1536 * 1024) // 1.5 MiB = 16 x 96 KiB contiguous extents
	var bigExts []hsync.ExtentRef
	for off := 0; off < len(bigData); off += 96 * 1024 {
		chunk := bigData[off : off+96*1024]
		br := addBlob(chunk)
		blobs[br.Hash] = br
		bigExts = append(bigExts, hsync.ExtentRef{FileOffset: int64(off), Length: int64(len(chunk)), BlobHash: br.Hash})
	}
	entries = append(entries, hsync.BackupEntry{
		RelPath: "m_target.bin", Kind: meta.KindFile, Mode: 0o600,
		Size: int64(len(bigData)), MtimeNS: time.Now().UnixNano(), ContentHash: crypto.HashHex(crypto.HashBytes(bigData)),
		Extents: bigExts,
	})

	for i := 60; i < 120; i++ {
		d, _ := crypto.RandomBytes(32 * 1024)
		br := addBlob(d)
		blobs[br.Hash] = br
		entries = append(entries, hsync.BackupEntry{
			RelPath: fmt.Sprintf("u_%03d.bin", i), Kind: meta.KindFile, Mode: 0o600,
			Size: int64(len(d)), MtimeNS: time.Now().UnixNano(), ContentHash: br.Hash,
			Extents: []hsync.ExtentRef{{FileOffset: 0, Length: int64(len(d)), BlobHash: br.Hash}},
		})
	}

	rid, err := be.PutPack(ctx, packID, packBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	for k, br := range blobs {
		br.RemoteID = rid
		blobs[k] = br
	}

	snap := &hsync.BackupSnapshot{
		ID:           "mixed-20261219-001",
		FolderID:     "mixed",
		RemotePrefix: "/backups/mixed",
		DeviceID:     "dev-test",
		Policy:       "mirror",
		CreatedNS:    time.Now().UnixNano(),
		TreeHash:     "tree-mixed",
		FileCount:    len(entries),
		Entries:      entries,
		Blobs:        blobs,
	}
	if _, err := hsync.PutBackupSnapshot(ctx, objStore, mk, snap); err != nil {
		t.Fatal(err)
	}

	// Zero-reupload import into a Cloud Drive meta.db.
	cloudData := filepath.Join(dir, "cloud-drive")
	m, err := meta.Open(filepath.Join(cloudData, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if _, err := ImportBackupSnapshot(ctx, mk, be, m, ImportBackupOptions{SnapshotID: "latest", DestPath: "/"}); err != nil {
		t.Fatal(err)
	}

	c, err := cache.New(filepath.Join(cloudData, "staging"), filepath.Join(cloudData, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(16 << 20) // larger than 8 MiB pack -> previously would trigger fetchWholePack!
	c.SetMinFreeBytes(0)
	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)

	node, err := fs.LookupPath("/m_target.bin")
	if err != nil {
		t.Fatal(err)
	}
	exts, err := m.GetExtents(node.Ino)
	if err != nil || len(exts) < 6 {
		t.Fatalf("expected FastCDC multi-extent file (>=6 extents), got %d err=%v", len(exts), err)
	}

	// Simulate Linux FUSE3 128 KiB sequential reads across the entire 1.5 MiB FastCDC file.
	gets0 := be.Stats().GetRequests.Load()
	bytes0 := be.Stats().GetBytes.Load()
	whole0 := fs.Metrics.WholePackFetches.Load()

	got := make([]byte, len(bigData))
	for off := 0; off < len(bigData); off += 128 * 1024 {
		end := min(off+128*1024, len(bigData))
		n, err := fs.ReadAt(ctx, node.Ino, got[off:end], int64(off))
		if err != nil || n != end-off {
			t.Fatalf("ReadAt(%d): n=%d err=%v", off, n, err)
		}
	}
	fs.WaitPrefetch()

	if !bytes.Equal(got, bigData) {
		t.Fatalf("m_target.bin content mismatch!")
	}
	gets := be.Stats().GetRequests.Load() - gets0
	dlBytes := be.Stats().GetBytes.Load() - bytes0
	wholeFetches := fs.Metrics.WholePackFetches.Load() - whole0
	t.Logf("1.5 MiB FastCDC file (%d extents) in ~5.3 MiB mixed pack: gets=%d downloaded=%.2fMiB wholePackFetches=%d",
		len(exts), gets, float64(dlBytes)/(1<<20), wholeFetches)

	if gets > 2 {
		t.Fatalf("expected <= 2 coalesced Range GETs for 1.5 MiB FastCDC file, got %d", gets)
	}
	if wholeFetches != 0 {
		t.Fatalf("mixed pack must NOT trigger WholePackFetches (got %d)", wholeFetches)
	}
	if dlBytes > 2*1024*1024 {
		t.Fatalf("downloaded %.2f MiB for 1.5 MiB file (pulled unrelated mixed-pack neighbors!)", float64(dlBytes)/(1<<20))
	}

	// Re-reading the same file must hit local SSD/DRAM cache with 0 cloud GETs!
	getsHot0 := be.Stats().GetRequests.Load()
	got2 := make([]byte, len(bigData))
	for off := 0; off < len(bigData); off += 128 * 1024 {
		end := min(off+128*1024, len(bigData))
		n, err := fs.ReadAt(ctx, node.Ino, got2[off:end], int64(off))
		if err != nil || n != end-off {
			t.Fatalf("Hot ReadAt(%d): n=%d err=%v", off, n, err)
		}
	}
	if hotGets := be.Stats().GetRequests.Load() - getsHot0; hotGets != 0 {
		t.Fatalf("expected 0 cloud GETs on hot re-read of 1.5 MiB FastCDC file, got %d", hotGets)
	}

	// Random small point read (16 KiB) inside the file after cache eviction must NOT over-fetch!
	_ = c.ClearCleanCache()
	fs.ResetColdReadState()
	bytesRand0 := be.Stats().GetBytes.Load()
	smallBuf := make([]byte, 16*1024)
	if n, err := fs.ReadAt(ctx, node.Ino, smallBuf, 700*1024); err != nil || n != len(smallBuf) {
		t.Fatalf("random 16 KiB read failed: n=%d err=%v", n, err)
	}
	if !bytes.Equal(smallBuf, bigData[700*1024:700*1024+16*1024]) {
		t.Fatalf("random 16 KiB read content mismatch")
	}
	if randDL := be.Stats().GetBytes.Load() - bytesRand0; randDL > 600*1024 {
		t.Fatalf("random 16 KiB point read over-fetched %.1f KiB (want <= 600 KiB)", float64(randDL)/1024)
	}
}

// Regression test for POSIX hard-link immutable atomic publish (create tmp#1 -> write -> fsync ->
// link(tmp#1, final) -> EEXIST on duplicate -> unlink(tmp#1) -> FlushAll -> evict -> cold read)
// plus RenameEx(noReplace=true).
func TestHardLinkAtomicPublishAndRenameNoReplace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()

	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetMinFreeBytes(0)
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x33
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs := New(DefaultConfig(), pcfg, mk, m, c, be)

	tenant, err := fs.Mkdir(1, "tenant", 0o700)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Write payload into tmp#1, fsync, close, hard-link to final hash, unlink tmp#1!
	payload, _ := crypto.RandomBytes(32 * 1024)
	tmpNode, err := fs.CreateFile(tenant.Ino, "deadbeef#1", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	wh, err := fs.OpenWrite(ctx, tmpNode.Ino)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wh.WriteAtContext(ctx, payload, 0); err != nil {
		t.Fatal(err)
	}
	if err := wh.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}

	linked, err := fs.Link(tenant.Ino, "deadbeef", tmpNode.Ino)
	if err != nil {
		t.Fatalf("Link(tmp -> final): %v", err)
	}
	if linked.Ino != tmpNode.Ino || linked.Nlink != 2 {
		t.Fatalf("unexpected linked inode: ino=%d want %d, nlink=%d want 2", linked.Ino, tmpNode.Ino, linked.Nlink)
	}

	// Unlinking tmp#1 MUST preserve inode + staging file because "deadbeef" still links to it!
	if err := fs.Unlink(tenant.Ino, "deadbeef#1"); err != nil {
		t.Fatalf("Unlink(tmp#1): %v", err)
	}
	if _, err := fs.Lookup(tenant.Ino, "deadbeef#1"); err != meta.ErrNotFound {
		t.Fatalf("expected ErrNotFound for unlinked tmp#1, got %v", err)
	}
	finalNode, err := fs.Lookup(tenant.Ino, "deadbeef")
	if err != nil || finalNode.Ino != tmpNode.Ino {
		t.Fatalf("final hardlink vanished after unlinking tmp#1: node=%+v err=%v", finalNode, err)
	}

	// 2. Duplicate publish via Link MUST fail atomically with ErrExists without overwriting!
	dupTmp, err := fs.CreateFile(tenant.Ino, "deadbeef#2", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	wh2, _ := fs.OpenWrite(ctx, dupTmp.Ino)
	_, _ = wh2.WriteAtContext(ctx, []byte("different"), 0)
	_ = wh2.Close()
	if _, err := fs.Link(tenant.Ino, "deadbeef", dupTmp.Ino); err != meta.ErrExists {
		t.Fatalf("expected ErrExists on duplicate hard-link, got %v", err)
	}
	// Cleaning up duplicate tmp#2 (nlink==1 -> 0) deletes its staging without touching "deadbeef".
	if err := fs.Unlink(tenant.Ino, "deadbeef#2"); err != nil {
		t.Fatalf("Unlink(deadbeef#2): %v", err)
	}

	// 3. RenameEx(noReplace=true) must return ErrExists when destination exists.
	other, err := fs.CreateFile(tenant.Ino, "other.bin", 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.RenameEx(tenant.Ino, "other.bin", tenant.Ino, "deadbeef", true); err != meta.ErrExists {
		t.Fatalf("expected ErrExists on RenameEx(noReplace=true), got %v", err)
	}
	_ = fs.Unlink(tenant.Ino, "other.bin")
	_ = other

	// 4. Flush to cloud, evict local cache completely, and verify bit-exact cloud readback!
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("FlushAll: %v", err)
	}
	if _, _, err := fs.Evict("/"); err != nil {
		t.Fatalf("Evict: %v", err)
	}
	got := make([]byte, len(payload))
	if n, err := fs.ReadAt(ctx, finalNode.Ino, got, 0); err != nil || n != len(payload) || !bytes.Equal(got, payload) {
		t.Fatalf("cloud readback after hardlink atomic publish failed: n=%d err=%v match=%v", n, err, bytes.Equal(got, payload))
	}
}

// Regression test for v0.4.1 production findings on 13-15 MiB FastCDC files inside mixed packs:
//   - Subtest A: Cached head prefix (512 KiB) + miss at off=512 KiB must NOT fall into 32 serial RTTs.
//   - Subtest B: 8 KiB unbuffered streaming reads (HTTP streaming) must coalesce into <= 8 Range GETs.
//   - Subtest C: A single cached extent inside an uncached run must not shatter collectFilePackRun.
//   - Subtest D: Adaptive fileRunCacheMaxBytes admits 14 MiB assets into a 512 MiB SSD cache.
func TestFastCDCPartiallyCachedHeadAnd8KiBStreamingNoRTTStorm(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	m, err := meta.Open(filepath.Join(dir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 512<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(128 << 20)
	// High-RTT localdir backend (25ms > highRTTThresholdNS) so isHighRTT() == true.
	be, err := store.NewLocalDir(filepath.Join(dir, "cloud"), 25*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x51

	// Build one 32 MiB mixed pack: 18 MiB of unrelated blobs + 14 MiB target file (112 x 128 KiB extents).
	const chunkSz = 128 * 1024
	const targetChunks = 112 // 14 MiB (< 50% of 32 MiB mixed pack -> fileOwnsPackMajority == false!)
	const otherChunks = 144  // 18 MiB unrelated filler

	var packBuf bytes.Buffer
	var allBlobs []meta.Blob
	var targetExts []meta.Extent
	targetPlain := make([]byte, targetChunks*chunkSz)

	appendChunk := func(raw []byte) meta.Blob {
		h := crypto.HashBytes(raw)
		hHex := crypto.HashHex(h)
		enc, flags, err := crypto.EncryptBlobWithMode(mk, h, raw, crypto.CompressionOff)
		if err != nil {
			t.Fatal(err)
		}
		off := int64(packBuf.Len())
		packBuf.Write(enc)
		b := meta.Blob{
			Hash:       hHex,
			PackID:     "p_mixed_v041",
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		}
		allBlobs = append(allBlobs, b)
		return b
	}

	for i := 0; i < otherChunks; i++ {
		raw, _ := crypto.RandomBytes(chunkSz)
		appendChunk(raw)
	}
	for i := 0; i < targetChunks; i++ {
		raw, _ := crypto.RandomBytes(chunkSz)
		copy(targetPlain[i*chunkSz:], raw)
		b := appendChunk(raw)
		targetExts = append(targetExts, meta.Extent{
			FileOffset: int64(i * chunkSz),
			Length:     chunkSz,
			BlobHash:   b.Hash,
		})
	}

	rid, err := be.PutPack(ctx, "p_mixed_v041", packBuf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	pk := meta.Pack{
		PackID:    "p_mixed_v041",
		RemoteID:  rid,
		Size:      int64(packBuf.Len()),
		BlobCount: len(allBlobs),
		CreatedNS: time.Now().UnixNano(),
	}
	if _, _, err := m.BatchImportCloudNodes([]meta.Pack{pk}, allBlobs, []meta.ImportedNodeSpec{{
		ParentIno: 1,
		Name:      "asset_14m.bin",
		Kind:      meta.KindFile,
		Mode:      0o644,
		Size:      int64(len(targetPlain)),
		MtimeNS:   time.Now().UnixNano(),
		Extents:   targetExts,
	}}, true); err != nil {
		t.Fatal(err)
	}

	fs := New(DefaultConfig(), pack.DefaultConfig(), mk, m, c, be)
	fs.recordBackendRTT(100 * time.Millisecond)
	node, err := m.Lookup(1, "asset_14m.bin")
	if err != nil {
		t.Fatal(err)
	}
	exts, err := m.GetExtents(node.Ino)
	if err != nil {
		t.Fatal(err)
	}

	// Subtest A: Head 0..512 KiB already cached -> first FUSE Read arrives at off=512 KiB!
	for i := 0; i < 4; i++ {
		if err := c.PutBlobWithKind(targetExts[i].BlobHash, targetPlain[i*chunkSz:(i+1)*chunkSz], cache.KindNormal); err != nil {
			t.Fatal(err)
		}
	}
	fs.ResetColdReadState()
	gets0 := be.Stats().GetRequests.Load()
	whole0 := fs.Metrics.WholePackFetches.Load()
	buf128 := make([]byte, 128*1024)
	for off := int64(512 * 1024); off < int64(len(targetPlain)); off += 128 * 1024 {
		n, err := fs.ReadAt(ctx, node.Ino, buf128, off)
		if err != nil || n != 128*1024 || !bytes.Equal(buf128, targetPlain[off:off+128*1024]) {
			t.Fatalf("Subtest A ReadAt(off=%d) failed: n=%d err=%v", off, n, err)
		}
	}
	fs.WaitPrefetch()
	getsA := be.Stats().GetRequests.Load() - gets0
	if getsA > 7 {
		t.Fatalf("Subtest A (cached 512 KiB head -> 14 MiB read) took %d GETs (want <= 7, not 32+ serial RTTs!)", getsA)
	}
	if wp := fs.Metrics.WholePackFetches.Load() - whole0; wp != 0 {
		t.Fatalf("Subtest A triggered %d whole-pack fetches on a mixed pack", wp)
	}
	// Subtest D: 14 MiB asset on 512 MiB SSD cache (limit=16 MiB) must be admitted into SSD!
	if ssdB := c.Stats().SSDBytes; ssdB < 8<<20 {
		t.Fatalf("Subtest D expected 14 MiB asset extents admitted into 512 MiB SSD cache, got SSDBytes=%.2f MiB", float64(ssdB)/(1<<20))
	}
	t.Logf("Subtest A+D PASS: 14 MiB after cached 512 KiB head -> %d GETs, SSDBytes=%.1f MiB", getsA, float64(c.Stats().SSDBytes)/(1<<20))

	// Subtest B: 8 KiB unbuffered sequential streaming (simulating Rust tokio ReaderStream).
	_, _, _ = fs.Evict("/")
	// Clear SSD cache completely so all 112 extents are genuinely cold.
	for _, ex := range targetExts {
		c.EvictBlob(ex.BlobHash)
	}
	fs.ResetColdReadState()
	gets0 = be.Stats().GetRequests.Load()
	buf8 := make([]byte, 8*1024)
	for off := int64(0); off < int64(len(targetPlain)); off += 8 * 1024 {
		n, err := fs.ReadAt(ctx, node.Ino, buf8, off)
		if err != nil || n != 8*1024 || !bytes.Equal(buf8, targetPlain[off:off+8*1024]) {
			t.Fatalf("Subtest B 8KiB ReadAt(off=%d) failed: n=%d err=%v", off, n, err)
		}
	}
	fs.WaitPrefetch()
	getsB := be.Stats().GetRequests.Load() - gets0
	if getsB > 8 {
		t.Fatalf("Subtest B (8 KiB sequential stream of 14 MiB FastCDC file) took %d GETs (want <= 8)", getsB)
	}
	t.Logf("Subtest B PASS: 8 KiB unbuffered stream of 14 MiB -> %d GETs", getsB)

	// Subtest C: One cached 128 KiB extent in the middle of an uncached run must not shatter collectFilePackRun!
	for _, ex := range targetExts {
		c.EvictBlob(ex.BlobHash)
	}
	if err := c.PutBlobWithKind(targetExts[10].BlobHash, targetPlain[10*chunkSz:11*chunkSz], cache.KindNormal); err != nil {
		t.Fatal(err)
	}
	run, _, _, _ := fs.collectFilePackRun(exts, 9, 0, 2*1024*1024)
	if len(run) < 10 {
		t.Fatalf("Subtest C expected collectFilePackRun to bridge 1 cached 128 KiB extent (len>=10), got len=%d", len(run))
	}
	t.Logf("Subtest C PASS: collectFilePackRun bridged cached extent #10 -> coalesced %d extents", len(run))
}

// Regression test for v0.4.1 GC fix: RunGC and hollow status must NOT download backup snapshots
// when there are 0 eligible packs (or when SkipBackupScan is set on status dry-run), while still
// lazily loading and enforcing backup snapshot protection before deleting any real dead pack.
func TestGCLazyBackupScanZeroCloudGetsWhenHealthy(t *testing.T) {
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
	mk[0] = 0x61
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0
	fs := New(DefaultConfig(), pcfg, mk, m, c, be)

	// Upload one cloud file and also write a BackupSnapshot referencing its blob hash.
	data := bytes.Repeat([]byte("backup-protected-blob-"), 200)
	n, err := fs.CreateFile(1, "protected.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, n.Ino, data, 0); err != nil {
		t.Fatal(err)
	}
	fs.CloseFile(n.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	exts, err := m.GetExtents(n.Ino)
	if err != nil || len(exts) != 1 {
		t.Fatalf("GetExtents: %v len=%d", err, len(exts))
	}
	b := exts[0].Blob
	snap := &hsync.BackupSnapshot{
		Version:      1,
		ID:           "bsnap-v041-test",
		FolderID:     "srv-blobs",
		RemotePrefix: "/backups/srv-blobs",
		CreatedNS:    time.Now().UnixNano(),
		Blobs: map[string]hsync.BlobRecord{
			b.Hash: {
				Hash:       b.Hash,
				PackID:     b.PackID,
				RemoteID:   b.RemoteID,
				PackOffset: b.PackOffset,
				EncLen:     b.EncLen,
				RawLen:     b.RawLen,
				Flags:      b.Flags,
			},
		},
		Entries: []hsync.BackupEntry{{
			RelPath: "protected.bin",
			Kind:    meta.KindFile,
			Mode:    0o644,
			Size:    int64(len(data)),
			Extents: []hsync.ExtentRef{{
				FileOffset: 0,
				Length:     int64(len(data)),
				BlobHash:   b.Hash,
			}},
		}},
	}
	syncStore, err := hsync.NewBackendObjectStore(be)
	if err != nil {
		t.Fatalf("NewBackendObjectStore: %v", err)
	}
	if _, err := hsync.PutBackupSnapshot(ctx, syncStore, mk, snap); err != nil {
		t.Fatalf("PutBackupSnapshot: %v", err)
	}

	// 1. Gear-1 dead-pack-only Auto-GC on healthy vault (0 dead packs) MUST do 0 cloud GETs!
	gets0 := be.Stats().GetRequests.Load()
	rep1, err := fs.RunGC(ctx, GCOptions{DryRun: false, AllowRepack: false, MinLiveRatio: 0.60, GracePeriod: 0, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("Gear-1 healthy RunGC: %v", err)
	}
	if got := be.Stats().GetRequests.Load() - gets0; got != 0 {
		t.Fatalf("expected 0 cloud GETs on healthy Gear-1 Auto-GC, got %d", got)
	}
	if rep1.DeadPacks != 0 {
		t.Fatalf("expected 0 dead packs, got %d", rep1.DeadPacks)
	}

	// 2. hollow status dry-run (DryRun: true, SkipBackupScan: true, AllowRepack: true) MUST do 0 cloud GETs even with tiny pack!
	gets0 = be.Stats().GetRequests.Load()
	if _, err := fs.RunGC(ctx, GCOptions{DryRun: true, SkipBackupScan: true, AllowRepack: true, MinLiveRatio: 0.60, MinPackSize: 4 << 20}); err != nil {
		t.Fatalf("status dry-run RunGC: %v", err)
	}
	if got := be.Stats().GetRequests.Load() - gets0; got != 0 {
		t.Fatalf("expected 0 cloud GETs on status DryRun+SkipBackupScan, got %d", got)
	}

	// 3. Delete the cloud file (making its pack 0%-live): real GC MUST lazily scan backup snapshots and PROTECT the pack!
	if err := fs.Unlink(1, "protected.bin"); err != nil {
		t.Fatal(err)
	}
	gets0 = be.Stats().GetRequests.Load()
	rep3, err := fs.RunGC(ctx, GCOptions{DryRun: false, AllowRepack: false, GracePeriod: 0, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("real GC on backup-pinned dead pack: %v", err)
	}
	if got := be.Stats().GetRequests.Load() - gets0; got == 0 {
		t.Fatalf("expected real GC with dead pack to lazily fetch backup snapshot pins (>0 GETs), got 0")
	}
	if rep3.DeadPacks != 0 || rep3.SkippedGrace != 1 {
		t.Fatalf("expected backup-pinned pack to be protected (DeadPacks=0, SkippedGrace=1), got %+v", rep3)
	}
}
