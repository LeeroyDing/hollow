package vfs

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/zan/hollow/internal/crypto"
	"github.com/zan/hollow/internal/meta"
	"github.com/zan/hollow/internal/pack"
)

func TestGCDeadPackZeroBandwidthAndZeroDecryptRepack(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 2 * 1024 * 1024
	pcfg.TargetPackSize = 4 * 1024 * 1024
	pcfg.Quiescence = 0
	fs, backend := newTestFS(t, pcfg)

	// 1. Write a 6 MiB large file (occupies its own dead-reclaimable packs) + 40 x 64 KiB small files (1 pack).
	bigData, _ := crypto.RandomBytes(6 * 1024 * 1024)
	bigNode, _ := fs.CreateFile(1, "movie.mkv", 0o644)
	_, _ = fs.WriteAt(ctx, bigNode.Ino, bigData, 0)
	fs.CloseFile(bigNode.Ino)

	dir, _ := fs.Mkdir(1, "album", 0o755)
	thumbs := make([][]byte, 40)
	for i := 0; i < 40; i++ {
		thumbs[i], _ = crypto.RandomBytes(64 * 1024)
		n, _ := fs.CreateFile(dir.Ino, fmt.Sprintf("pic_%02d.jpg", i), 0o644)
		_, _ = fs.WriteAt(ctx, n.Ino, thumbs[i], 0)
		fs.CloseFile(n.Ino)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	// Take a snapshot "v1" BEFORE deleting!
	snap1, err := fs.Meta().CreateSnapshot("v1", "initial")
	if err != nil || snap1.FileCount != 41 {
		t.Fatalf("create snapshot failed: %+v err=%v", snap1, err)
	}

	// Delete movie.mkv + 30 of the 40 pics (leaving 10 pics = 25% live ratio).
	if err := fs.Unlink(1, "movie.mkv"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 30; i++ {
		if err := fs.Unlink(dir.Ino, fmt.Sprintf("pic_%02d.jpg", i)); err != nil {
			t.Fatal(err)
		}
	}

	// Verify virtual /.snapshots/v1/movie.mkv and pic_00.jpg are STILL readable (and read-only)!
	_, _, _ = fs.Evict("/")
	snapPic, err := fs.LookupPath("/.snapshots/v1/album/pic_00.jpg")
	if err != nil {
		t.Fatalf("lookup in /.snapshots/v1 failed: %v", err)
	}
	buf := make([]byte, len(thumbs[0]))
	if n, err := fs.ReadAt(ctx, snapPic.Ino, buf, 0); err != nil || n != len(thumbs[0]) || !bytes.Equal(buf, thumbs[0]) {
		t.Fatalf("read from /.snapshots/v1 failed n=%d err=%v", n, err)
	}
	if _, err := fs.WriteAt(ctx, snapPic.Ino, []byte("x"), 0); err != meta.ErrReadOnly {
		t.Fatalf("expected ErrReadOnly writing snapshot, got %v", err)
	}

	// While snapshot "v1" exists, GC dry-run MUST find 0 dead packs and 0 sparse packs!
	dryProtected, err := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: true, MinLiveRatio: 0.60})
	if err != nil {
		t.Fatal(err)
	}
	if dryProtected.DeadPacks != 0 || dryProtected.SparsePacks != 0 {
		t.Fatalf("snapshot should protect all packs, got %+v", dryProtected)
	}

	// Now delete snapshot "v1" -> movie.mkv packs become 0% DEAD, album pack becomes 25% SPARSE!
	if err := fs.Meta().DeleteSnapshot("v1"); err != nil {
		t.Fatal(err)
	}
	dry, err := fs.RunGC(ctx, GCOptions{DryRun: true, AllowRepack: true, MinLiveRatio: 0.60})
	if err != nil {
		t.Fatal(err)
	}
	if dry.DeadPacks < 2 || dry.SparsePacks != 1 {
		t.Fatalf("expected >=2 dead packs (movie.mkv) and 1 sparse pack (album), got %+v", dry)
	}

	// Gear-1 (dead-only) GC: MUST reclaim dead packs with ZERO GETs and ZERO pack PUTs!
	getsBefore := backend.Stats().GetRequests.Load()
	putsBefore := backend.Stats().PutRequests.Load()
	repDead, err := fs.RunGC(ctx, GCOptions{AllowRepack: false, Permanent: false})
	if err != nil {
		t.Fatal(err)
	}
	if repDead.DeadPacks < 2 || !repDead.SnapshotUploaded {
		t.Fatalf("expected dead packs reclaimed + snapshot uploaded, got %+v", repDead)
	}
	if backend.Stats().GetRequests.Load() != getsBefore {
		t.Fatalf("dead-only GC should do 0 GETs, did %d", backend.Stats().GetRequests.Load()-getsBefore)
	}
	// Only 1 PUT allowed: the mandatory metadata snapshot!
	if backend.Stats().PutRequests.Load()-putsBefore != 1 {
		t.Fatalf("dead-only GC should do only 1 PUT (metadata snapshot), did %d", backend.Stats().PutRequests.Load()-putsBefore)
	}

	// Gear-2 (full GC with zero-decrypt repack): compacts the 25%-live album pack into 1 tight pack!
	repCompact, err := fs.RunGC(ctx, GCOptions{AllowRepack: true, MinLiveRatio: 0.60, Permanent: true})
	if err != nil {
		t.Fatal(err)
	}
	if repCompact.SparsePacks != 1 || repCompact.NewPacks != 1 || repCompact.MovedBlobs != 10 || !repCompact.SnapshotUploaded {
		t.Fatalf("unexpected compact report: %+v", repCompact)
	}

	// Clear local cache completely and verify ALL 10 surviving pics read bit-exact from the newly compacted pack!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	for i := 30; i < 40; i++ {
		n, err := fs.Lookup(dir.Ino, fmt.Sprintf("pic_%02d.jpg", i))
		if err != nil {
			t.Fatalf("lookup surviving pic_%02d: %v", i, err)
		}
		got := make([]byte, len(thumbs[i]))
		if _, err := fs.ReadAt(ctx, n.Ino, got, 0); err != nil || !bytes.Equal(got, thumbs[i]) {
			t.Fatalf("surviving pic_%02d mismatch after zero-decrypt repack: err=%v", i, err)
		}
	}

	// Verify disaster recovery from the post-GC cloud snapshot ALSO reads surviving pics cleanly!
	recDir := t.TempDir()
	_, cloudFiles, err := RecoverMetaDB(ctx, fs.masterKey, backend, filepath.Join(recDir, "meta.db"), "")
	if err != nil || cloudFiles != 10 {
		t.Fatalf("post-GC recover expected 10 files, got %d err=%v", cloudFiles, err)
	}
}

func TestPurgeScrubsAcrossSnapshots(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	secretData, _ := crypto.RandomBytes(100 * 1024)
	keepData, _ := crypto.RandomBytes(100 * 1024)
	n1, _ := fs.CreateFile(1, "secret.txt", 0o644)
	_, _ = fs.WriteAt(ctx, n1.Ino, secretData, 0)
	fs.CloseFile(n1.Ino)
	n2, _ := fs.CreateFile(1, "keep.txt", 0o644)
	_, _ = fs.WriteAt(ctx, n2.Ino, keepData, 0)
	fs.CloseFile(n2.Ino)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	// Snapshot captures both files!
	if _, err := fs.Meta().CreateSnapshot("s1", ""); err != nil {
		t.Fatal(err)
	}

	// Purge secret.txt -> removes from BOTH active tree AND snapshot s1, repacks keep.txt, deletes old pack!
	removed, rep, err := fs.PurgePath(ctx, "/secret.txt", true)
	if err != nil {
		t.Fatal(err)
	}
	if removed < 2 || rep.NewPacks != 1 || rep.MovedBlobs != 1 {
		t.Fatalf("unexpected purge result: removed=%d rep=%+v", removed, rep)
	}
	if _, err := fs.LookupPath("/.snapshots/s1/secret.txt"); err != meta.ErrNotFound {
		t.Fatalf("secret.txt still visible in snapshot s1! err=%v", err)
	}
	// keep.txt MUST still be readable in both active tree and snapshot s1 after cache clear!
	_ = fs.Cache().ClearCleanCache()
	fs.ResetColdReadState()
	kn, err := fs.LookupPath("/.snapshots/s1/keep.txt")
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(keepData))
	if _, err := fs.ReadAt(ctx, kn.Ino, got, 0); err != nil || !bytes.Equal(got, keepData) {
		t.Fatalf("keep.txt corrupted after purge repack: err=%v", err)
	}
}

func TestOffloadHollowIgnoreAndRestore(t *testing.T) {
	ctx := context.Background()
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 0
	fs, _ := newTestFS(t, pcfg)

	work := t.TempDir()
	src := filepath.Join(work, "myproj")
	mnt := filepath.Join(work, "mnt")
	_ = os.MkdirAll(filepath.Join(src, "assets"), 0o755)
	_ = os.MkdirAll(filepath.Join(src, "target", "debug"), 0o755)
	_ = os.MkdirAll(filepath.Join(src, "node_modules", "pkg"), 0o755)
	_ = os.MkdirAll(mnt, 0o755)

	assetData, _ := crypto.RandomBytes(50 * 1024)
	_ = os.WriteFile(filepath.Join(src, "assets", "hero.png"), assetData, 0o644)
	_ = os.WriteFile(filepath.Join(src, "target", "debug", "huge.rlib"), bytes.Repeat([]byte{9}, 80*1024), 0o644)
	_ = os.WriteFile(filepath.Join(src, "node_modules", "pkg", "index.js"), []byte("module.exports={}"), 0o644)

	res, err := fs.OffloadLocalDirWithOptions(OffloadOptions{
		SrcDir:     src,
		MountPoint: mnt,
		Policy:     PolicyIgnoreLocal,
	})
	if err != nil {
		t.Fatal(err)
	}
	// With ignore-local policy, only assets/hero.png uploads; target/ and node_modules/ stay LOCAL_ONLY!
	if res.Files != 1 || res.LocalOnlyFiles != 2 {
		t.Fatalf("expected 1 uploadable + 2 local-only files, got %+v", res)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	st, _ := fs.Meta().Stats()
	if st.PackBytes > 60*1024 {
		t.Fatalf("ignored build artifacts leaked into cloud packs! packBytes=%d", st.PackBytes)
	}

	// Evict cloud file, then restore the whole folder back to a real local directory!
	_, _, _ = fs.Evict("/")
	restoredFiles, _, err := fs.RestoreLocalDir(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	if restoredFiles != 3 { // hero.png (from cloud) + 2 local-only files!
		t.Fatalf("expected 3 restored files, got %d", restoredFiles)
	}
	fi, err := os.Lstat(src)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
		t.Fatalf("expected real restored directory at %s, got mode %v err=%v", src, fi.Mode(), err)
	}
	got, err := os.ReadFile(filepath.Join(src, "assets", "hero.png"))
	if err != nil || !bytes.Equal(got, assetData) {
		t.Fatalf("restored hero.png mismatch err=%v", err)
	}
}
