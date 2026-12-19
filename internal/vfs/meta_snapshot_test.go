package vfs

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// dbSnapshotDump captures all durable logical tables of a meta.db for strict Oracle equivalence checks.
type dbSnapshotDump struct {
	Inodes      []string
	Dents       []string
	Packs       []string
	Blobs       []string
	Extents     []string
	Snapshots   []string
	SnapInodes  []string
	SnapDents   []string
	SnapExtents []string
	Offloads    []string
	SyncKV      []string
	UserKV      []string
}

func dumpDurableDB(t *testing.T, dbPath string) dbSnapshotDump {
	t.Helper()
	db, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=query_only(ON)&_pragma=busy_timeout(10000)", dbPath))
	if err != nil {
		t.Fatalf("open dump db %s: %v", dbPath, err)
	}
	defer db.Close()

	queryAll := func(q string) []string {
		rows, err := db.Query(q)
		if err != nil {
			t.Fatalf("dump query %q: %v", q, err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		var out []string
		for rows.Next() {
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatalf("scan %q: %v", q, err)
			}
			parts := make([]string, len(cols))
			for i, v := range vals {
				switch tv := v.(type) {
				case []byte:
					parts[i] = string(tv)
				default:
					parts[i] = fmt.Sprintf("%v", tv)
				}
			}
			out = append(out, strings.Join(parts, "|"))
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows %q: %v", q, err)
		}
		return out
	}

	// Normalize StateCachedClean (1) -> StateCloudOnly (2) for files since RecoverMetaDB resets cache residency.
	// Directory (kind=2) mtime_ns/ctime_ns may advance locally when uncommitted transient files are created/unlinked
	// inside a dir without emitting oplog noise; every file & symlink mtime_ns/ctime_ns is checked strictly.
	return dbSnapshotDump{
		Inodes: queryAll(`
			SELECT ino, kind, mode, size,
			       CASE WHEN kind = 2 THEN 0 ELSE mtime_ns END,
			       CASE WHEN kind = 2 THEN 0 ELSE ctime_ns END,
			       CASE WHEN kind = 1 AND state = 1 THEN 2 ELSE state END,
			       pinned, evict_on_sync, target, local_path, dirty_gen, closed_at_ns,
			       obj_id, merged_objs, head_rev, base_rev, conflict_rev, conflict_kind
			FROM inodes ORDER BY ino`),
		Dents:       queryAll(`SELECT parent_ino, name, child_ino FROM dents ORDER BY parent_ino, name`),
		Packs:       queryAll(`SELECT pack_id, remote_id, size, blob_count, created_ns FROM packs ORDER BY pack_id`),
		Blobs:       queryAll(`SELECT hash, pack_id, pack_offset, enc_len, raw_len, flags FROM blobs ORDER BY hash`),
		Extents:     queryAll(`SELECT ino, file_offset, length, blob_hash FROM extents ORDER BY ino, file_offset`),
		Snapshots:   queryAll(`SELECT snap_id, name, created_ns, note FROM snapshots ORDER BY snap_id`),
		SnapInodes: queryAll(`
			SELECT snap_id, ino, kind, mode, size,
			       CASE WHEN kind = 2 THEN 0 ELSE mtime_ns END,
			       CASE WHEN kind = 2 THEN 0 ELSE ctime_ns END,
			       target
			FROM snap_inodes ORDER BY snap_id, ino`),
		SnapDents:   queryAll(`SELECT snap_id, parent_ino, name, child_ino FROM snap_dents ORDER BY snap_id, parent_ino, name`),
		SnapExtents: queryAll(`SELECT snap_id, ino, file_offset, length, blob_hash FROM snap_extents ORDER BY snap_id, ino, file_offset`),
		Offloads:    queryAll(`SELECT orig_path, vault_path, root_ino, policy, evict_on_sync, created_ns FROM offloads ORDER BY orig_path`),
		SyncKV:      queryAll(`SELECT key, hex(value) FROM sync_kv ORDER BY key`),
		UserKV:      queryAll(`SELECT key, value FROM kv WHERE key NOT LIKE 'snap_%' ORDER BY key`),
	}
}

func assertDBEquivalent(t *testing.T, label string, liveDBPath, recoveredDBPath string) {
	t.Helper()
	want := dumpDurableDB(t, liveDBPath)
	got := dumpDurableDB(t, recoveredDBPath)

	check := func(name string, w, g []string) {
		if !reflect.DeepEqual(w, g) {
			t.Errorf("[%s] table %s mismatch: want %d rows, got %d rows", label, name, len(w), len(g))
			limit := len(w)
			if len(g) > limit {
				limit = len(g)
			}
			shown := 0
			for i := 0; i < limit && shown < 10; i++ {
				var ws, gs string
				if i < len(w) {
					ws = w[i]
				}
				if i < len(g) {
					gs = g[i]
				}
				if ws != gs {
					t.Errorf("  row[%d] want=%q got=%q", i, ws, gs)
					shown++
				}
			}
		}
	}
	check("inodes", want.Inodes, got.Inodes)
	check("dents", want.Dents, got.Dents)
	check("packs", want.Packs, got.Packs)
	check("blobs", want.Blobs, got.Blobs)
	check("extents", want.Extents, got.Extents)
	check("snapshots", want.Snapshots, got.Snapshots)
	check("snap_inodes", want.SnapInodes, got.SnapInodes)
	check("snap_dents", want.SnapDents, got.SnapDents)
	check("snap_extents", want.SnapExtents, got.SnapExtents)
	check("offloads", want.Offloads, got.Offloads)
	check("sync_kv", want.SyncKV, got.SyncKV)
	check("kv", want.UserKV, got.UserKV)
	if t.Failed() {
		t.FailNow()
	}
}

func newTestIncrementalFS(t *testing.T, be store.Backend, cfgMut func(*Config)) (*FS, *meta.Store, string, [32]byte) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "meta.db")
	m, err := meta.Open(dbPath)
	if err != nil {
		t.Fatalf("meta.Open: %v", err)
	}
	c, err := cache.New(filepath.Join(dir, "staging"), filepath.Join(dir, "cache"), 64<<20)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	var mk [32]byte
	mk[0] = 0x5A
	mk[31] = 0xA5
	cfg := DefaultConfig()
	cfg.AutoSnapshot = true
	cfg.AutoSnapshotMinInterval = 0
	if cfgMut != nil {
		cfgMut(&cfg)
	}
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 256 * 1024
	pcfg.ChunkSize = 64 * 1024
	pcfg.Quiescence = 0
	fs := New(cfg, pcfg, mk, m, c, be)
	t.Cleanup(func() {
		_ = m.Close()
	})
	return fs, m, dbPath, mk
}

func writeAndFlushFile(t *testing.T, ctx context.Context, fs *FS, parentIno int64, name string, data []byte) int64 {
	t.Helper()
	n, err := fs.CreateFile(parentIno, name, 0o644)
	if err != nil {
		t.Fatalf("CreateFile(%s): %v", name, err)
	}
	if len(data) > 0 {
		if _, err := fs.WriteAt(ctx, n.Ino, data, 0); err != nil {
			t.Fatalf("WriteAt(%s): %v", name, err)
		}
	}
	return n.Ino
}

func readWholeFile(t *testing.T, ctx context.Context, fs *FS, relPath string) []byte {
	t.Helper()
	n, err := fs.meta.LookupPath(relPath)
	if err != nil {
		t.Fatalf("LookupPath(%s): %v", relPath, err)
	}
	if n.Size == 0 {
		return nil
	}
	buf := make([]byte, n.Size)
	got, err := fs.ReadAt(ctx, n.Ino, buf, 0)
	if err != nil && err != io.EOF {
		t.Fatalf("ReadAt(%s): %v", relPath, err)
	}
	return buf[:got]
}

func TestIncrementalSnapshotBasePlusDeltasEndToEnd(t *testing.T) {
	ctx := context.Background()
	be, err := store.NewLocalDir(filepath.Join(t.TempDir(), "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	fs, m, dbPath, mk := newTestIncrementalFS(t, be, nil)

	// 1. Initial seed + first base snapshot.
	seedData := bytes.Repeat([]byte("hello-base-"), 300)
	seedIno := writeAndFlushFile(t, ctx, fs, 1, "seed.bin", seedData)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}

	res0, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("first SnapshotMetaIncremental: %v", err)
	}
	if res0.Kind != "base" {
		t.Fatalf("expected initial kind=base, got %+v", res0)
	}

	// No-op when nothing changed.
	noopRes, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("noop SnapshotMetaIncremental: %v", err)
	}
	if noopRes.Kind != "noop" {
		t.Fatalf("expected kind=noop, got %+v", noopRes)
	}

	// 2. jush-backend atomic publish pattern: Create("<hash>#1") -> Write -> Link("<hash>") -> Unlink("<hash>#1").
	// Before Flush, ZERO oplog rows must be recorded for transient temp file churn!
	blobData := bytes.Repeat([]byte("blob-payload-xyz-"), 200)
	tmpNode, err := fs.CreateFile(1, "deadbeef#1", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, tmpNode.Ino, blobData, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Link(1, "deadbeef", tmpNode.Ino); err != nil {
		t.Fatal(err)
	}
	if err := fs.Unlink(1, "deadbeef#1"); err != nil {
		t.Fatal(err)
	}
	stBeforeFlush, err := m.SnapshotState()
	if err != nil {
		t.Fatal(err)
	}
	if stBeforeFlush.PendingCount != 0 {
		t.Fatalf("expected 0 oplog rows for transient create+link+unlink before CommitPack, got %d", stBeforeFlush.PendingCount)
	}

	// Flush -> CommitPack emits exactly 1 compact oplog entry.
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	res1, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("delta 1: %v", err)
	}
	if res1.Kind != "delta" || res1.OpCount != 1 || res1.FromSeq != res0.ToSeq+1 {
		t.Fatalf("unexpected delta 1: %+v", res1)
	}

	// 3. Delta 2: dirs, symlinks, hardlinks, unlink keeping hardlink, SetAttr, Pin, 0-byte file, snapshots, offloads, sync_kv, kv.
	dirA, err := fs.Mkdir(1, "dirA", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	dirB, err := fs.Mkdir(1, "dirB", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Symlink(dirA.Ino, "sym1", "../seed.bin"); err != nil {
		t.Fatal(err)
	}
	// Hardlink an already-durable file and remove original name.
	if _, err := fs.Link(dirA.Ino, "seed_link.bin", seedIno); err != nil {
		t.Fatal(err)
	}
	if err := fs.Unlink(1, "seed.bin"); err != nil {
		t.Fatal(err)
	}
	newMode := uint32(0o600)
	newMtime := int64(1700000000123456789)
	if err := fs.SetAttr(seedIno, &newMode, &newMtime); err != nil {
		t.Fatal(err)
	}
	if err := m.SetPinned(seedIno, true); err != nil {
		t.Fatal(err)
	}
	// 0-byte file committed, then re-dirtied while taking snapshot (tests exclude_inos + meta_oplog_cloud_inos).
	zeroIno := writeAndFlushFile(t, ctx, fs, dirA.Ino, "empty.txt", nil)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.MarkDirty(zeroIno, 0, 0, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CreateSnapshot("snap-mid", "while empty.txt dirty"); err != nil {
		t.Fatal(err)
	}
	// Now unlink the dirty 0-byte file (must still emit unlink because it was committed via meta_oplog_cloud_inos!).
	if err := fs.Unlink(dirA.Ino, "empty.txt"); err != nil {
		t.Fatal(err)
	}
	if err := m.AddOffloadEx("/orig/proj", "/dirA", dirA.Ino, "upload", true); err != nil {
		t.Fatal(err)
	}
	if err := m.SaveSyncKV("cursor", []byte{1, 2, 3, 4}); err != nil {
		t.Fatal(err)
	}
	if err := m.SetHeadRev(seedIno, "rev-001"); err != nil {
		t.Fatal(err)
	}
	if err := m.SetKV("custom_key", "custom_val"); err != nil {
		t.Fatal(err)
	}
	res2, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("delta 2: %v", err)
	}
	if res2.Kind != "delta" || res2.FromSeq != res1.ToSeq+1 {
		t.Fatalf("unexpected delta 2: %+v", res2)
	}

	// 4. Delta 3: Rename (normal + transient replacing durable), DeleteSubtree preserving external hardlink, DeleteSnapshot, GC.
	victimData := []byte("victim-will-be-replaced")
	_ = writeAndFlushFile(t, ctx, fs, dirB.Ino, "victim.txt", victimData)
	keepData := []byte("survives-subtree-delete-via-hardlink")
	keepIno := writeAndFlushFile(t, ctx, fs, dirB.Ino, "keep_inside.txt", keepData)
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := fs.Link(1, "keep_outside.txt", keepIno); err != nil {
		t.Fatal(err)
	}
	// Transient temp file replaces durable victim.txt, then flushes.
	replData := []byte("fresh-replacement-bytes")
	replNode, err := fs.CreateFile(dirB.Ino, "repl.tmp", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, replNode.Ino, replData, 0); err != nil {
		t.Fatal(err)
	}
	if err := fs.Rename(dirB.Ino, "repl.tmp", dirB.Ino, "victim.txt"); err != nil {
		t.Fatal(err)
	}
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	// Create a second snapshot, delete the first snapshot, delete dirB subtree (keepIno survives via /keep_outside.txt).
	if _, err := m.CreateSnapshot("snap-final", "keep"); err != nil {
		t.Fatal(err)
	}
	if err := m.DeleteSnapshot("snap-mid"); err != nil {
		t.Fatal(err)
	}
	if _, err := m.DeleteSubtreeWithRefs(dirB.Ino); err != nil {
		t.Fatal(err)
	}
	if err := m.RemoveOffload("/orig/proj"); err != nil {
		t.Fatal(err)
	}
	// Run GC with SkipSnapshot=true so delta 3 explicitly tests CommitGCProtected oplog capture.
	if _, err := fs.RunGC(ctx, GCOptions{MinLiveRatio: 0.99, AllowRepack: true, GracePeriod: 0, SkipSnapshot: true}); err != nil {
		t.Fatalf("RunGC: %v", err)
	}

	res3, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("delta 3: %v", err)
	}
	if res3.Kind != "delta" || res3.FromSeq != res2.ToSeq+1 {
		t.Fatalf("unexpected delta 3: %+v", res3)
	}

	// 5. Recover into a brand-new DB and assert 100% SQLite table-by-table equivalence!
	recDir := t.TempDir()
	recDB := filepath.Join(recDir, "meta.db")
	rep, err := RecoverMetaDBWithReport(ctx, mk, be, recDB, "")
	if err != nil {
		t.Fatalf("RecoverMetaDBWithReport: %v", err)
	}
	if rep.DeltasApplied != 3 || rep.FinalSeq != res3.ToSeq {
		t.Fatalf("expected 3 deltas through seq=%d, got %+v", res3.ToSeq, rep)
	}
	assertDBEquivalent(t, "base+3deltas", dbPath, recDB)

	// 6. Mount a fresh FS on the recovered DB, verify byte-for-byte reads, then continue writing & uploading delta 4!
	recMeta, err := meta.Open(recDB)
	if err != nil {
		t.Fatal(err)
	}
	defer recMeta.Close()
	recCache, err := cache.New(filepath.Join(recDir, "staging"), filepath.Join(recDir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	recCfg := DefaultConfig()
	recCfg.AutoSnapshot = true
	recFS := New(recCfg, pack.DefaultConfig(), mk, recMeta, recCache, be)

	if got := readWholeFile(t, ctx, recFS, "/deadbeef"); !bytes.Equal(got, blobData) {
		t.Fatalf("/deadbeef mismatch after recovery")
	}
	if got := readWholeFile(t, ctx, recFS, "/dirA/seed_link.bin"); !bytes.Equal(got, seedData) {
		t.Fatalf("/dirA/seed_link.bin mismatch after recovery")
	}
	if got := readWholeFile(t, ctx, recFS, "/keep_outside.txt"); !bytes.Equal(got, keepData) {
		t.Fatalf("/keep_outside.txt mismatch after recovery")
	}

	// Continuation write on recovered machine must emit delta 4 directly on top of the same base!
	contData := []byte("written-after-disaster-recovery!")
	_ = writeAndFlushFile(t, ctx, recFS, 1, "post_recover.txt", contData)
	if err := recFS.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	res4, err := recFS.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("post-recovery delta 4: %v", err)
	}
	if res4.Kind != "delta" || res4.BaseID != res0.BaseID || res4.FromSeq != res3.ToSeq+1 {
		t.Fatalf("expected seamless continuation delta on base=%s fromSeq=%d, got %+v", res0.BaseID, res3.ToSeq+1, res4)
	}

	recDB2 := filepath.Join(t.TempDir(), "meta2.db")
	rep2, err := RecoverMetaDBWithReport(ctx, mk, be, recDB2, "")
	if err != nil {
		t.Fatalf("second recovery: %v", err)
	}
	if rep2.DeltasApplied != 4 || rep2.FinalSeq != res4.ToSeq {
		t.Fatalf("expected 4 deltas applied on 2nd recovery, got %+v", rep2)
	}
	assertDBEquivalent(t, "post-recovery-continuation", recDB, recDB2)
}

func TestIncrementalSnapshotPointInTimeDeltaAndBaseRecovery(t *testing.T) {
	ctx := context.Background()
	be, err := store.NewLocalDir(filepath.Join(t.TempDir(), "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	fs, _, _, mk := newTestIncrementalFS(t, be, nil)

	_ = writeAndFlushFile(t, ctx, fs, 1, "f0.txt", []byte("zero"))
	_ = fs.FlushAll(ctx)
	baseRes, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || baseRes.Kind != "base" {
		t.Fatalf("base: %+v err=%v", baseRes, err)
	}

	_ = writeAndFlushFile(t, ctx, fs, 1, "f1.txt", []byte("one"))
	_ = fs.FlushAll(ctx)
	d1, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || d1.Kind != "delta" {
		t.Fatalf("d1: %+v err=%v", d1, err)
	}

	_ = writeAndFlushFile(t, ctx, fs, 1, "f2.txt", []byte("two"))
	_ = fs.FlushAll(ctx)
	d2, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || d2.Kind != "delta" {
		t.Fatalf("d2: %+v err=%v", d2, err)
	}

	// Point-in-time: exact base snapshot (0 deltas).
	dbBase := filepath.Join(t.TempDir(), "base.db")
	repB, err := RecoverMetaDBWithReport(ctx, mk, be, dbBase, baseRes.Name)
	if err != nil {
		t.Fatalf("recover exact base: %v", err)
	}
	if repB.DeltasApplied != 0 || repB.CloudFiles != 1 {
		t.Fatalf("expected 0 deltas and 1 cloud file, got %+v", repB)
	}

	// Point-in-time: through delta 1 (f0 + f1 only).
	dbD1 := filepath.Join(t.TempDir(), "d1.db")
	rep1, err := RecoverMetaDBWithReport(ctx, mk, be, dbD1, d1.Name)
	if err != nil {
		t.Fatalf("recover through d1: %v", err)
	}
	if rep1.DeltasApplied != 1 || rep1.CloudFiles != 2 {
		t.Fatalf("expected 1 delta and 2 cloud files, got %+v", rep1)
	}

	// Latest ("" -> f0 + f1 + f2).
	dbAll := filepath.Join(t.TempDir(), "all.db")
	repAll, err := RecoverMetaDBWithReport(ctx, mk, be, dbAll, "")
	if err != nil {
		t.Fatalf("recover latest: %v", err)
	}
	if repAll.DeltasApplied != 2 || repAll.CloudFiles != 3 || repAll.FinalSeq != d2.ToSeq {
		t.Fatalf("expected 2 deltas and 3 cloud files, got %+v", repAll)
	}
}

func TestIncrementalSnapshotGapTamperAndSupersetRetry(t *testing.T) {
	ctx := context.Background()
	cloudRoot := filepath.Join(t.TempDir(), "cloud")
	be, err := store.NewLocalDir(cloudRoot, 0)
	if err != nil {
		t.Fatal(err)
	}
	fs, _, _, mk := newTestIncrementalFS(t, be, nil)

	_ = writeAndFlushFile(t, ctx, fs, 1, "init.txt", []byte("init"))
	_ = fs.FlushAll(ctx)
	baseRes, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatal(err)
	}

	_ = writeAndFlushFile(t, ctx, fs, 1, "a.txt", []byte("aaa"))
	_ = fs.FlushAll(ctx)
	d1, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatal(err)
	}

	_ = writeAndFlushFile(t, ctx, fs, 1, "b.txt", []byte("bbb"))
	_ = fs.FlushAll(ctx)
	d2, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatal(err)
	}

	_ = writeAndFlushFile(t, ctx, fs, 1, "c.txt", []byte("ccc"))
	_ = fs.FlushAll(ctx)
	d3, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatal(err)
	}

	d2Path := filepath.Join(cloudRoot, "meta", d2.Name)
	d2Bytes, err := os.ReadFile(d2Path)
	if err != nil {
		t.Fatal(err)
	}
	d1Bytes, err := os.ReadFile(filepath.Join(cloudRoot, "meta", d1.Name))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Tampered ciphertext in d2 -> must fail AEAD decryption.
	bad := append([]byte(nil), d2Bytes...)
	bad[len(bad)-1] ^= 0xFF
	if err := os.WriteFile(d2Path, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RecoverMetaDBWithReport(ctx, mk, be, filepath.Join(t.TempDir(), "m.db"), ""); err == nil {
		t.Fatalf("expected AEAD failure on tampered delta")
	}

	// 2. Swapped d1 ciphertext into d2 filename -> must fail AAD (fromSeq, toSeq) binding.
	if err := os.WriteFile(d2Path, d1Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := RecoverMetaDBWithReport(ctx, mk, be, filepath.Join(t.TempDir(), "m.db"), ""); err == nil {
		t.Fatalf("expected AAD failure on swapped delta filename")
	}

	// 3. Missing middle delta d2 -> must fail loudly with missing seq range error.
	if err := os.Remove(d2Path); err != nil {
		t.Fatal(err)
	}
	if _, err := RecoverMetaDBWithReport(ctx, mk, be, filepath.Join(t.TempDir(), "m.db"), ""); err == nil || !strings.Contains(err.Error(), "incomplete metadata delta chain") {
		t.Fatalf("expected incomplete delta chain error, got: %v", err)
	}

	// Restore d2 and verify crash-retried superset delta handling:
	// Simulate an older narrower delta (from=d1.FromSeq, to=d1.ToSeq) alongside a crash-retried
	// superset covering [d1.FromSeq .. d2.ToSeq] (wait: d1 has single seq, so verify via selectContiguousDeltas directly + intact d1..d3 recovery).
	if err := os.WriteFile(d2Path, d2Bytes, 0o600); err != nil {
		t.Fatal(err)
	}
	rep, err := RecoverMetaDBWithReport(ctx, mk, be, filepath.Join(t.TempDir(), "ok.db"), "")
	if err != nil {
		t.Fatalf("expected clean recovery after restoring d2, got %v", err)
	}
	if rep.DeltasApplied != 3 || rep.FinalSeq != d3.ToSeq {
		t.Fatalf("unexpected report: %+v", rep)
	}

	// Unit test selectContiguousDeltas directly for superset crash-retry & partial overlap rejection.
	supersetPlan, err := selectContiguousDeltas(baseRes.BaseID, 0, 0, []parsedDeltaSnap{
		{info: store.SnapshotInfo{Name: formatDeltaName(baseRes.BaseID, 1, 3)}, baseID: baseRes.BaseID, fromSeq: 1, toSeq: 3},
		{info: store.SnapshotInfo{Name: formatDeltaName(baseRes.BaseID, 1, 5)}, baseID: baseRes.BaseID, fromSeq: 1, toSeq: 5},
		{info: store.SnapshotInfo{Name: formatDeltaName(baseRes.BaseID, 6, 8)}, baseID: baseRes.BaseID, fromSeq: 6, toSeq: 8},
	})
	if err != nil || len(supersetPlan) != 2 || supersetPlan[0].toSeq != 5 || supersetPlan[1].toSeq != 8 {
		t.Fatalf("expected superset plan [1..5, 6..8], got %+v err=%v", supersetPlan, err)
	}
	if _, err := selectContiguousDeltas(baseRes.BaseID, 0, 0, []parsedDeltaSnap{
		{info: store.SnapshotInfo{Name: formatDeltaName(baseRes.BaseID, 1, 4)}, baseID: baseRes.BaseID, fromSeq: 1, toSeq: 4},
		{info: store.SnapshotInfo{Name: formatDeltaName(baseRes.BaseID, 3, 6)}, baseID: baseRes.BaseID, fromSeq: 3, toSeq: 6},
	}); err == nil || !strings.Contains(err.Error(), "overlapping") {
		t.Fatalf("expected overlap rejection, got %v", err)
	}
}

func TestIncrementalSnapshotCompactionCleanupAndForceBase(t *testing.T) {
	ctx := context.Background()
	be, err := store.NewLocalDir(filepath.Join(t.TempDir(), "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	fs, m, dbPath, mk := newTestIncrementalFS(t, be, func(cfg *Config) {
		cfg.AutoSnapshotCompactMaxDeltas = 2
		cfg.AutoSnapshotKeepBases = 2
		cfg.AutoSnapshotCompactInterval = 24 * time.Hour
	})

	// Base 1
	_ = writeAndFlushFile(t, ctx, fs, 1, "b1.txt", []byte("base1"))
	_ = fs.FlushAll(ctx)
	b1, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || b1.Kind != "base" {
		t.Fatalf("b1: %+v err=%v", b1, err)
	}

	// Delta 1 & Delta 2 under Base 1
	for i := 1; i <= 2; i++ {
		_ = writeAndFlushFile(t, ctx, fs, 1, fmt.Sprintf("d1_%d.txt", i), []byte("delta"))
		_ = fs.FlushAll(ctx)
		d, err := fs.SnapshotMetaIncremental(ctx)
		if err != nil || d.Kind != "delta" {
			t.Fatalf("d1_%d: %+v err=%v", i, d, err)
		}
	}

	// 3rd call hits DeltaCount >= 2 -> auto-compacts into Base 2!
	_ = writeAndFlushFile(t, ctx, fs, 1, "b2.txt", []byte("base2"))
	_ = fs.FlushAll(ctx)
	b2, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || b2.Kind != "base" || b2.BaseID == b1.BaseID {
		t.Fatalf("expected auto-compaction to Base 2, got %+v err=%v", b2, err)
	}

	// PurgePath must set snap_force_base -> forces immediate Base 3 even with 0 deltas!
	if _, _, err := m.PurgePath("/d1_1.txt"); err != nil {
		t.Fatalf("PurgePath: %v", err)
	}
	b3, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || b3.Kind != "base" || b3.BaseID == b2.BaseID {
		t.Fatalf("expected PurgePath to force Base 3 compaction, got %+v err=%v", b3, err)
	}

	// KeepBases = 2 -> Base 1 and Base 1's deltas MUST have been trashed!
	snaps, err := be.ListSnapshots(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range snaps {
		if strings.Contains(s.Name, b1.BaseID) {
			t.Fatalf("expected superseded Base 1 artifact %s to be trashed, still listed", s.Name)
		}
	}

	// Idle vault with 0 deltas & 0 pending ops over CompactInterval must NOT re-upload a base!
	fs.cfg.AutoSnapshotCompactInterval = time.Nanosecond
	idleRes, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil || idleRes.Kind != "noop" {
		t.Fatalf("expected idle vault with 0 deltas to return noop, got %+v err=%v", idleRes, err)
	}

	// Final recovery must match live DB 100%.
	recDB := filepath.Join(t.TempDir(), "rec.db")
	if _, err := RecoverMetaDBWithReport(ctx, mk, be, recDB, ""); err != nil {
		t.Fatalf("RecoverMetaDBWithReport: %v", err)
	}
	assertDBEquivalent(t, "after-compaction-and-purge", dbPath, recDB)
}

type hookPutSnapshotBackend struct {
	store.Backend
	mu     sync.Mutex
	onBase func(name string)
}

func (h *hookPutSnapshotBackend) PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (string, error) {
	if strings.HasSuffix(name, ".db.enc") {
		h.mu.Lock()
		fn := h.onBase
		h.onBase = nil
		h.mu.Unlock()
		if fn != nil {
			fn(name)
		}
	}
	return h.Backend.PutSnapshot(ctx, name, r, size)
}

func TestIncrementalSnapshotConcurrentWritesDuringBaseExport(t *testing.T) {
	ctx := context.Background()
	rawBE, err := store.NewLocalDir(filepath.Join(t.TempDir(), "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	be := &hookPutSnapshotBackend{Backend: rawBE}
	fs, _, dbPath, mk := newTestIncrementalFS(t, be, nil)

	// 1. Seed a committed file AND an uncommitted StateLocalDirty file BEFORE base export!
	_ = writeAndFlushFile(t, ctx, fs, 1, "before.txt", []byte("before-base"))
	_ = fs.FlushAll(ctx)

	ghostNode, err := fs.CreateFile(1, "ghost_dirty.tmp", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fs.WriteAt(ctx, ghostNode.Ino, []byte("uncommitted"), 0); err != nil {
		t.Fatal(err)
	}

	// 2. While base snapshot is uploading (AFTER VACUUM INTO, BEFORE FinalizeBaseSnapshot):
	//    - Unlink the pre-export StateLocalDirty file (must NOT remain as a ghost in recovered DB!)
	//    - Create & Flush a brand-new file "during.txt" (must NOT be pruned by FinalizeBaseSnapshot!)
	var hookErr error
	be.onBase = func(name string) {
		if err := fs.Unlink(1, "ghost_dirty.tmp"); err != nil {
			hookErr = fmt.Errorf("concurrent unlink ghost: %w", err)
			return
		}
		n, err := fs.CreateFile(1, "during.txt", 0o644)
		if err != nil {
			hookErr = err
			return
		}
		if _, err := fs.WriteAt(ctx, n.Ino, []byte("committed-during-base-upload"), 0); err != nil {
			hookErr = err
			return
		}
		if err := fs.FlushAll(ctx); err != nil {
			hookErr = err
			return
		}
	}

	baseRes, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("SnapshotMetaIncremental base: %v", err)
	}
	if hookErr != nil {
		t.Fatalf("concurrent hook failed: %v", hookErr)
	}
	if baseRes.Kind != "base" {
		t.Fatalf("expected base, got %+v", baseRes)
	}

	// Both concurrent ops (unlink ghost + commit during.txt) MUST still be pending in meta_oplog!
	deltaRes, err := fs.SnapshotMetaIncremental(ctx)
	if err != nil {
		t.Fatalf("post-base delta: %v", err)
	}
	if deltaRes.Kind != "delta" || deltaRes.OpCount < 2 {
		t.Fatalf("expected delta capturing >=2 concurrent ops, got %+v", deltaRes)
	}

	recDB := filepath.Join(t.TempDir(), "rec.db")
	rep, err := RecoverMetaDBWithReport(ctx, mk, be, recDB, "")
	if err != nil {
		t.Fatalf("RecoverMetaDBWithReport: %v", err)
	}
	if rep.DeltasApplied != 1 {
		t.Fatalf("expected 1 delta applied, got %+v", rep)
	}
	assertDBEquivalent(t, "concurrent-writes-during-base", dbPath, recDB)
}

func TestIncrementalSnapshotOracleRandomizedEquivalence(t *testing.T) {
	ctx := context.Background()
	be, err := store.NewLocalDir(filepath.Join(t.TempDir(), "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	fs, m, dbPath, mk := newTestIncrementalFS(t, be, func(cfg *Config) {
		cfg.AutoSnapshotCompactMaxDeltas = 10
		cfg.AutoSnapshotKeepBases = 2
	})

	rng := rand.New(rand.NewSource(20261220))
	dirs := []int64{1}
	nextID := 0
	var snapNames []string

	pickDir := func() int64 {
		return dirs[rng.Intn(len(dirs))]
	}
	listLiveEntries := func(kind meta.InodeKind) []struct {
		parent int64
		name   string
		ino    int64
	} {
		var out []struct {
			parent int64
			name   string
			ino    int64
		}
		for _, p := range dirs {
			ents, err := m.ListDir(p)
			if err != nil {
				continue
			}
			for _, e := range ents {
				if kind == 0 || e.Inode.Kind == kind {
					out = append(out, struct {
						parent int64
						name   string
						ino    int64
					}{p, e.Name, e.Inode.Ino})
				}
			}
		}
		return out
	}

	// Start with an initial base snapshot.
	if _, err := fs.SnapshotMetaIncremental(ctx); err != nil {
		t.Fatal(err)
	}

	const totalOps = 240
	for step := 0; step < totalOps; step++ {
		op := rng.Intn(100)
		switch {
		case op < 22: // Create + write file (sometimes 0-byte, sometimes jush-style link+unlink)
			nextID++
			p := pickDir()
			dataLen := rng.Intn(4096)
			if rng.Intn(6) == 0 {
				dataLen = 0
			}
			buf := make([]byte, dataLen)
			for i := range buf {
				buf[i] = byte(rng.Intn(256))
			}
			if rng.Intn(2) == 0 {
				// jush-style atomic link+unlink publish
				tmpName := fmt.Sprintf("f_%d#1", nextID)
				finName := fmt.Sprintf("f_%d", nextID)
				n, err := fs.CreateFile(p, tmpName, 0o644)
				if err == nil {
					if len(buf) > 0 {
						_, _ = fs.WriteAt(ctx, n.Ino, buf, 0)
					}
					if _, err := fs.Link(p, finName, n.Ino); err == nil {
						_ = fs.Unlink(p, tmpName)
					}
				}
			} else {
				name := fmt.Sprintf("file_%d.dat", nextID)
				n, err := fs.CreateFile(p, name, 0o644)
				if err == nil {
					if len(buf) > 0 {
						_, _ = fs.WriteAt(ctx, n.Ino, buf, 0)
					}
				}
			}

		case op < 32: // Overwrite existing file
			files := listLiveEntries(meta.KindFile)
			if len(files) > 0 {
				f := files[rng.Intn(len(files))]
				buf := make([]byte, 1+rng.Intn(2048))
				for i := range buf {
					buf[i] = byte(rng.Intn(256))
				}
				_ = fs.Truncate(ctx, f.ino, 0)
				_, _ = fs.WriteAt(ctx, f.ino, buf, 0)
			}

		case op < 42: // Mkdir
			nextID++
			p := pickDir()
			if d, err := fs.Mkdir(p, fmt.Sprintf("d_%d", nextID), 0o755); err == nil {
				dirs = append(dirs, d.Ino)
			}

		case op < 48: // Symlink
			nextID++
			_, _ = fs.Symlink(pickDir(), fmt.Sprintf("sym_%d", nextID), fmt.Sprintf("/target_%d", nextID))

		case op < 56: // Hardlink existing file
			files := listLiveEntries(meta.KindFile)
			if len(files) > 0 {
				nextID++
				f := files[rng.Intn(len(files))]
				_, _ = fs.Link(pickDir(), fmt.Sprintf("hl_%d", nextID), f.ino)
			}

		case op < 65: // Unlink file or symlink
			ents := listLiveEntries(0)
			var nonDirs []struct {
				parent int64
				name   string
				ino    int64
			}
			for _, e := range ents {
				if n, err := m.GetInode(e.ino); err == nil && n.Kind != meta.KindDir {
					nonDirs = append(nonDirs, e)
				}
			}
			if len(nonDirs) > 0 {
				e := nonDirs[rng.Intn(len(nonDirs))]
				_ = fs.Unlink(e.parent, e.name)
			}

		case op < 74: // Rename (either to fresh name or replacing another existing file!)
			files := listLiveEntries(meta.KindFile)
			if len(files) > 0 {
				src := files[rng.Intn(len(files))]
				if rng.Intn(2) == 0 && len(files) > 1 {
					dst := files[rng.Intn(len(files))]
					_ = fs.Rename(src.parent, src.name, dst.parent, dst.name)
				} else {
					nextID++
					_ = fs.Rename(src.parent, src.name, pickDir(), fmt.Sprintf("mv_%d", nextID))
				}
			}

		case op < 80: // SetAttr + SetPinned
			ents := listLiveEntries(0)
			if len(ents) > 0 {
				e := ents[rng.Intn(len(ents))]
				mode := uint32(0o600 + rng.Intn(0o177))
				mt := time.Now().UnixNano()
				_ = fs.SetAttr(e.ino, &mode, &mt)
				_ = m.SetPinned(e.ino, rng.Intn(2) == 0)
			}

		case op < 86: // CreateSnapshot / DeleteSnapshot
			if rng.Intn(3) == 0 && len(snapNames) > 0 {
				idx := rng.Intn(len(snapNames))
				_ = m.DeleteSnapshot(snapNames[idx])
				snapNames = append(snapNames[:idx], snapNames[idx+1:]...)
			} else {
				nextID++
				sname := fmt.Sprintf("s_%d", nextID)
				if _, err := m.CreateSnapshot(sname, "oracle"); err == nil {
					snapNames = append(snapNames, sname)
				}
			}

		case op < 90: // DeleteSubtree or Rmdir on a non-root dir
			if len(dirs) > 2 {
				idx := 1 + rng.Intn(len(dirs)-1)
				targetDir := dirs[idx]
				if _, err := m.DeleteSubtreeWithRefs(targetDir); err == nil {
					// Refresh dirs slice to keep only surviving dirs.
					var alive []int64
					for _, d := range dirs {
						if _, gerr := m.GetInode(d); gerr == nil {
							alive = append(alive, d)
						}
					}
					dirs = alive
				}
			}

		case op < 95: // Flush + GC
			if err := fs.FlushAll(ctx); err != nil {
				t.Fatalf("step %d FlushAll: %v", step, err)
			}
			_, _ = fs.RunGC(ctx, GCOptions{MinLiveRatio: 0.75, AllowRepack: true, GracePeriod: 0})

		default: // Flush + Incremental Snapshot (exercises frequent deltas & automatic compactions!)
			if err := fs.FlushAll(ctx); err != nil {
				t.Fatalf("step %d FlushAll: %v", step, err)
			}
			if _, err := fs.SnapshotMetaIncremental(ctx); err != nil {
				t.Fatalf("step %d SnapshotMetaIncremental: %v", step, err)
			}
		}

		// Mid-run Oracle verification every 80 steps.
		if step > 0 && step%80 == 0 {
			if err := fs.FlushAll(ctx); err != nil {
				t.Fatalf("checkpoint %d FlushAll: %v", step, err)
			}
			if _, err := fs.SnapshotMetaIncremental(ctx); err != nil {
				t.Fatalf("checkpoint %d SnapshotMetaIncremental: %v", step, err)
			}
			recDB := filepath.Join(t.TempDir(), fmt.Sprintf("rec_%d.db", step))
			if _, err := RecoverMetaDBWithReport(ctx, mk, be, recDB, ""); err != nil {
				t.Fatalf("checkpoint %d RecoverMetaDBWithReport: %v", step, err)
			}
			assertDBEquivalent(t, fmt.Sprintf("oracle-step-%d", step), dbPath, recDB)
		}
	}

	// Final settle + delta + full Oracle equivalence + byte-for-byte cloud readback!
	if err := fs.FlushAll(ctx); err != nil {
		t.Fatalf("final FlushAll: %v", err)
	}
	if _, err := fs.SnapshotMetaIncremental(ctx); err != nil {
		t.Fatalf("final SnapshotMetaIncremental: %v", err)
	}
	recDir := t.TempDir()
	recDB := filepath.Join(recDir, "final_rec.db")
	rep, err := RecoverMetaDBWithReport(ctx, mk, be, recDB, "")
	if err != nil {
		t.Fatalf("final RecoverMetaDBWithReport: %v", err)
	}
	t.Logf("Oracle final recovery: base=%s deltas=%d ops=%d seq=%d cloudFiles=%d",
		rep.BaseSnapshot.Name, rep.DeltasApplied, rep.OpsApplied, rep.FinalSeq, rep.CloudFiles)
	assertDBEquivalent(t, "oracle-final", dbPath, recDB)

	// Verify every surviving cloud file reads back identically from recovered FS vs live FS!
	recMeta, err := meta.Open(recDB)
	if err != nil {
		t.Fatal(err)
	}
	defer recMeta.Close()
	recCache, err := cache.New(filepath.Join(recDir, "staging"), filepath.Join(recDir, "cache"), 64<<20)
	if err != nil {
		t.Fatal(err)
	}
	recFS := New(DefaultConfig(), pack.DefaultConfig(), mk, recMeta, recCache, be)
	nodes, err := m.ListSubtreeInodes(1)
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, n := range nodes {
		if n.Kind != meta.KindFile {
			continue
		}
		wantBuf := make([]byte, n.Size)
		if n.Size > 0 {
			if _, err := fs.ReadAt(ctx, n.Ino, wantBuf, 0); err != nil && err != io.EOF {
				t.Fatalf("live ReadAt(ino=%d): %v", n.Ino, err)
			}
		}
		gotBuf := make([]byte, n.Size)
		if n.Size > 0 {
			if _, err := recFS.ReadAt(ctx, n.Ino, gotBuf, 0); err != nil && err != io.EOF {
				t.Fatalf("recovered ReadAt(ino=%d): %v", n.Ino, err)
			}
		}
		if !bytes.Equal(wantBuf, gotBuf) {
			t.Fatalf("byte mismatch for ino=%d", n.Ino)
		}
		checked++
	}
	t.Logf("Verified %d surviving files byte-for-byte after 240 randomized ops", checked)
}

func TestIncrementalSnapshotRestartPendingOplogAndLegacyUpgrade(t *testing.T) {
	ctx := context.Background()
	be, err := store.NewLocalDir(filepath.Join(t.TempDir(), "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate an existing v0.3.x meta.db (has files, NO snap_base_id, NO meta_oplog table).
	vaultDir := t.TempDir()
	dbPath := filepath.Join(vaultDir, "meta.db")
	var mk [32]byte
	mk[0] = 0x77

	{
		m0, err := meta.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		c0, err := cache.New(filepath.Join(vaultDir, "staging"), filepath.Join(vaultDir, "cache"), 64<<20)
		if err != nil {
			t.Fatal(err)
		}
		cfg0 := DefaultConfig()
		cfg0.AutoSnapshot = false
		fs0 := New(cfg0, pack.DefaultConfig(), mk, m0, c0, be)
		_ = writeAndFlushFile(t, ctx, fs0, 1, "legacy.txt", []byte("from-v0.3.8"))
		if err := fs0.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		_ = m0.Close()

		// Explicitly drop v0.4.0 tables to mimic a real v0.3.8 on-disk meta.db.
		rawDB, err := sql.Open("sqlite", dbPath)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = rawDB.Exec(`DROP TABLE IF EXISTS meta_oplog`)
		_, _ = rawDB.Exec(`DROP TABLE IF EXISTS meta_oplog_cloud_inos`)
		_, _ = rawDB.Exec(`DELETE FROM kv WHERE key LIKE 'snap_%'`)
		_ = rawDB.Close()
	}

	// Reopen under v0.4.0 with AutoSnapshot=true -> schema upgrades seamlessly, NeedsAutoSnapshot() is true.
	{
		m1, err := meta.Open(dbPath)
		if err != nil {
			t.Fatalf("v0.4.0 reopen legacy DB: %v", err)
		}
		c1, err := cache.New(filepath.Join(vaultDir, "staging"), filepath.Join(vaultDir, "cache"), 64<<20)
		if err != nil {
			t.Fatal(err)
		}
		cfg1 := DefaultConfig()
		cfg1.AutoSnapshot = true
		fs1 := New(cfg1, pack.DefaultConfig(), mk, m1, c1, be)
		if !fs1.NeedsAutoSnapshot() {
			t.Fatalf("expected NeedsAutoSnapshot() == true on upgraded v0.3.x DB")
		}
		baseRes, err := fs1.SnapshotMetaIncremental(ctx)
		if err != nil || baseRes.Kind != "base" {
			t.Fatalf("expected initial v0.4.0 base snapshot, got %+v err=%v", baseRes, err)
		}
		// Write & flush a new file WITHOUT uploading its delta yet, then close (simulating daemon restart!).
		_ = writeAndFlushFile(t, ctx, fs1, 1, "before_restart.txt", []byte("pending-before-restart"))
		if err := fs1.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		_ = m1.Close()
	}

	// Reopen again after restart: pending oplog row MUST persist and be detected automatically!
	{
		m2, err := meta.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		defer m2.Close()
		if !m2.OplogEnabled() {
			t.Fatalf("expected meta.Open to auto-enable oplog when snap_base_id exists")
		}
		c2, err := cache.New(filepath.Join(vaultDir, "staging"), filepath.Join(vaultDir, "cache"), 64<<20)
		if err != nil {
			t.Fatal(err)
		}
		cfg2 := DefaultConfig()
		cfg2.AutoSnapshot = true
		fs2 := New(cfg2, pack.DefaultConfig(), mk, m2, c2, be)
		if !fs2.NeedsAutoSnapshot() {
			t.Fatalf("expected NeedsAutoSnapshot() == true for pending pre-restart oplog")
		}
		// Write another file after restart and upload ONE delta covering both pre-restart & post-restart writes!
		_ = writeAndFlushFile(t, ctx, fs2, 1, "after_restart.txt", []byte("post-restart-bytes"))
		if err := fs2.FlushAll(ctx); err != nil {
			t.Fatal(err)
		}
		dRes, err := fs2.SnapshotMetaIncremental(ctx)
		if err != nil || dRes.Kind != "delta" || dRes.OpCount != 2 {
			t.Fatalf("expected 1 delta with 2 ops across restart, got %+v err=%v", dRes, err)
		}

		recDB := filepath.Join(t.TempDir(), "rec.db")
		rep, err := RecoverMetaDBWithReport(ctx, mk, be, recDB, "")
		if err != nil {
			t.Fatalf("RecoverMetaDBWithReport: %v", err)
		}
		if rep.DeltasApplied != 1 || rep.CloudFiles != 3 {
			t.Fatalf("expected 1 delta and 3 cloud files, got %+v", rep)
		}
		assertDBEquivalent(t, "legacy-upgrade-plus-restart", dbPath, recDB)
	}
}
