package meta

import (
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func explainQueryPlan(t *testing.T, st *Store, query string, args ...any) string {
	t.Helper()
	rows, err := st.rdb.Query("EXPLAIN QUERY PLAN "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN QUERY PLAN failed: %v", err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id, parent, notused int
		var detail string
		if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, detail)
	}
	return strings.Join(lines, " | ")
}

func TestPartialDirtyIndexQueryPlans(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Seed 5,000 clean files + 10 dirty files so SQLite statistics reflect a real mostly-clean DB.
	dir, err := st.Mkdir(1, "blobs", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	specs := make([]OffloadNodeSpec, 0, 5010)
	for i := 0; i < 5000; i++ {
		specs = append(specs, OffloadNodeSpec{
			ParentIno: dir.Ino,
			Name:      fmt.Sprintf("clean_%05d", i),
			Kind:      KindFile,
			Mode:      0o644,
			State:     StateCloudOnly,
			Size:      4096,
		})
	}
	for i := 0; i < 10; i++ {
		specs = append(specs, OffloadNodeSpec{
			ParentIno: dir.Ino,
			Name:      fmt.Sprintf("dirty_%02d", i),
			Kind:      KindFile,
			Mode:      0o644,
			State:     StateLocalDirty,
			Size:      2048,
		})
	}
	if _, err := st.BatchCreateOffloadNodes(specs); err != nil {
		t.Fatal(err)
	}

	cutoff := time.Now().Add(time.Hour).UnixNano()
	plans := []struct {
		name  string
		query string
		args  []any
	}{
		{
			name: "ListDirtyReady",
			query: `SELECT d.parent_ino, p.mtime_ns, d.name, ` + inodeColsI + `
				FROM (SELECT ` + inodeCols + ` FROM inodes WHERE kind = ? AND state = 0 AND closed_at_ns <= ? ORDER BY ino LIMIT ?) i
				JOIN dents d ON d.child_ino = i.ino
				JOIN inodes p ON p.ino = d.parent_ino
				ORDER BY d.parent_ino, d.name`,
			args: []any{KindFile, cutoff, 100},
		},
		{
			name: "ListDirtySmallReady",
			query: `SELECT d.parent_ino, p.mtime_ns, d.name, ` + inodeColsI + `
				FROM (SELECT ` + inodeCols + ` FROM inodes WHERE kind = ? AND state = 0 AND closed_at_ns <= ? AND size <= ? ORDER BY ino LIMIT ?) i
				JOIN dents d ON d.child_ino = i.ino
				JOIN inodes p ON p.ino = d.parent_ino
				ORDER BY d.parent_ino, d.name`,
			args: []any{KindFile, cutoff, int64(4 << 20), 100},
		},
		{
			name: "ListDirtyLargeReady",
			query: `SELECT d.parent_ino, p.mtime_ns, d.name, ` + inodeColsI + `
				FROM (SELECT ` + inodeCols + ` FROM inodes WHERE kind = ? AND state = 0 AND closed_at_ns <= ? AND size > ? ORDER BY ino LIMIT ?) i
				JOIN dents d ON d.child_ino = i.ino
				JOIN inodes p ON p.ino = d.parent_ino
				ORDER BY d.parent_ino, d.name`,
			args: []any{KindFile, cutoff, int64(4 << 20), 100},
		},
		{
			name:  "ListAllDirtyInodes",
			query: `SELECT ` + inodeCols + ` FROM inodes WHERE kind = ? AND state = 0`,
			args:  []any{KindFile},
		},
	}

	for _, tc := range plans {
		plan := explainQueryPlan(t, st, tc.query, tc.args...)
		t.Logf("[%s] plan: %s", tc.name, plan)
		if !strings.Contains(plan, "idx_inodes_dirty_ino") {
			t.Errorf("[%s] expected partial index idx_inodes_dirty_ino in query plan, got: %s", tc.name, plan)
		}
		if strings.Contains(plan, "SCAN inodes") {
			t.Errorf("[%s] unexpected full table scan of inodes in plan: %s", tc.name, plan)
		}
	}

	dirty, err := st.ListDirtySmallReady(cutoff, 4<<20, 100)
	if err != nil || len(dirty) != 10 {
		t.Fatalf("ListDirtySmallReady: got %d err=%v", len(dirty), err)
	}
	allDirty, err := st.ListAllDirtyInodes()
	if err != nil || len(allDirty) != 10 {
		t.Fatalf("ListAllDirtyInodes: got %d err=%v", len(allDirty), err)
	}
}

func TestBatchCreateOffloadNodesAndRangeCounts(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	dirA, err := st.Mkdir(1, "a", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	dirB, err := st.Mkdir(1, "b", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	// Batch 1: interleaved dirty, local-only, and symlink entries -> dirty inos must stay contiguous!
	batch1 := []OffloadNodeSpec{
		{ParentIno: dirA.Ino, Name: "ignored_1", Kind: KindFile, Mode: 0o644, State: StateLocalOnly, Size: 50},
		{ParentIno: dirA.Ino, Name: "f1", Kind: KindFile, Mode: 0o644, State: StateLocalDirty, Size: 100, LocalPath: "s/f1"},
		{ParentIno: dirA.Ino, Name: "sym1", Kind: KindSymlink, Mode: 0o777, State: StateCachedClean, Size: 2, Target: "f1"},
		{ParentIno: dirB.Ino, Name: "f2", Kind: KindFile, Mode: 0o644, State: StateLocalDirty, Size: 200, LocalPath: "s/f2"},
	}
	created1, err := st.BatchCreateOffloadNodes(batch1)
	if err != nil {
		t.Fatalf("BatchCreateOffloadNodes batch1: %v", err)
	}
	if len(created1) != 4 {
		t.Fatalf("expected 4 created nodes, got %d", len(created1))
	}
	// First two entries must be the contiguous dirty files!
	if created1[0].State != StateLocalDirty || created1[1].State != StateLocalDirty || created1[1].Ino != created1[0].Ino+1 {
		t.Fatalf("dirty nodes in batch1 not contiguous: %+v", created1)
	}
	r1 := InoRange{Min: created1[0].Ino, Max: created1[1].Ino}

	// Interleave a concurrent foreign dirty file between batch1 and batch2.
	foreign, err := st.CreateFile(1, "foreign.txt", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = st.MarkDirty(foreign.Ino, 9999, 0, "foreign")

	batch2 := []OffloadNodeSpec{
		{ParentIno: dirB.Ino, Name: "f3", Kind: KindFile, Mode: 0o644, State: StateLocalDirty, Size: 300, LocalPath: "s/f3"},
		{ParentIno: dirB.Ino, Name: "f4", Kind: KindFile, Mode: 0o644, State: StateLocalDirty, Size: 400, LocalPath: "s/f4"},
	}
	created2, err := st.BatchCreateOffloadNodes(batch2)
	if err != nil {
		t.Fatalf("BatchCreateOffloadNodes batch2: %v", err)
	}
	r2 := InoRange{Min: created2[0].Ino, Max: created2[1].Ino}

	// Commit f1 to CLOUD_ONLY, unlink f3, keep f2 & f4 dirty -> foreign file MUST NOT be counted!
	if _, err := st.CompareAndSetState(created1[0].Ino, StateLocalDirty, StateCloudOnly); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Unlink(dirB.Ino, "f3"); err != nil {
		t.Fatal(err)
	}

	cnts, err := st.CountInodeRangesStates([]InoRange{r1, r2})
	if err != nil {
		t.Fatalf("CountInodeRangesStates: %v", err)
	}
	if cnts.SyncedFiles != 1 || cnts.SyncedBytes != 100 || cnts.DirtyFiles != 2 || cnts.DirtyBytes != 600 || cnts.OtherFiles != 0 {
		t.Fatalf("unexpected range counts (foreign file leaked?): %+v", cnts)
	}

	// Verify Stats() single-pass matches exact counts across all inodes (including foreign & local-only).
	stats, err := st.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalFiles != 5 || stats.CloudFiles != 1 || stats.DirtyFiles != 3 || stats.DirtyBytes != 10599 || stats.TotalDirs != 3 {
		t.Fatalf("unexpected Stats(): %+v", stats)
	}
}

func TestAnalyzeGCSummaryMatchesLegacyAnalyzeGC(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	dir, err := st.Mkdir(1, "data", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UnixNano()

	// Create 4 packs:
	//  p_healthy: 4/4 live
	//  p_sparse:  1/4 live (25% live)
	//  p_dead:    0/3 live
	//  p_snap:    0/2 live in extents, 1/2 live in snap_extents
	createAndCommit := func(packID string, nFiles int, baseSz int64) []int64 {
		var inos []int64
		var blobs []Blob
		var commits []FileExtentCommit
		var off int64
		for i := 0; i < nFiles; i++ {
			name := fmt.Sprintf("%s_f%d", packID, i)
			f, err := st.CreateFile(dir.Ino, name, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			gen, err := st.MarkDirty(f.Ino, baseSz, now, "stg/"+name)
			if err != nil {
				t.Fatal(err)
			}
			h := fmt.Sprintf("hash_%s_%d", packID, i)
			encLen := baseSz + 32
			blobs = append(blobs, Blob{Hash: h, PackID: packID, PackOffset: off, EncLen: encLen, RawLen: baseSz})
			commits = append(commits, FileExtentCommit{
				Ino:         f.Ino,
				ExpectedGen: gen,
				Size:        baseSz,
				Extents:     []Extent{{FileOffset: 0, Length: baseSz, BlobHash: h}},
				NewState:    StateCloudOnly,
			})
			off += encLen
			inos = append(inos, f.Ino)
		}
		p := &Pack{PackID: packID, RemoteID: "rem_" + packID, Size: off, BlobCount: nFiles, CreatedNS: now}
		if _, err := st.CommitPack(p, blobs, commits); err != nil {
			t.Fatal(err)
		}
		return inos
	}

	_ = createAndCommit("p_healthy", 4, 1000)
	_ = createAndCommit("p_sparse", 4, 1000)
	_ = createAndCommit("p_dead", 3, 1000)
	_ = createAndCommit("p_snap", 2, 1000)

	// Take a snapshot while p_snap_f0 is alive, then delete p_snap_f0 and p_snap_f1.
	if _, err := st.Unlink(dir.Ino, "p_snap_f1"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateSnapshot("s1", "keep p_snap_f0"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Unlink(dir.Ino, "p_snap_f0"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := st.Unlink(dir.Ino, fmt.Sprintf("p_sparse_f%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		if _, err := st.Unlink(dir.Ino, fmt.Sprintf("p_dead_f%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	legacy, err := st.AnalyzeGC()
	if err != nil {
		t.Fatalf("AnalyzeGC: %v", err)
	}
	summaries, err := st.AnalyzeGCSummary()
	if err != nil {
		t.Fatalf("AnalyzeGCSummary: %v", err)
	}
	if len(summaries) != len(legacy) {
		t.Fatalf("pack count mismatch: summary=%d legacy=%d", len(summaries), len(legacy))
	}

	for i := range legacy {
		leg := legacy[i]
		sum := summaries[i]
		if sum.Pack != leg.Pack ||
			sum.LiveBlobCount != len(leg.LiveBlobs) ||
			sum.DeadBlobCount != len(leg.DeadBlobs) ||
			sum.LiveBytes != leg.LiveBytes ||
			sum.DeadBytes != leg.DeadBytes ||
			sum.LiveRatio != leg.LiveRatio {
			t.Errorf("pack %s summary mismatch:\n  summary: %+v\n  legacy:  live=%d dead=%d liveB=%d deadB=%d ratio=%v",
				leg.Pack.PackID, sum, len(leg.LiveBlobs), len(leg.DeadBlobs), leg.LiveBytes, leg.DeadBytes, leg.LiveRatio)
		}

		// Also verify lazy GetPackGCInfo matches legacy PackGCInfo bit-for-bit.
		lazy, err := st.GetPackGCInfo(leg.Pack.PackID)
		if err != nil {
			t.Fatalf("GetPackGCInfo(%s): %v", leg.Pack.PackID, err)
		}
		if len(lazy.LiveBlobs) != len(leg.LiveBlobs) || len(lazy.DeadBlobs) != len(leg.DeadBlobs) ||
			lazy.LiveBytes != leg.LiveBytes || lazy.DeadBytes != leg.DeadBytes {
			t.Errorf("GetPackGCInfo(%s) mismatch: lazy=(%d/%d %d/%d) legacy=(%d/%d %d/%d)",
				leg.Pack.PackID, len(lazy.LiveBlobs), len(lazy.DeadBlobs), lazy.LiveBytes, lazy.DeadBytes,
				len(leg.LiveBlobs), len(leg.DeadBlobs), leg.LiveBytes, leg.DeadBytes)
		}
	}
}

func TestScale50KFlatDirMetaPerformance(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 50K meta scale test in short mode")
	}
	st, err := Open(filepath.Join(t.TempDir(), "meta_50k.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	dir, err := st.Mkdir(1, "blobs", 0o755)
	if err != nil {
		t.Fatal(err)
	}

	const totalFiles = 50_000
	const batchSz = 4096
	t0 := time.Now()
	var ranges []InoRange
	for start := 0; start < totalFiles; start += batchSz {
		end := start + batchSz
		if end > totalFiles {
			end = totalFiles
		}
		specs := make([]OffloadNodeSpec, 0, end-start)
		for i := start; i < end; i++ {
			specs = append(specs, OffloadNodeSpec{
				ParentIno: dir.Ino,
				Name:      fmt.Sprintf("%08x_%06d", i*2654435761, i),
				Kind:      KindFile,
				Mode:      0o644,
				State:     StateLocalDirty,
				Size:      2800,
				LocalPath: fmt.Sprintf("imp/%06d", i),
			})
		}
		created, err := st.BatchCreateOffloadNodes(specs)
		if err != nil {
			t.Fatalf("BatchCreateOffloadNodes at %d: %v", start, err)
		}
		r := InoRange{Min: created[0].Ino, Max: created[len(created)-1].Ino}
		if len(ranges) > 0 && ranges[len(ranges)-1].Max+1 == r.Min {
			ranges[len(ranges)-1].Max = r.Max
		} else {
			ranges = append(ranges, r)
		}
	}
	insertDur := time.Since(t0)

	cutoff := time.Now().Add(time.Hour).UnixNano()
	tDirty := time.Now()
	dirty, err := st.ListDirtySmallReady(cutoff, 4<<20, 4000)
	dirtyDur := time.Since(tDirty)
	if err != nil || len(dirty) != 4000 {
		t.Fatalf("ListDirtySmallReady: got %d err=%v", len(dirty), err)
	}

	tRange := time.Now()
	cnts, err := st.CountInodeRangesStates(ranges)
	rangeDur := time.Since(tRange)
	if err != nil || cnts.DirtyFiles != totalFiles {
		t.Fatalf("CountInodeRangesStates: %+v err=%v", cnts, err)
	}

	tStats := time.Now()
	stats, err := st.Stats()
	statsDur := time.Since(tStats)
	if err != nil || stats.TotalFiles != totalFiles || stats.DirtyFiles != totalFiles {
		t.Fatalf("Stats: %+v err=%v", stats, err)
	}

	// Mark all 50K clean and re-check ListDirtySmallReady latency (must hit empty partial index!).
	if _, err := st.wdb.Exec(`UPDATE inodes SET state = ? WHERE kind = ? AND state = 0`, StateCloudOnly, KindFile); err != nil {
		t.Fatal(err)
	}
	tCleanDirty := time.Now()
	dirtyClean, err := st.ListDirtySmallReady(cutoff, 4<<20, 4000)
	cleanDirtyDur := time.Since(tCleanDirty)
	if err != nil || len(dirtyClean) != 0 {
		t.Fatalf("expected 0 dirty after clean update, got %d err=%v", len(dirtyClean), err)
	}

	// Populate 25 packs x 2000 blobs = 50,000 blobs + extents and compare AnalyzeGCSummary vs AnalyzeGC heap.
	now := time.Now().UnixNano()
	tx, err := st.wdb.Begin()
	if err != nil {
		t.Fatal(err)
	}
	insP, _ := tx.Prepare(`INSERT INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`)
	insB, _ := tx.Prepare(`INSERT INTO blobs (hash, pack_id, pack_offset, enc_len, raw_len, flags) VALUES (?, ?, ?, ?, ?, 0)`)
	insE, _ := tx.Prepare(`INSERT INTO extents (ino, file_offset, length, blob_hash) VALUES (?, 0, 2800, ?)`)
	for pIdx := 0; pIdx < 25; pIdx++ {
		pid := fmt.Sprintf("pk_%03d", pIdx)
		_, _ = insP.Exec(pid, "rem_"+pid, int64(2000*2832), 2000, now)
		for bIdx := 0; bIdx < 2000; bIdx++ {
			id := pIdx*2000 + bIdx
			h := fmt.Sprintf("%064x", id+1)
			ino := ranges[0].Min + int64(id)
			_, _ = insB.Exec(h, pid, int64(bIdx*2832), int64(2832), int64(2800))
			_, _ = insE.Exec(ino, h)
		}
	}
	_ = insP.Close()
	_ = insB.Close()
	_ = insE.Close()
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	var mBefore, mAfter runtime.MemStats
	runtime.ReadMemStats(&mBefore)
	tGC := time.Now()
	sums, err := st.AnalyzeGCSummary()
	gcDur := time.Since(tGC)
	runtime.ReadMemStats(&mAfter)
	if err != nil || len(sums) != 25 {
		t.Fatalf("AnalyzeGCSummary: got %d err=%v", len(sums), err)
	}
	for _, s := range sums {
		if s.LiveBlobCount != 2000 || s.DeadBlobCount != 0 {
			t.Fatalf("unexpected pack summary %+v", s)
		}
	}
	allocKiB := float64(mAfter.TotalAlloc-mBefore.TotalAlloc) / 1024.0
	t.Logf("50K flat-dir metrics: batch_insert=%v (ranges=%d), list_dirty_all_dirty=%v, list_dirty_all_clean=%v, range_count=%v, stats=%v, gc_summary=%v (alloc=%.1f KiB)",
		insertDur, len(ranges), dirtyDur, cleanDirtyDur, rangeDur, statsDur, gcDur, allocKiB)
	if cleanDirtyDur > 50*time.Millisecond {
		t.Errorf("ListDirtySmallReady on 50K clean files took %v (partial index not working?)", cleanDirtyDur)
	}
	if allocKiB > 1024 {
		t.Errorf("AnalyzeGCSummary allocated %.1f KiB for 50K blobs (expected < 1 MiB!)", allocKiB)
	}
}

func TestListDirPageCursorPaginationAndQueryPlan(t *testing.T) {
	st, err := Open(filepath.Join(t.TempDir(), "meta_page.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	dir, err := st.Mkdir(1, "flat", 0o700)
	if err != nil {
		t.Fatal(err)
	}
	const total = 2500
	specs := make([]OffloadNodeSpec, 0, total)
	for i := 0; i < total; i++ {
		specs = append(specs, OffloadNodeSpec{
			ParentIno: dir.Ino,
			Name:      fmt.Sprintf("item_%05d", i),
			Kind:      KindFile,
			Mode:      0o600,
			State:     StateCloudOnly,
			Size:      int64(i + 1),
		})
	}
	if _, err := st.BatchCreateOffloadNodes(specs); err != nil {
		t.Fatal(err)
	}

	plan := explainQueryPlan(t, st,
		`SELECT d.name, `+inodeColsI+` FROM dents d JOIN inodes i ON d.child_ino = i.ino WHERE d.parent_ino = ? AND d.name > ? ORDER BY d.name LIMIT ?`,
		dir.Ino, "item_00100", 256)
	t.Logf("ListDirPage plan: %s", plan)
	if strings.Contains(plan, "TEMP B-TREE") {
		t.Fatalf("ListDirPage should use dents PK order without temp B-tree sort, got: %s", plan)
	}

	var got []string
	after := ""
	pages := 0
	for {
		page, err := st.ListDirPage(dir.Ino, after, 317)
		if err != nil {
			t.Fatal(err)
		}
		pages++
		for _, e := range page {
			got = append(got, e.Name)
		}
		if len(page) < 317 {
			break
		}
		after = page[len(page)-1].Name
	}
	if len(got) != total {
		t.Fatalf("ListDirPage collected %d entries, want %d (pages=%d)", len(got), total, pages)
	}
	for i := 0; i < total; i++ {
		want := fmt.Sprintf("item_%05d", i)
		if got[i] != want {
			t.Fatalf("entry %d = %q, want %q", i, got[i], want)
		}
	}
}
