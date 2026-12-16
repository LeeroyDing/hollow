package vfs

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

type vfsSyncNode struct {
	name     string
	dir      string
	dbPath   string
	stgDir   string
	cacheDir string
	mk       [32]byte
	backend  store.Backend
	clockMu  sync.Mutex
	clockNow time.Time
	m        *meta.Store
	c        *cache.Store
	fs       *FS
}

func newVFSSyncNode(t *testing.T, name string, cloud store.Backend, mk [32]byte, start time.Time, activeTTL, packGrace, tombGrace, dedupTTL time.Duration) *vfsSyncNode {
	t.Helper()
	dir := t.TempDir()
	n := &vfsSyncNode{
		name:     name,
		dir:      dir,
		dbPath:   filepath.Join(dir, "meta.db"),
		stgDir:   filepath.Join(dir, "staging"),
		cacheDir: filepath.Join(dir, "cache"),
		mk:       mk,
		backend:  cloud,
		clockNow: start,
	}
	n.open(t, activeTTL, packGrace, tombGrace, dedupTTL)
	t.Cleanup(func() { n.close() })
	return n
}

func (n *vfsSyncNode) now() time.Time {
	n.clockMu.Lock()
	defer n.clockMu.Unlock()
	return n.clockNow
}

func (n *vfsSyncNode) advance(d time.Duration) {
	n.clockMu.Lock()
	n.clockNow = n.clockNow.Add(d)
	n.clockMu.Unlock()
}

func (n *vfsSyncNode) open(t *testing.T, activeTTL, packGrace, tombGrace, dedupTTL time.Duration) {
	t.Helper()
	m, err := meta.Open(n.dbPath)
	if err != nil {
		t.Fatal(err)
	}
	c, err := cache.New(n.stgDir, n.cacheDir, 16<<20)
	if err != nil {
		_ = m.Close()
		t.Fatal(err)
	}
	vcfg := DefaultConfig()
	vcfg.SyncEnabled = true
	vcfg.DeviceID = n.name
	vcfg.SyncProjOptsExplicit = true
	vcfg.SyncProjOpts = hsync.ProjectionOptions{} // canonical for deterministic cross-node comparison
	vcfg.SyncNowFn = n.now
	vcfg.SyncDeviceActiveTTL = activeTTL
	vcfg.SyncPackGrace = packGrace
	vcfg.SyncTombstoneGrace = tombGrace
	vcfg.SyncDedupLeaseTTL = dedupTTL

	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 256 * 1024
	pcfg.TargetPackSize = 1 * 1024 * 1024
	pcfg.Quiescence = 0
	pcfg.TinyQuiescence = 0

	n.m = m
	n.c = c
	n.fs = New(vcfg, pcfg, n.mk, m, c, n.backend)
}

func (n *vfsSyncNode) close() {
	if n.fs != nil {
		n.fs.Stop()
		n.fs = nil
	}
	if n.m != nil {
		_ = n.m.Close()
		n.m = nil
	}
}

func (n *vfsSyncNode) restart(t *testing.T, activeTTL, packGrace, tombGrace, dedupTTL time.Duration) {
	t.Helper()
	n.close()
	n.open(t, activeTTL, packGrace, tombGrace, dedupTTL)
}

func writeFileVFS(t *testing.T, ctx context.Context, fs *FS, parent int64, name string, data []byte) *meta.Inode {
	t.Helper()
	n, err := fs.CreateFile(parent, name, 0o644)
	if err != nil {
		t.Fatalf("CreateFile(%s): %v", name, err)
	}
	if len(data) > 0 {
		if _, err := fs.WriteAt(ctx, n.Ino, data, 0); err != nil {
			t.Fatalf("WriteAt(%s): %v", name, err)
		}
	}
	fs.CloseFile(n.Ino)
	return n
}

func readFileByPathVFS(t *testing.T, ctx context.Context, fs *FS, relPath string) []byte {
	t.Helper()
	n, err := fs.LookupPath(relPath)
	if err != nil {
		t.Fatalf("LookupPath(%s): %v", relPath, err)
	}
	if n.Size == 0 {
		return nil
	}
	buf, err := readAllVFS(ctx, fs, n.Ino, n.Size, 64*1024)
	if err != nil {
		t.Fatalf("readAllVFS(%s): %v", relPath, err)
	}
	return buf
}

func vfsTreeDigest(t *testing.T, ctx context.Context, fs *FS) string {
	t.Helper()
	var lines []string
	var walk func(ino int64, prefix string)
	walk = func(ino int64, prefix string) {
		entries, err := fs.ReadDir(ino)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", prefix, err)
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
		for _, e := range entries {
			if prefix == "/" && e.Name == ".snapshots" {
				continue
			}
			p := "/" + e.Name
			if prefix != "/" {
				p = prefix + "/" + e.Name
			}
			switch e.Inode.Kind {
			case meta.KindDir:
				lines = append(lines, fmt.Sprintf("D %s", p))
				walk(e.Inode.Ino, p)
			case meta.KindSymlink:
				lines = append(lines, fmt.Sprintf("L %s -> %s", p, e.Inode.Target))
			case meta.KindFile:
				var sumHex string
				if e.Inode.Size == 0 {
					s := sha256.Sum256(nil)
					sumHex = hex.EncodeToString(s[:])
				} else {
					raw, err := readAllVFS(ctx, fs, e.Inode.Ino, e.Inode.Size, 64*1024)
					if err != nil {
						t.Fatalf("readAllVFS(%s): %v", p, err)
					}
					s := sha256.Sum256(raw)
					sumHex = hex.EncodeToString(s[:])
				}
				lines = append(lines, fmt.Sprintf("F %s sz=%d sha=%s", p, e.Inode.Size, sumHex))
			}
		}
	}
	walk(1, "/")
	return strings.Join(lines, "\n")
}

func syncAllNodes(t *testing.T, ctx context.Context, nodes []*vfsSyncNode) {
	t.Helper()
	for round := 0; round < 2; round++ {
		for _, n := range nodes {
			if _, err := n.fs.SyncNow(ctx, true); err != nil {
				t.Fatalf("SyncNow(%s): %v", n.name, err)
			}
		}
	}
}

func assertAllNodesIdentical(t *testing.T, ctx context.Context, nodes []*vfsSyncNode) {
	t.Helper()
	ref := vfsTreeDigest(t, ctx, nodes[0].fs)
	for _, n := range nodes[1:] {
		got := vfsTreeDigest(t, ctx, n.fs)
		if got != ref {
			t.Fatalf("VFS convergence mismatch between %s and %s:\n--- %s ---\n%s\n--- %s ---\n%s",
				nodes[0].name, n.name, nodes[0].name, ref, n.name, got)
		}
	}
}

// End-to-End Multi-VFS Test 1: Rename+Edit, Active WriteHandle vs Remote Edit, Conflict Unlink Resolution,
// Option A Dir Auto-Merge, rm -r vs Offline Child Resurrection, Local Temp Churn, Restart, & Late Checkpoint Join!
func TestVFSSync01_EndToEndMultiDeviceConflictsDeletesAndRestart(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[0] = 0x11
	mk[31] = 0x99
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	baseT := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)

	mac := newVFSSyncNode(t, "mac", cloud, mk, baseT, 0, 0, 0, 0)
	win := newVFSSyncNode(t, "winlab", cloud, mk, baseT.Add(2*time.Hour), 0, 0, 0, 0)
	lin := newVFSSyncNode(t, "linux", cloud, mk, baseT.Add(-4*time.Hour), 0, 0, 0, 0)
	nodes := []*vfsSyncNode{mac, win, lin}

	// A. Create /proj/sub/main.go on mac -> sync -> concurrent dir rename (mac) + file edit (win) -> 0 conflicts!
	projDir, err := mac.fs.Mkdir(1, "proj", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	subDir, err := mac.fs.Mkdir(projDir.Ino, "sub", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	writeFileVFS(t, ctx, mac.fs, subDir.Ino, "main.go", []byte("package main // v0"))
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)

	// Offline: mac renames /proj -> /proj_v2; win edits /proj/sub/main.go!
	if err := mac.fs.Rename(1, "proj", 1, "proj_v2"); err != nil {
		t.Fatal(err)
	}
	winMain, err := win.fs.LookupPath("/proj/sub/main.go")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := win.fs.WriteAt(ctx, winMain.Ino, []byte("package main // v1 edited on winlab"), 0); err != nil {
		t.Fatal(err)
	}
	win.fs.CloseFile(winMain.Ino)

	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)

	// Cold read on linux after Evict("/")!
	_, _, _ = lin.fs.Evict("/")
	if got := string(readFileByPathVFS(t, ctx, lin.fs, "/proj_v2/sub/main.go")); got != "package main // v1 edited on winlab" {
		t.Fatalf("unexpected /proj_v2/sub/main.go on linux: %q", got)
	}
	if len(lin.fs.SyncConflicts()) != 0 {
		t.Fatalf("expected 0 conflicts after disjoint rename + edit, got %+v", lin.fs.SyncConflicts())
	}

	// B. ACTIVE OPEN WriteHandle vs REMOTE CONCURRENT EDIT!
	macMain, err := mac.fs.LookupPath("/proj_v2/sub/main.go")
	if err != nil {
		t.Fatal(err)
	}
	wh, err := mac.fs.OpenWrite(ctx, macMain.Ino)
	if err != nil {
		t.Fatalf("mac OpenWrite: %v", err)
	}
	if _, err := wh.WriteAt([]byte("package main // active-handle-edit-mac-part1 "), 0); err != nil {
		t.Fatal(err)
	}

	// While mac's WriteHandle is STILL OPEN, win edits and pushes a newer revision of main.go!
	winMain2, _ := win.fs.LookupPath("/proj_v2/sub/main.go")
	if err := win.fs.Truncate(ctx, winMain2.Ino, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := win.fs.WriteAt(ctx, winMain2.Ino, []byte("package main // remote-edit-while-mac-handle-open"), 0); err != nil {
		t.Fatal(err)
	}
	win.fs.CloseFile(winMain2.Ino)
	if _, err := win.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}

	// mac pulls win's remote edit WHILE mac's WriteHandle is STILL OPEN -> MUST NOT corrupt wh or lose keystrokes!
	if _, err := mac.fs.SyncPull(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := wh.WriteAt([]byte("part2-never-lost!"), int64(len("package main // active-handle-edit-mac-part1 "))); err != nil {
		t.Fatal(err)
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}

	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)

	// Verify BOTH mac's active-handle edit AND win's remote edit survived (1 primary + 1 conflict copy)!
	conflicts := win.fs.SyncConflicts()
	if len(conflicts) != 1 || conflicts[0].Kind != "content" {
		t.Fatalf("expected 1 content conflict from active WriteHandle vs remote edit, got %+v", conflicts)
	}
	subEntries, err := win.fs.ReadDir(func() int64 { n, _ := win.fs.LookupPath("/proj_v2/sub"); return n.Ino }())
	if err != nil || len(subEntries) != 2 {
		t.Fatalf("expected 2 entries in /proj_v2/sub (primary + conflict), got %d err=%v", len(subEntries), err)
	}
	seenPayloads := make(map[string]bool)
	for _, se := range subEntries {
		b := readFileByPathVFS(t, ctx, win.fs, "/proj_v2/sub/"+se.Name)
		seenPayloads[string(b)] = true
	}
	if !seenPayloads["package main // active-handle-edit-mac-part1 part2-never-lost!"] ||
		!seenPayloads["package main // remote-edit-while-mac-handle-open"] {
		t.Fatalf("lost edit in active WriteHandle conflict: got=%v", seenPayloads)
	}

	// Resolve conflict naturally by UNLINKING the conflict file on winlab (like deleting in Explorer)!
	cPath := conflicts[0].Path
	cParent, _ := win.fs.LookupPath(filepath.ToSlash(filepath.Dir(cPath)))
	if err := win.fs.Unlink(cParent.Ino, filepath.Base(cPath)); err != nil {
		t.Fatalf("Unlink conflict copy %s: %v", cPath, err)
	}
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	if len(mac.fs.SyncConflicts()) != 0 {
		t.Fatalf("expected 0 conflicts after unlinking conflict copy, got %+v", mac.fs.SyncConflicts())
	}

	// C. Option A Concurrent Same-Name Dir Auto-Merge + Merged Dir Rename!
	mDocs, _ := mac.fs.Mkdir(1, "docs", 0o755)
	writeFileVFS(t, ctx, mac.fs, mDocs.Ino, "mac.txt", []byte("from-mac"))
	wDocs, _ := win.fs.Mkdir(1, "docs", 0o755)
	writeFileVFS(t, ctx, win.fs, wDocs.Ino, "win.txt", []byte("from-win"))
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	if got := string(readFileByPathVFS(t, ctx, lin.fs, "/docs/mac.txt")); got != "from-mac" {
		t.Fatalf("Option A merge missing /docs/mac.txt: %q", got)
	}
	if got := string(readFileByPathVFS(t, ctx, lin.fs, "/docs/win.txt")); got != "from-win" {
		t.Fatalf("Option A merge missing /docs/win.txt: %q", got)
	}
	if err := mac.fs.Rename(1, "docs", 1, "docs_merged"); err != nil {
		t.Fatal(err)
	}
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)

	// D. Deletion Torture: win runs atomic RemovePath("/proj_v2", true) while mac offline creates /proj_v2/survivor.txt!
	if _, err := win.fs.RemovePath("/proj_v2", true); err != nil {
		t.Fatal(err)
	}
	macProj2, _ := mac.fs.LookupPath("/proj_v2")
	writeFileVFS(t, ctx, mac.fs, macProj2.Ino, "survivor.txt", []byte("must-survive-rm-rf"))
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)
	if got := string(readFileByPathVFS(t, ctx, win.fs, "/proj_v2/survivor.txt")); got != "must-survive-rm-rf" {
		t.Fatalf("resurrected /proj_v2/survivor.txt mismatch: %q", got)
	}
	if _, err := win.fs.LookupPath("/proj_v2/sub/main.go"); err == nil {
		t.Fatal("untouched /proj_v2/sub/main.go should have stayed deleted!")
	}

	// E. Data-Before-Journal: local temp churn created & deleted before FlushAll emits 0 journal ops!
	beforeOps := mac.fs.SyncStatus().OpSeq
	for i := 0; i < 20; i++ {
		nm := fmt.Sprintf("tmp_%d.o", i)
		writeFileVFS(t, ctx, mac.fs, 1, nm, bytes.Repeat([]byte("T"), 4096))
		if err := mac.fs.Unlink(1, nm); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := mac.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}
	if afterOps := mac.fs.SyncStatus().OpSeq; afterOps != beforeOps {
		t.Fatalf("local temp churn leaked %d ops into cloud journal (expected 0)!", afterOps-beforeOps)
	}

	// F. Write Checkpoint -> Restart mac from persisted meta.db -> Join brand-new 4th node cold!
	if _, err := mac.fs.WriteSyncCheckpoint(ctx); err != nil {
		t.Fatalf("WriteSyncCheckpoint: %v", err)
	}
	mac.restart(t, 0, 0, 0, 0)
	fresh := newVFSSyncNode(t, "fresh-node", cloud, mk, baseT.Add(6*time.Hour), 0, 0, 0, 0)
	if _, err := fresh.fs.SyncPull(ctx); err != nil {
		t.Fatalf("fresh SyncPull: %v", err)
	}
	allFour := append(nodes, fresh)
	assertAllNodesIdentical(t, ctx, allFour)
}

// End-to-End Multi-VFS Test 2: Multi-Device Safe GC + Offline Dedup Guard!
func TestVFSSync02_MultiDeviceGCAuditAndOfflineDedupRecovery(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[0] = 0x22
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	baseT := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)

	devA := newVFSSyncNode(t, "mac", cloud, mk, baseT, 14*24*time.Hour, 24*time.Hour, 24*time.Hour, 12*time.Hour)
	devB := newVFSSyncNode(t, "winlab", cloud, mk, baseT, 14*24*time.Hour, 24*time.Hour, 24*time.Hour, 12*time.Hour)
	nodes := []*vfsSyncNode{devA, devB}

	keepData := bytes.Repeat([]byte("KEEP-LIVE-DATA-"), 2048)
	sharedData := bytes.Repeat([]byte("SHARED-GC-DATA-"), 2048)
	// Write into two separate flushed packs so shared.bin has its own pack!
	writeFileVFS(t, ctx, devA.fs, 1, "keep.bin", keepData)
	if err := devA.fs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	writeFileVFS(t, ctx, devA.fs, 1, "shared.bin", sharedData)
	syncAllNodes(t, ctx, nodes)

	// devB reads shared.bin into its local SSD cache, then stops syncing (goes offline)!
	if got := readFileByPathVFS(t, ctx, devB.fs, "/shared.bin"); !bytes.Equal(got, sharedData) {
		t.Fatal("devB read shared.bin mismatch")
	}

	// devA deletes shared.bin and pushes!
	if err := devA.fs.Unlink(1, "shared.bin"); err != nil {
		t.Fatal(err)
	}
	if _, err := devA.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}

	// Immediately: RunGC on devA MUST protect shared.bin's pack because active devB hasn't observed the delete!
	rep1, err := devA.fs.RunGC(ctx, GCOptions{DryRun: false, AllowRepack: false, Permanent: true, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("RunGC early: %v", err)
	}
	if rep1.DeadPacks != 0 || rep1.SkippedGrace == 0 {
		t.Fatalf("expected multi-device GC to skip unstabilized dead pack, got %+v", rep1)
	}

	// Fast-forward 20 days (> DeviceActiveTTL=14d): devA can now Phase-1 tombstone & trash shared.bin's pack!
	devA.advance(20 * 24 * time.Hour)
	devB.advance(20 * 24 * time.Hour)
	rep2, err := devA.fs.RunGC(ctx, GCOptions{DryRun: false, AllowRepack: false, Permanent: true, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("RunGC after DeviceActiveTTL: %v", err)
	}
	if rep2.DeadPacks != 1 {
		t.Fatalf("expected 1 dead pack tombstoned after DeviceActiveTTL, got %+v", rep2)
	}

	// Meanwhile offline devB (20 days since lastPullAt > DedupLeaseTTL=12h!) writes reborn.bin with EXACT SAME bytes as shared.bin!
	// Offline Dedup Guard MUST prevent deduping against devA's tombstoned pack and upload a fresh pack!
	writeFileVFS(t, ctx, devB.fs, 1, "reborn.bin", sharedData)
	syncAllNodes(t, ctx, nodes)
	assertAllNodesIdentical(t, ctx, nodes)

	// Evict devA's cache and cold-read BOTH /keep.bin and /reborn.bin -> 100% SHA-256 bit-exact!
	_, _, _ = devA.fs.Evict("/")
	if got := readFileByPathVFS(t, ctx, devA.fs, "/reborn.bin"); !bytes.Equal(got, sharedData) {
		t.Fatal("devA cold read of /reborn.bin failed after multi-device GC!")
	}
	if got := readFileByPathVFS(t, ctx, devA.fs, "/keep.bin"); !bytes.Equal(got, keepData) {
		t.Fatal("devA cold read of /keep.bin failed after multi-device GC!")
	}
}

// End-to-End Multi-VFS Test 3: High-Concurrency VFS + Background SyncNow Storm under -race!
func TestVFSSync03_HighConcurrencyVFSPlusSyncStorm(t *testing.T) {
	ctx := context.Background()
	var mk [32]byte
	mk[0] = 0x33
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	baseT := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)

	n1 := newVFSSyncNode(t, "mac", cloud, mk, baseT, 0, 0, 0, 0)
	n2 := newVFSSyncNode(t, "winlab", cloud, mk, baseT.Add(time.Minute), 0, 0, 0, 0)
	n3 := newVFSSyncNode(t, "linux", cloud, mk, baseT.Add(-time.Minute), 0, 0, 0, 0)
	nodes := []*vfsSyncNode{n1, n2, n3}

	// Shared initial directory
	_, _ = n1.fs.Mkdir(1, "work", 0o755)
	syncAllNodes(t, ctx, nodes)

	iters := 25
	if !testing.Short() {
		iters = 60
	}

	var wg sync.WaitGroup
	for idx, nd := range nodes {
		wg.Add(1)
		go func(id int, node *vfsSyncNode) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(7000 + id*97)))
			for step := 0; step < iters; step++ {
				workDir, err := node.fs.LookupPath("/work")
				if err != nil {
					_, _ = node.fs.SyncNow(ctx, false)
					continue
				}
				switch rng.Intn(6) {
				case 0, 1: // Create or overwrite a shared/private file
					name := fmt.Sprintf("f_%d.txt", rng.Intn(6))
					payload := []byte(fmt.Sprintf("node=%s step=%d r=%d", node.name, step, rng.Intn(100)))
					if existing, err := node.fs.Lookup(workDir.Ino, name); err == nil && existing.Kind == meta.KindFile {
						if wh, werr := node.fs.OpenWrite(ctx, existing.Ino); werr == nil {
							_ = wh.Truncate(0)
							_, _ = wh.WriteAt(payload, 0)
							_ = wh.Close()
						}
					} else {
						if fn, cerr := node.fs.CreateFile(workDir.Ino, name, 0o644); cerr == nil {
							_, _ = node.fs.WriteAt(ctx, fn.Ino, payload, 0)
							node.fs.CloseFile(fn.Ino)
						}
					}
				case 2: // Create nested dir + file
					subName := fmt.Sprintf("sub_%d", rng.Intn(3))
					sub, err := node.fs.Lookup(workDir.Ino, subName)
					if err != nil {
						sub, err = node.fs.Mkdir(workDir.Ino, subName, 0o755)
					}
					if err == nil && sub.Kind == meta.KindDir {
						fn, cerr := node.fs.CreateFile(sub.Ino, fmt.Sprintf("k_%d_%d.txt", id, step), 0o644)
						if cerr == nil {
							_, _ = node.fs.WriteAt(ctx, fn.Ino, []byte("nested-payload"), 0)
							node.fs.CloseFile(fn.Ino)
						}
					}
				case 3: // Unlink a random file in /work
					_ = node.fs.Unlink(workDir.Ino, fmt.Sprintf("f_%d.txt", rng.Intn(6)))
				case 4: // Rename a file inside /work
					_ = node.fs.Rename(workDir.Ino, fmt.Sprintf("f_%d.txt", rng.Intn(6)), workDir.Ino, fmt.Sprintf("f_%d.txt", rng.Intn(6)))
				case 5: // Live SyncNow concurrently with other nodes writing!
					_, _ = node.fs.SyncNow(ctx, step%2 == 0)
				}
			}
		}(idx, nd)
	}
	wg.Wait()

	// Final convergence & cold-read verification across all 3 full VFS nodes!
	syncAllNodes(t, ctx, nodes)
	for _, nd := range nodes {
		_, _, _ = nd.fs.Evict("/")
	}
	assertAllNodesIdentical(t, ctx, nodes)
}
