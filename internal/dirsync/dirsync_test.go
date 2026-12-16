package dirsync

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	mathrand "math/rand"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/vfs"
)

func testKey(seed byte) [32]byte {
	var k [32]byte
	for i := range k {
		k[i] = seed + byte(i)
	}
	return k
}

type simClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newSimClock(start time.Time) *simClock { return &simClock{cur: start} }
func (c *simClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}
func (c *simClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.mu.Unlock()
}

func mustWriteFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func mustReadFile(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(b)
}

func treeSnapshot(t *testing.T, root string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	var walk func(abs, rel string)
	walk = func(abs, rel string) {
		entries, err := os.ReadDir(abs)
		if err != nil {
			t.Fatalf("readdir %s: %v", abs, err)
		}
		for _, e := range entries {
			name := e.Name()
			if name == stagingDirName || name == ".DS_Store" || name == "Thumbs.db" {
				continue
			}
			r := name
			if rel != "" {
				r = rel + "/" + name
			}
			p := filepath.Join(abs, name)
			fi, err := os.Lstat(p)
			if err != nil {
				t.Fatalf("lstat %s: %v", p, err)
			}
			switch {
			case fi.Mode()&os.ModeSymlink != 0:
				target, err := os.Readlink(p)
				if err != nil {
					t.Fatalf("readlink %s: %v", p, err)
				}
				out[r] = "L:" + target
			case fi.IsDir():
				out[r] = "D"
				walk(p, r)
			default:
				b, err := os.ReadFile(p)
				if err != nil {
					t.Fatalf("read %s: %v", p, err)
				}
				sum := sha256.Sum256(b)
				out[r] = fmt.Sprintf("F:%d:%s", len(b), hex.EncodeToString(sum[:8]))
			}
		}
	}
	walk(root, "")
	return out
}

func assertTreesEqual(t *testing.T, labelA, dirA, labelB, dirB string) {
	t.Helper()
	a := treeSnapshot(t, dirA)
	b := treeSnapshot(t, dirB)
	if len(a) != len(b) {
		t.Fatalf("tree count mismatch %s (%d) vs %s (%d)\n%s: %v\n%s: %v", labelA, len(a), labelB, len(b), labelA, a, labelB, b)
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || va != vb {
			t.Fatalf("tree mismatch at %q: %s=%q vs %s=%q\n%s: %v\n%s: %v", k, labelA, va, labelB, vb, labelA, a, labelB, b)
		}
	}
	// Ensure staging tmp dir never leaks behind after sync.
	for _, dir := range []string{dirA, dirB} {
		if entries, err := os.ReadDir(filepath.Join(dir, stagingDirName)); err == nil && len(entries) > 0 {
			t.Fatalf("leaked staging files in %s: %d", dir, len(entries))
		}
	}
}

func newTestPeer(t *testing.T, cloud store.Backend, mk [32]byte, devID string, clk *simClock, folders []FolderConfig) *Manager {
	t.Helper()
	cfg := DefaultConfig(t.TempDir(), mk)
	cfg.DeviceID = devID
	cfg.ChunkSize = 64 * 1024 // 64 KiB chunks in tests so multi-chunk streaming is exercised fast
	cfg.TargetPackSize = 256 * 1024
	if clk != nil {
		cfg.NowFn = clk.Now
	}
	cfg.PackGrace = time.Hour
	cfg.TombstoneGrace = time.Hour
	cfg.DeviceActiveTTL = 24 * time.Hour
	m, err := NewManager(cfg, cloud, folders)
	if err != nil {
		t.Fatalf("NewManager(%s): %v", devID, err)
	}
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func TestDirSync01_BidirectionalMultiDeviceConvergenceAndRenames(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x11)
	dirA, dirB, dirC := t.TempDir(), t.TempDir(), t.TempDir()

	devA := newTestPeer(t, cloud, mk, "mac-a", nil, []FolderConfig{{ID: "notes", LocalDir: dirA, RemotePrefix: "/notes", Mode: ModeBidirectional}})
	devB := newTestPeer(t, cloud, mk, "win-b", nil, []FolderConfig{{ID: "notes", LocalDir: dirB, RemotePrefix: "/notes", Mode: ModeBidirectional}})
	devC := newTestPeer(t, cloud, mk, "lin-c", nil, []FolderConfig{{ID: "notes", LocalDir: dirC, RemotePrefix: "/notes", Mode: ModeBidirectional}})

	// 1. Multi-chunk binary (> 3 chunks), empty file, nested tree on devA.
	big := make([]byte, 210*1024)
	_, _ = rand.Read(big)
	mustWriteFile(t, filepath.Join(dirA, "big.bin"), big)
	mustWriteFile(t, filepath.Join(dirA, "empty.txt"), nil)
	mustWriteFile(t, filepath.Join(dirA, "README.md"), []byte("hello-readme"))
	for i := 0; i < 10; i++ {
		mustWriteFile(t, filepath.Join(dirA, "project", fmt.Sprintf("f%02d.txt", i)), []byte(fmt.Sprintf("payload-%d", i)))
	}
	if runtime.GOOS != "windows" {
		if err := os.Symlink("README.md", filepath.Join(dirA, "readme.link")); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devC.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	assertTreesEqual(t, "A", dirA, "B", dirB)
	assertTreesEqual(t, "A", dirA, "C", dirC)

	// Verify zero echo / ping-pong on steady state.
	repIdle, err := devB.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if repIdle.PushedOps != 0 || repIdle.Folders[0].UploadedPacks != 0 || repIdle.Folders[0].RemoteApplied != 0 {
		t.Fatalf("expected zero echo on steady state, got %+v", repIdle)
	}

	// 2. Rename directory project -> archive/project AND edit 1 file inside it on devA.
	if err := os.MkdirAll(filepath.Join(dirA, "archive"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dirA, "project"), filepath.Join(dirA, "archive", "project")); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(dirA, "archive", "project", "f03.txt"), []byte("edited-after-move"))

	repA, err := devA.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if repA.Folders[0].LocalMoved < 1 || repA.Folders[0].LocalDeleted != 0 {
		t.Fatalf("expected dir move without delete, got %+v", repA.Folders[0])
	}
	repB, err := devB.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if repB.Folders[0].RemoteMoved < 1 {
		t.Fatalf("expected remote dir move on devB, got %+v", repB.Folders[0])
	}
	if _, err := devC.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	assertTreesEqual(t, "A", dirA, "B", dirB)
	assertTreesEqual(t, "A", dirA, "C", dirC)

	// 3. Case-only rename on file (README.md -> readme.md) AND directory (Docs -> docs)!
	mustWriteFile(t, filepath.Join(dirA, "Docs", "guide.txt"), []byte("guide-v1"))
	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}

	// Two-step local case-only rename so it works identically on macOS APFS, Linux, and Windows NTFS.
	tmpRename := filepath.Join(dirA, ".tmp-case-1")
	if err := os.Rename(filepath.Join(dirA, "README.md"), tmpRename); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpRename, filepath.Join(dirA, "readme.md")); err != nil {
		t.Fatal(err)
	}
	tmpDirRename := filepath.Join(dirA, ".tmp-case-dir")
	if err := os.Rename(filepath.Join(dirA, "Docs"), tmpDirRename); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmpDirRename, filepath.Join(dirA, "docs")); err != nil {
		t.Fatal(err)
	}

	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devC.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	assertTreesEqual(t, "A", dirA, "B", dirB)
	assertTreesEqual(t, "A", dirA, "C", dirC)
	if got := mustReadFile(t, filepath.Join(dirB, "readme.md")); got != "hello-readme" {
		t.Fatalf("case-only rename content mismatch on B: %q", got)
	}

	// 4. Swap cycle (a.txt <-> b.txt) AND File <-> Dir type swap (foo file <-> foo/inner.txt dir)!
	mustWriteFile(t, filepath.Join(dirA, "a.txt"), []byte("AAA"))
	mustWriteFile(t, filepath.Join(dirA, "b.txt"), []byte("BBB"))
	mustWriteFile(t, filepath.Join(dirA, "foo"), []byte("foo-as-file"))
	mustWriteFile(t, filepath.Join(dirA, "bar", "inner.txt"), []byte("bar-as-dir"))
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})

	// Swap a <-> b on devA
	_ = os.Rename(filepath.Join(dirA, "a.txt"), filepath.Join(dirA, ".swap-tmp"))
	_ = os.Rename(filepath.Join(dirA, "b.txt"), filepath.Join(dirA, "a.txt"))
	_ = os.Rename(filepath.Join(dirA, ".swap-tmp"), filepath.Join(dirA, "b.txt"))
	// Replace file foo with dir foo/child.txt, and dir bar with file bar!
	_ = os.Remove(filepath.Join(dirA, "foo"))
	mustWriteFile(t, filepath.Join(dirA, "foo", "child.txt"), []byte("foo-now-dir"))
	_ = os.RemoveAll(filepath.Join(dirA, "bar"))
	mustWriteFile(t, filepath.Join(dirA, "bar"), []byte("bar-now-file"))

	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devC.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	assertTreesEqual(t, "A", dirA, "B", dirB)
	assertTreesEqual(t, "A", dirA, "C", dirC)
	if mustReadFile(t, filepath.Join(dirB, "a.txt")) != "BBB" || mustReadFile(t, filepath.Join(dirB, "b.txt")) != "AAA" {
		t.Fatalf("swap cycle failed on B")
	}
}

func TestDirSync02_OfflineConflictsAllResolutionWaysAndOptionAMerge(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x22)
	dirA, dirB := t.TempDir(), t.TempDir()

	devA := newTestPeer(t, cloud, mk, "dev-a", nil, []FolderConfig{{ID: "notes", LocalDir: dirA, RemotePrefix: "/notes", Mode: ModeBidirectional}})
	devB := newTestPeer(t, cloud, mk, "dev-b", nil, []FolderConfig{{ID: "notes", LocalDir: dirB, RemotePrefix: "/notes", Mode: ModeBidirectional}})

	// Seed base files
	mustWriteFile(t, filepath.Join(dirA, "meeting.md"), []byte("base-meeting"))
	mustWriteFile(t, filepath.Join(dirA, "spec.md"), []byte("base-spec"))
	mustWriteFile(t, filepath.Join(dirA, "draft.md"), []byte("base-draft"))
	mustWriteFile(t, filepath.Join(dirA, "dept", "old.txt"), []byte("old"))
	mustWriteFile(t, filepath.Join(dirA, "dept", "sub", "report.txt"), []byte("report-v0"))
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})
	assertTreesEqual(t, "A", dirA, "B", dirB)

	// Offline divergent mutations on BOTH A and B:
	// 1. Concurrent edits on meeting.md, spec.md, draft.md
	mustWriteFile(t, filepath.Join(dirA, "meeting.md"), []byte("meeting-from-A"))
	mustWriteFile(t, filepath.Join(dirB, "meeting.md"), []byte("meeting-from-B"))

	mustWriteFile(t, filepath.Join(dirA, "spec.md"), []byte("spec-from-A"))
	mustWriteFile(t, filepath.Join(dirB, "spec.md"), []byte("spec-from-B"))

	mustWriteFile(t, filepath.Join(dirA, "draft.md"), []byte("draft-from-A"))
	mustWriteFile(t, filepath.Join(dirB, "draft.md"), []byte("draft-from-B"))

	// 2. Option A concurrent mkdir team/
	mustWriteFile(t, filepath.Join(dirA, "team", "a.txt"), []byte("alpha"))
	mustWriteFile(t, filepath.Join(dirB, "team", "b.txt"), []byte("beta"))

	// 3. Edit-Wins deletion + minimal ancestor resurrection: A deletes dept/, B edits dept/sub/report.txt!
	if err := os.RemoveAll(filepath.Join(dirA, "dept")); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(dirB, "dept", "sub", "report.txt"), []byte("report-edited-by-B"))

	// Converge both peers
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	assertTreesEqual(t, "A", dirA, "B", dirB)

	// Verify Option A dir merge
	if mustReadFile(t, filepath.Join(dirA, "team", "b.txt")) != "beta" || mustReadFile(t, filepath.Join(dirB, "team", "a.txt")) != "alpha" {
		t.Fatalf("Option A concurrent mkdir failed to merge")
	}
	// Verify Edit-Wins resurrection: report.txt survived with B's edit, old.txt stayed deleted!
	if mustReadFile(t, filepath.Join(dirA, "dept", "sub", "report.txt")) != "report-edited-by-B" {
		t.Fatalf("Edit-Wins failed to resurrect dept/sub/report.txt on A")
	}
	if _, err := os.Stat(filepath.Join(dirA, "dept", "old.txt")); !os.IsNotExist(err) {
		t.Fatalf("untouched dept/old.txt should remain deleted")
	}

	// Verify all 3 conflicts exist on disk
	confs, err := devA.Conflicts("/notes")
	if err != nil || len(confs) != 3 {
		t.Fatalf("expected 3 conflicts, got %d (%+v, err=%v)", len(confs), confs, err)
	}
	findConfRel := func(prefix string) string {
		for _, c := range confs {
			rel, ok := StripVaultPrefix("/notes", c.Path)
			if ok && strings.HasPrefix(rel, prefix) {
				return rel
			}
		}
		t.Fatalf("missing conflict with prefix %q in %+v", prefix, confs)
		return ""
	}

	// Resolution Way 1: Delete conflict copy for meeting.md on devB
	meetingConf := findConfRel("meeting ")
	if err := os.Remove(filepath.Join(dirB, filepath.FromSlash(meetingConf))); err != nil {
		t.Fatal(err)
	}

	// Resolution Way 2: Atomic overwrite-rename conflict copy onto primary spec.md on devA!
	specConf := findConfRel("spec ")
	specConfBytes := mustReadFile(t, filepath.Join(dirA, filepath.FromSlash(specConf)))
	if err := replaceFileAtomic(filepath.Join(dirA, filepath.FromSlash(specConf)), filepath.Join(dirA, "spec.md")); err != nil {
		t.Fatal(err)
	}

	// Resolution Way 3: Edit conflict copy of draft.md in place on devA!
	draftConf := findConfRel("draft ")
	mustWriteFile(t, filepath.Join(dirA, filepath.FromSlash(draftConf)), []byte("user-edited-conflict-copy"))

	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	assertTreesEqual(t, "A", dirA, "B", dirB)

	// Zero unresolved conflicts remaining!
	confsAfter, _ := devA.Conflicts("/notes")
	if len(confsAfter) != 0 {
		t.Fatalf("expected 0 unresolved conflicts after all 3 resolutions, got %+v", confsAfter)
	}
	// Way 2 kept conflict copy's exact bytes on BOTH machines!
	if got := mustReadFile(t, filepath.Join(dirB, "spec.md")); got != specConfBytes {
		t.Fatalf("Way 2 overwrite-rename mismatch on B: got %q want %q", got, specConfBytes)
	}
	// Way 3 preserved the user's in-place edits to the conflict copy as a real standalone file!
	if got := mustReadFile(t, filepath.Join(dirB, filepath.FromSlash(draftConf))); got != "user-edited-conflict-copy" {
		t.Fatalf("Way 3 edited conflict copy lost on B: got %q", got)
	}
}

func TestDirSync03_FirstTimeNonEmptyFolderJoinBootstrap(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x33)
	dirA, dirB := t.TempDir(), t.TempDir()

	devA := newTestPeer(t, cloud, mk, "dev-a", nil, []FolderConfig{{ID: "docs", LocalDir: dirA, RemotePrefix: "/docs", Mode: ModeBidirectional}})
	mustWriteFile(t, filepath.Join(dirA, "same.txt"), []byte("identical-content-12345"))
	mustWriteFile(t, filepath.Join(dirA, "diff.txt"), []byte("version-from-A"))
	mustWriteFile(t, filepath.Join(dirA, "only-a.txt"), []byte("only-on-A"))
	mustWriteFile(t, filepath.Join(dirA, "shared", "a.txt"), []byte("sa"))
	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}

	// Pre-populate dirB BEFORE devB ever joins the vault!
	mustWriteFile(t, filepath.Join(dirB, "same.txt"), []byte("identical-content-12345"))
	mustWriteFile(t, filepath.Join(dirB, "diff.txt"), []byte("version-from-B"))
	mustWriteFile(t, filepath.Join(dirB, "only-b.txt"), []byte("only-on-B"))
	mustWriteFile(t, filepath.Join(dirB, "shared", "b.txt"), []byte("sb"))

	devB := newTestPeer(t, cloud, mk, "dev-b", nil, []FolderConfig{{ID: "docs", LocalDir: dirB, RemotePrefix: "/docs", Mode: ModeBidirectional}})
	repB, err := devB.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	assertTreesEqual(t, "A", dirA, "B", dirB)

	// Verify only-a, only-b, shared/a, shared/b, same.txt ALL survived with zero loss
	if mustReadFile(t, filepath.Join(dirB, "only-a.txt")) != "only-on-A" ||
		mustReadFile(t, filepath.Join(dirA, "only-b.txt")) != "only-on-B" ||
		mustReadFile(t, filepath.Join(dirB, "shared", "a.txt")) != "sa" ||
		mustReadFile(t, filepath.Join(dirA, "shared", "b.txt")) != "sb" {
		t.Fatalf("bootstrap lost files")
	}

	// Verify diff.txt produced 1 conflict preserving BOTH "version-from-A" and "version-from-B"!
	confs, _ := devB.Conflicts("/docs")
	if len(confs) != 1 || repB.Folders[0].Conflicts != 1 {
		t.Fatalf("expected exactly 1 bootstrap conflict (on diff.txt), got %+v", confs)
	}
	confRel, _ := StripVaultPrefix("/docs", confs[0].Path)
	got1 := mustReadFile(t, filepath.Join(dirB, "diff.txt"))
	got2 := mustReadFile(t, filepath.Join(dirB, filepath.FromSlash(confRel)))
	pair := []string{got1, got2}
	sort.Strings(pair)
	if pair[0] != "version-from-A" || pair[1] != "version-from-B" {
		t.Fatalf("bootstrap conflict did not preserve both versions: %v", pair)
	}
}

func TestDirSync04_TOCTOUMidSyncLocalEditNeverLost(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x44)
	dirA, dirB := t.TempDir(), t.TempDir()

	devA := newTestPeer(t, cloud, mk, "dev-a", nil, []FolderConfig{{ID: "notes", LocalDir: dirA, RemotePrefix: "/notes", Mode: ModeBidirectional}})
	devB := newTestPeer(t, cloud, mk, "dev-b", nil, []FolderConfig{{ID: "notes", LocalDir: dirB, RemotePrefix: "/notes", Mode: ModeBidirectional}})

	mustWriteFile(t, filepath.Join(dirA, "live.txt"), []byte("v0"))
	mustWriteFile(t, filepath.Join(dirA, "del_me.txt"), []byte("del-v0"))
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})

	// devB modifies live.txt AND deletes del_me.txt and pushes.
	mustWriteFile(t, filepath.Join(dirB, "live.txt"), []byte("remote-v1"))
	_ = os.Remove(filepath.Join(dirB, "del_me.txt"))
	_, _ = devB.SyncOnce(ctx, SyncOptions{})

	// Simulate devA pulling remote ops WITHOUT scanning local disk first, while user JUST edited BOTH files on disk!
	if _, err := devA.Engine().Pull(ctx); err != nil {
		t.Fatal(err)
	}
	// Mutate live.txt and del_me.txt on dirA after baseline was recorded (simulating mid-sync edit right before Materialize!)
	time.Sleep(15 * time.Millisecond)
	mustWriteFile(t, filepath.Join(dirA, "live.txt"), []byte("local-mid-sync-edit"))
	mustWriteFile(t, filepath.Join(dirA, "del_me.txt"), []byte("local-mid-sync-resurrect"))

	// Directly invoke materializeBidirectional against stale baseline -> MUST refuse to clobber either file & return needRescan=true!
	bl, err := devA.state.LoadBaseline("notes")
	if err != nil {
		t.Fatal(err)
	}
	fetcher := newBlobFetcher(mk, cloud, devA.blobCache, 2)
	var rep FolderReport
	needRescan, err := materializeBidirectional(ctx, devA.Folders()[0], devA.Engine(), fetcher, nil, bl, devA.Engine().Project(), &rep)
	if err != nil {
		t.Fatal(err)
	}
	if !needRescan {
		t.Fatalf("expected needRescan=true when local files changed mid-sync")
	}
	if mustReadFile(t, filepath.Join(dirA, "live.txt")) != "local-mid-sync-edit" {
		t.Fatalf("TOCTOU guard failed: live.txt was overwritten!")
	}
	if mustReadFile(t, filepath.Join(dirA, "del_me.txt")) != "local-mid-sync-resurrect" {
		t.Fatalf("TOCTOU guard failed: del_me.txt was deleted!")
	}

	// Now normal SyncOnce completes convergence safely keeping BOTH edits!
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})
	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	assertTreesEqual(t, "A", dirA, "B", dirB)
	if mustReadFile(t, filepath.Join(dirB, "del_me.txt")) != "local-mid-sync-resurrect" {
		t.Fatalf("Edit-Wins resurrection after TOCTOU failed on B")
	}
}

func TestDirSync05_SubpathIsolationAndCrossModeInteroperabilityWithVFS(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x55)

	// Device A manages TWO folders on ONE vault: /notes (bidirectional) + /backups/photos (one-way backup)
	notesA := t.TempDir()
	photosA := t.TempDir()
	notesB := t.TempDir()

	devA := newTestPeer(t, cloud, mk, "dir-a", nil, []FolderConfig{
		{ID: "notes", LocalDir: notesA, RemotePrefix: "/notes", Mode: ModeBidirectional},
		{ID: "photos", LocalDir: photosA, RemotePrefix: "/backups/photos", Mode: ModeBackup, BackupPolicy: PolicyMirror, AutoSnapshot: true},
	})
	devB := newTestPeer(t, cloud, mk, "dir-b", nil, []FolderConfig{
		{ID: "notes", LocalDir: notesB, RemotePrefix: "/notes", Mode: ModeBidirectional},
	})

	// Mount a real Stage-3 VFS instance on the EXACT SAME cloud vault!
	vfsDir := t.TempDir()
	m, err := meta.Open(filepath.Join(vfsDir, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(vfsDir, "stg"), filepath.Join(vfsDir, "cache"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	vcfg := vfs.DefaultConfig()
	vcfg.SyncEnabled = true
	vcfg.DeviceID = "vfs-c"
	pcfg := pack.DefaultConfig()
	pcfg.ChunkSize = 64 * 1024
	pcfg.TargetPackSize = 256 * 1024
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	hfs := vfs.New(vcfg, pcfg, mk, m, c, cloud)
	hfs.Start(ctx)
	defer hfs.Stop()

	// Write shared 128 KiB payload to BOTH notesA AND photosA -> verify cross-folder vault deduplication!
	sharedPayload := bytes.Repeat([]byte("HOLLOW-CROSS-FOLDER-DEDUP-"), 5000)
	mustWriteFile(t, filepath.Join(notesA, "shared.bin"), sharedPayload)
	mustWriteFile(t, filepath.Join(photosA, "copy.bin"), sharedPayload)

	repA, err := devA.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if repA.Folders[1].DedupSavedBytes < int64(len(sharedPayload)) {
		t.Fatalf("expected cross-folder dedup saving >= %d bytes, got %d", len(sharedPayload), repA.Folders[1].DedupSavedBytes)
	}

	// Sync devB (/notes only) -> sees shared.bin, NEVER sees /backups/photos!
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	assertTreesEqual(t, "notesA", notesA, "notesB", notesB)
	if _, err := os.Stat(filepath.Join(notesB, "copy.bin")); !os.IsNotExist(err) {
		t.Fatalf("subpath isolation broken: photos leaked into notesB")
	}

	// Sync VFS -> VFS sees BOTH /notes/shared.bin AND /backups/photos/copy.bin!
	if _, err := hfs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}
	readVFS := func(p string) []byte {
		n, err := hfs.LookupPath(p)
		if err != nil {
			t.Fatalf("vfs lookup %s: %v", p, err)
		}
		buf := make([]byte, n.Size)
		nr, err := hfs.ReadAt(ctx, n.Ino, buf, 0)
		if err != nil {
			t.Fatalf("vfs read %s: %v", p, err)
		}
		return buf[:nr]
	}
	if !bytes.Equal(readVFS("/notes/shared.bin"), sharedPayload) {
		t.Fatalf("VFS readback of /notes/shared.bin mismatch")
	}
	if !bytes.Equal(readVFS("/backups/photos/copy.bin"), sharedPayload) {
		t.Fatalf("VFS readback of /backups/photos/copy.bin mismatch")
	}

	// Write a brand-new file inside VFS under /notes/from_vfs.txt -> verify it materializes natively in notesA & notesB!
	notesNode, err := hfs.LookupPath("/notes")
	if err != nil {
		t.Fatal(err)
	}
	fn, err := hfs.CreateFile(notesNode.Ino, "from_vfs.txt", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	wh, err := hfs.OpenWrite(ctx, fn.Ino)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wh.WriteAt([]byte("written-inside-virtual-drive"), 0); err != nil {
		t.Fatal(err)
	}
	if err := wh.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := hfs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}

	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if mustReadFile(t, filepath.Join(notesA, "from_vfs.txt")) != "written-inside-virtual-drive" ||
		mustReadFile(t, filepath.Join(notesB, "from_vfs.txt")) != "written-inside-virtual-drive" {
		t.Fatalf("VFS -> native dirsync interop failed")
	}
}

func TestDirSync06_OneWayBackupMirrorAndAppendOnlyAndSnapshotsAndRestore(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x66)
	clk := newSimClock(time.Date(2026, 12, 17, 1, 0, 0, 0, time.UTC))

	srcMirror := t.TempDir()
	srcAppend := t.TempDir()

	bkp := newTestPeer(t, cloud, mk, "backup-host", clk, []FolderConfig{
		{ID: "proj", LocalDir: srcMirror, RemotePrefix: "/backups/proj", Mode: ModeBackup, BackupPolicy: PolicyMirror, AutoSnapshot: true},
		{ID: "photos", LocalDir: srcAppend, RemotePrefix: "/backups/photos", Mode: ModeBackup, BackupPolicy: PolicyAppendOnly, AutoSnapshot: true},
	})

	// V1 state
	mustWriteFile(t, filepath.Join(srcMirror, "a.txt"), []byte("a-v1"))
	mustWriteFile(t, filepath.Join(srcMirror, "b.txt"), []byte("b-v1"))
	mustWriteFile(t, filepath.Join(srcAppend, "p1.jpg"), []byte("photo-1"))
	mustWriteFile(t, filepath.Join(srcAppend, "p2.jpg"), []byte("photo-2"))

	rep1, err := bkp.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snap1 := rep1.Folders[0].SnapshotID
	if snap1 == "" {
		t.Fatalf("expected SnapshotID on initial backup")
	}

	// Re-running with zero changes must NOT spam duplicate snapshots!
	clk.Advance(time.Minute)
	repNoop, err := bkp.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if repNoop.Folders[0].SnapshotID != "" {
		t.Fatalf("expected no duplicate snapshot on unchanged backup, got %s", repNoop.Folders[0].SnapshotID)
	}

	// Tamper with /backups/proj from ANOTHER device (delete a.txt, inject rogue.txt!)
	tamperDir := t.TempDir()
	tamper := newTestPeer(t, cloud, mk, "tamper-dev", clk, []FolderConfig{
		{ID: "t", LocalDir: tamperDir, RemotePrefix: "/backups/proj", Mode: ModeBidirectional},
	})
	_, _ = tamper.SyncOnce(ctx, SyncOptions{})
	_ = os.Remove(filepath.Join(tamperDir, "a.txt"))
	mustWriteFile(t, filepath.Join(tamperDir, "rogue.txt"), []byte("evil-cloud-file"))
	_, _ = tamper.SyncOnce(ctx, SyncOptions{})

	// Local backup source mutates: edit a.txt -> v2, delete b.txt, add c.txt; delete p1.jpg in append-only!
	clk.Advance(time.Minute)
	mustWriteFile(t, filepath.Join(srcMirror, "a.txt"), []byte("a-v2"))
	_ = os.Remove(filepath.Join(srcMirror, "b.txt"))
	mustWriteFile(t, filepath.Join(srcMirror, "c.txt"), []byte("c-v2"))
	_ = os.Remove(filepath.Join(srcAppend, "p1.jpg"))

	rep2, err := bkp.SyncOnce(ctx, SyncOptions{})
	if err != nil {
		t.Fatal(err)
	}
	snap2 := rep2.Folders[0].SnapshotID
	if snap2 == "" || snap2 == snap1 {
		t.Fatalf("expected new SnapshotID on changed backup, got %q", snap2)
	}

	// INVARIANT 1: srcMirror was NEVER touched by remote tamper (no rogue.txt, a.txt is still a-v2)!
	if _, err := os.Stat(filepath.Join(srcMirror, "rogue.txt")); !os.IsNotExist(err) {
		t.Fatalf("ONE-WAY VIOLATION: remote file leaked into backup source dir!")
	}
	if mustReadFile(t, filepath.Join(srcMirror, "a.txt")) != "a-v2" {
		t.Fatalf("ONE-WAY VIOLATION: backup source file mutated!")
	}

	// INVARIANT 2: Cloud live tree under /backups/proj strictly mirrors srcMirror (rogue.txt gone, a.txt=a-v2, c.txt=c-v2, b.txt gone)!
	_, _ = tamper.SyncOnce(ctx, SyncOptions{})
	assertTreesEqual(t, "srcMirror", srcMirror, "cloudMirror", tamperDir)

	// INVARIANT 3: Append-only kept p1.jpg safe in cloud even after local deletion!
	checkAppendDir := t.TempDir()
	checker := newTestPeer(t, cloud, mk, "check-append", clk, []FolderConfig{
		{ID: "p", LocalDir: checkAppendDir, RemotePrefix: "/backups/photos", Mode: ModeBidirectional},
	})
	_, _ = checker.SyncOnce(ctx, SyncOptions{})
	if mustReadFile(t, filepath.Join(checkAppendDir, "p1.jpg")) != "photo-1" ||
		mustReadFile(t, filepath.Join(checkAppendDir, "p2.jpg")) != "photo-2" {
		t.Fatalf("append-only backup lost locally deleted file!")
	}

	// INVARIANT 4: Brand-new blank machine restores BOTH snap1 (including deleted b.txt!) and snap2 bit-exact!
	blankMachine := newTestPeer(t, cloud, mk, "blank-restore-box", clk, nil)
	snaps, err := blankMachine.ListBackupSnapshots(ctx, "/backups/proj")
	if err != nil || len(snaps) != 2 {
		t.Fatalf("expected 2 proj snapshots, got %d (err=%v)", len(snaps), err)
	}

	rst1 := t.TempDir()
	rr1, err := blankMachine.RestoreBackupSnapshot(ctx, snap1, rst1)
	if err != nil {
		t.Fatal(err)
	}
	if rr1.RestoredFiles != 2 || mustReadFile(t, filepath.Join(rst1, "a.txt")) != "a-v1" || mustReadFile(t, filepath.Join(rst1, "b.txt")) != "b-v1" {
		t.Fatalf("snap1 restore mismatch: %+v", rr1)
	}

	rst2 := t.TempDir()
	rr2, err := blankMachine.RestoreBackupSnapshot(ctx, snap2, rst2)
	if err != nil {
		t.Fatal(err)
	}
	if rr2.RestoredFiles != 2 || mustReadFile(t, filepath.Join(rst2, "a.txt")) != "a-v2" || mustReadFile(t, filepath.Join(rst2, "c.txt")) != "c-v2" {
		t.Fatalf("snap2 restore mismatch: %+v", rr2)
	}
}

func TestDirSync07_BackupSnapshotGCPinningAndReclaim(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x77)
	clk := newSimClock(time.Date(2026, 12, 17, 2, 0, 0, 0, time.UTC))

	src := t.TempDir()
	bkp := newTestPeer(t, cloud, mk, "gc-bkp", clk, []FolderConfig{
		{ID: "arc", LocalDir: src, RemotePrefix: "/backups/arc", Mode: ModeBackup, BackupPolicy: PolicyMirror, AutoSnapshot: true},
	})
	// Add a second active peer so multi-device two-phase GC (Phase-1 tombstone -> peer observe -> Phase-2 delete) is exercised!
	peerDir := t.TempDir()
	peer := newTestPeer(t, cloud, mk, "gc-peer", clk, []FolderConfig{
		{ID: "notes", LocalDir: peerDir, RemotePrefix: "/notes", Mode: ModeBidirectional},
	})

	payload := bytes.Repeat([]byte("SNAPSHOT-PINNED-DATA-"), 2000)
	mustWriteFile(t, filepath.Join(src, "precious.bin"), payload)
	rep1, err := bkp.SyncOnce(ctx, SyncOptions{PublishHeartbt: true})
	if err != nil {
		t.Fatal(err)
	}
	snap1 := rep1.Folders[0].SnapshotID
	if _, err := peer.SyncOnce(ctx, SyncOptions{PublishHeartbt: true}); err != nil {
		t.Fatal(err)
	}

	// Delete precious.bin and sync mirror -> live CRDT tree no longer references payload, ONLY snap1 pins it!
	clk.Advance(time.Minute)
	_ = os.Remove(filepath.Join(src, "precious.bin"))
	if _, err := bkp.SyncOnce(ctx, SyncOptions{PublishHeartbt: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := peer.SyncOnce(ctx, SyncOptions{PublishHeartbt: true}); err != nil {
		t.Fatal(err)
	}

	// Advance clock well past PackGrace + TombstoneGrace and run GC -> pack MUST stay pinned by snap1!
	clk.Advance(4 * time.Hour)
	_ = bkp.Engine().PublishHeartbeat(ctx)
	_ = peer.Engine().PublishHeartbeat(ctx)
	gc1, err := bkp.RunGC(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if gc1.PinnedByBackup == 0 || gc1.TombstonedPacks != 0 || gc1.HardDeleted != 0 {
		t.Fatalf("expected backup snapshot to pin dead pack, got %+v", gc1)
	}

	// Verify snap1 STILL restores bit-exact!
	rst := t.TempDir()
	if _, err := bkp.RestoreBackupSnapshot(ctx, snap1, rst); err != nil {
		t.Fatalf("restore pinned snapshot failed: %v", err)
	}
	if got, _ := os.ReadFile(filepath.Join(rst, "precious.bin")); !bytes.Equal(got, payload) {
		t.Fatalf("restored payload mismatch")
	}

	// Now delete snap1 -> Phase 1 GC tombstones the pack (NOT hard-deleted yet because peer hasn't observed tombstone!).
	if err := bkp.DeleteBackupSnapshot(ctx, snap1); err != nil {
		t.Fatal(err)
	}
	gc2, err := bkp.RunGC(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if gc2.TombstonedPacks < 1 || gc2.HardDeleted != 0 {
		t.Fatalf("expected Phase-1 tombstone only (waiting for peer), got %+v", gc2)
	}

	// Peer pulls tombstone and publishes heartbeat; advance past TombstoneGrace -> Phase 2 physically deletes pack!
	clk.Advance(2 * time.Hour)
	if _, err := peer.SyncOnce(ctx, SyncOptions{PublishHeartbt: true}); err != nil {
		t.Fatal(err)
	}
	_ = bkp.Engine().PublishHeartbeat(ctx)
	gc3, err := bkp.RunGC(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if gc3.HardDeleted < 1 || gc3.ReclaimedBytes <= 0 {
		t.Fatalf("expected Phase-2 hard delete after peer observed tombstone + grace, got %+v", gc3)
	}

	// Re-running GC must be idempotent (0 packs left to hard delete!).
	gc4, err := bkp.RunGC(ctx, false)
	if err != nil {
		t.Fatal(err)
	}
	if gc4.HardDeleted != 0 || gc4.TombstonedPacks != 0 {
		t.Fatalf("expected idempotent GC with 0 remaining dead packs, got %+v", gc4)
	}
}

func TestDirSync08_IgnoreRulesRacyMtimeAndProcessLock(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x88)
	dirA, dirB := t.TempDir(), t.TempDir()

	dataDirA := t.TempDir()
	cfgA := DefaultConfig(dataDirA, mk)
	cfgA.DeviceID = "lock-a"
	devA, err := NewManager(cfgA, cloud, []FolderConfig{{ID: "w", LocalDir: dirA, RemotePrefix: "/w", Mode: ModeBidirectional}})
	if err != nil {
		t.Fatal(err)
	}

	// Exclusive process lock MUST reject a second Manager on the exact same DataDir!
	if dup, err := NewManager(cfgA, cloud, nil); err == nil {
		_ = dup.Close()
		t.Fatalf("expected process lock error for concurrent Manager on same DataDir")
	}
	defer devA.Close()

	devB := newTestPeer(t, cloud, mk, "lock-b", nil, []FolderConfig{{ID: "w", LocalDir: dirB, RemotePrefix: "/w", Mode: ModeBidirectional}})

	// .hollowignore itself syncs, while matched files stay strictly local!
	mustWriteFile(t, filepath.Join(dirA, ".hollowignore"), []byte("*.log\nsecret/\n"))
	mustWriteFile(t, filepath.Join(dirA, "keep.txt"), []byte("aaaa"))
	mustWriteFile(t, filepath.Join(dirA, "debug.log"), []byte("local-only-log"))
	mustWriteFile(t, filepath.Join(dirA, "secret", "key.pem"), []byte("local-only-secret"))

	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})

	if mustReadFile(t, filepath.Join(dirB, "keep.txt")) != "aaaa" {
		t.Fatalf("keep.txt missing on B")
	}
	if _, err := os.Stat(filepath.Join(dirB, ".hollowignore")); err != nil {
		t.Fatalf(".hollowignore should sync across devices: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dirB, "debug.log")); !os.IsNotExist(err) {
		t.Fatalf("ignored *.log leaked to B!")
	}
	if _, err := os.Stat(filepath.Join(dirB, "secret")); !os.IsNotExist(err) {
		t.Fatalf("ignored secret/ leaked to B!")
	}

	// Racy same-size overwrite within the SAME timestamp (force identical mtime to simulate coarse FS clock!).
	origStat, _ := os.Stat(filepath.Join(dirA, "keep.txt"))
	mustWriteFile(t, filepath.Join(dirA, "keep.txt"), []byte("bbbb"))
	_ = os.Chtimes(filepath.Join(dirA, "keep.txt"), origStat.ModTime(), origStat.ModTime())

	_, _ = devA.SyncOnce(ctx, SyncOptions{})
	_, _ = devB.SyncOnce(ctx, SyncOptions{})
	if got := mustReadFile(t, filepath.Join(dirB, "keep.txt")); got != "bbbb" {
		t.Fatalf("racy same-size same-mtime edit was missed! got %q want %q", got, "bbbb")
	}
}

func TestDirSync09_ContinuousDaemonRunLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0x99)
	dirA, dirB := t.TempDir(), t.TempDir()

	makeDaemon := func(id, dir string) *Manager {
		cfg := DefaultConfig(t.TempDir(), mk)
		cfg.DeviceID = id
		cfg.ScanInterval = 40 * time.Millisecond
		cfg.SyncInterval = 80 * time.Millisecond
		cfg.Quiescence = 30 * time.Millisecond
		m, err := NewManager(cfg, cloud, []FolderConfig{{ID: "live", LocalDir: dir, RemotePrefix: "/live", Mode: ModeBidirectional}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = m.Close() })
		return m
	}

	devA := makeDaemon("daemon-a", dirA)
	devB := makeDaemon("daemon-b", dirB)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = devA.Run(ctx, SyncOptions{}, nil) }()
	go func() { defer wg.Done(); _ = devB.Run(ctx, SyncOptions{}, nil) }()

	mustWriteFile(t, filepath.Join(dirA, "hello.txt"), []byte("from-daemon-A"))
	mustWriteFile(t, filepath.Join(dirB, "world.txt"), []byte("from-daemon-B"))

	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		aOK, _ := os.ReadFile(filepath.Join(dirA, "world.txt"))
		bOK, _ := os.ReadFile(filepath.Join(dirB, "hello.txt"))
		if string(aOK) == "from-daemon-B" && string(bOK) == "from-daemon-A" {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}

	cancel()
	wg.Wait()

	if mustReadFile(t, filepath.Join(dirA, "world.txt")) != "from-daemon-B" ||
		mustReadFile(t, filepath.Join(dirB, "hello.txt")) != "from-daemon-A" {
		t.Fatalf("continuous daemon loop did not converge within deadline")
	}
}

func TestDirSync10_Randomized3DeviceChaosFuzz(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0xaa)

	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	devs := []*Manager{
		newTestPeer(t, cloud, mk, "chaos-0", nil, []FolderConfig{{ID: "c", LocalDir: dirs[0], RemotePrefix: "/chaos", Mode: ModeBidirectional}}),
		newTestPeer(t, cloud, mk, "chaos-1", nil, []FolderConfig{{ID: "c", LocalDir: dirs[1], RemotePrefix: "/chaos", Mode: ModeBidirectional}}),
		newTestPeer(t, cloud, mk, "chaos-2", nil, []FolderConfig{{ID: "c", LocalDir: dirs[2], RemotePrefix: "/chaos", Mode: ModeBidirectional}}),
	}

	rng := mathrand.New(mathrand.NewSource(20261217))
	names := []string{"alpha", "beta", "gamma", "delta", "eps"}
	subDirs := []string{"", "d1", "d2", "d1/sub"}

	steps := 90
	if testing.Short() {
		steps = 35
	}

	for step := 0; step < steps; step++ {
		idx := rng.Intn(len(devs))
		root := dirs[idx]
		op := rng.Intn(10)

		switch {
		case op < 4: // Create or overwrite a file
			sub := subDirs[rng.Intn(len(subDirs))]
			fname := names[rng.Intn(len(names))] + ".txt"
			p := filepath.Join(root, filepath.FromSlash(sub), fname)
			if fi, err := os.Lstat(p); err == nil && fi.IsDir() {
				continue
			}
			// Ensure parent isn't a file
			if sub != "" {
				if fi, err := os.Lstat(filepath.Join(root, filepath.FromSlash(sub))); err == nil && !fi.IsDir() {
					continue
				}
			}
			sz := 16 + rng.Intn(512)
			if step%17 == 0 {
				sz = 80 * 1024 // occasional multi-chunk file
			}
			chunk := []byte(fmt.Sprintf("s%d-d%d-", step, idx))
			payload := bytes.Repeat(chunk, sz/len(chunk)+1)[:sz]
			mustWriteFile(t, p, payload)

		case op < 6: // Rename an existing file within root
			snap := treeSnapshot(t, root)
			var files []string
			for k, v := range snap {
				if strings.HasPrefix(v, "F:") && !strings.Contains(k, "(conflict-") {
					files = append(files, k)
				}
			}
			if len(files) > 0 {
				sort.Strings(files)
				srcRel := files[rng.Intn(len(files))]
				dstSub := subDirs[rng.Intn(len(subDirs))]
				dstName := names[rng.Intn(len(names))] + ".txt"
				dstAbs := filepath.Join(root, filepath.FromSlash(dstSub), dstName)
				if fi, err := os.Lstat(dstAbs); err == nil && fi.IsDir() {
					continue
				}
				if dstSub != "" {
					if fi, err := os.Lstat(filepath.Join(root, filepath.FromSlash(dstSub))); err == nil && !fi.IsDir() {
						continue
					}
					_ = os.MkdirAll(filepath.Join(root, filepath.FromSlash(dstSub)), 0o755)
				}
				_ = os.Rename(filepath.Join(root, filepath.FromSlash(srcRel)), dstAbs)
			}

		case op < 8: // Delete a file or conflict copy
			snap := treeSnapshot(t, root)
			var files []string
			for k, v := range snap {
				if strings.HasPrefix(v, "F:") {
					files = append(files, k)
				}
			}
			if len(files) > 0 {
				sort.Strings(files)
				victim := files[rng.Intn(len(files))]
				_ = os.Remove(filepath.Join(root, filepath.FromSlash(victim)))
			}

		default: // Partial sync of one random device (creating offline partitions!)
			if _, err := devs[idx].SyncOnce(ctx, SyncOptions{}); err != nil {
				t.Fatalf("step %d dev %d sync failed: %v", step, idx, err)
			}
		}

		// Periodically sync a second random peer so partitions overlap and diverge realistically
		if step%4 == 0 {
			p := rng.Intn(len(devs))
			if _, err := devs[p].SyncOnce(ctx, SyncOptions{}); err != nil {
				t.Fatalf("step %d peer %d sync failed: %v", step, p, err)
			}
		}
	}

	// Final full convergence: two rounds across all 3 real OS directories!
	for round := 0; round < 2; round++ {
		for i, d := range devs {
			if _, err := d.SyncOnce(ctx, SyncOptions{}); err != nil {
				t.Fatalf("final round %d dev %d sync failed: %v", round, i, err)
			}
		}
	}

	assertTreesEqual(t, "chaos-0", dirs[0], "chaos-1", dirs[1])
	assertTreesEqual(t, "chaos-0", dirs[0], "chaos-2", dirs[2])

	// Verify steady-state zero-echo across all 3 peers!
	for i, d := range devs {
		rep, err := d.SyncOnce(ctx, SyncOptions{})
		if err != nil {
			t.Fatalf("steady check dev %d: %v", i, err)
		}
		if rep.PushedOps != 0 || rep.Folders[0].RemoteApplied != 0 || rep.Folders[0].RemoteDeleted != 0 {
			t.Fatalf("chaos steady-state echo on dev %d: %+v", i, rep)
		}
	}
	t.Logf("[DIRSYNC CHAOS PASS] 3 real OS folders converged across %d chaos steps: %d visible entries, 0 echo, 0 leaked temp files, 0 races",
		steps, len(treeSnapshot(t, dirs[0])))
}

func TestDirSync11_RestartPersistenceOfflinePrePushAuditAndSubpathMove(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := testKey(0xbb)

	dataA := t.TempDir()
	dirA := t.TempDir()
	dirB := t.TempDir()
	rootDir := t.TempDir() // peer syncing the whole vault root "/"

	folderA := []FolderConfig{{ID: "notes", LocalDir: dirA, RemotePrefix: "/notes", Mode: ModeBidirectional}}
	openA := func() *Manager {
		cfg := DefaultConfig(dataA, mk)
		cfg.ChunkSize = 64 * 1024
		cfg.TargetPackSize = 256 * 1024
		m, err := NewManager(cfg, cloud, folderA)
		if err != nil {
			t.Fatalf("openA: %v", err)
		}
		return m
	}

	devA := openA()
	origDevID := devA.DeviceID()
	devB := newTestPeer(t, cloud, mk, "peer-b", nil, []FolderConfig{{ID: "notes", LocalDir: dirB, RemotePrefix: "/notes", Mode: ModeBidirectional}})
	devRoot := newTestPeer(t, cloud, mk, "peer-root", nil, []FolderConfig{{ID: "all", LocalDir: rootDir, RemotePrefix: "/", Mode: ModeBidirectional}})

	// 1. Seed initial files (including a read-only file!)
	mustWriteFile(t, filepath.Join(dirA, "ro.txt"), []byte("readonly-v1"))
	mustWriteFile(t, filepath.Join(dirA, "keep.txt"), []byte("keep-v1"))
	mustWriteFile(t, filepath.Join(dirA, "move_out.txt"), []byte("moving-out"))
	mustWriteFile(t, filepath.Join(dirA, "offline_dir", "item.txt"), []byte("offline-item"))
	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devRoot.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}

	// Mark ro.txt read-only on devB (simulating .git/objects or read-only assets).
	if err := os.Chmod(filepath.Join(dirB, "ro.txt"), 0o444); err != nil {
		t.Fatal(err)
	}

	// 2. Completely shut down devA (close DB & lock), then mutate dirA WHILE OFFLINE!
	if err := devA.Close(); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(dirA, "ro.txt"), []byte("readonly-v2-updated"))
	if err := os.Rename(filepath.Join(dirA, "offline_dir"), filepath.Join(dirA, "offline_dir_renamed")); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(dirA, "offline_dir_renamed", "item.txt"), []byte("offline-item-v2"))
	_ = os.Remove(filepath.Join(dirA, "keep.txt"))

	// Meanwhile devRoot moves /notes/move_out.txt -> /archive/move_out.txt AND creates /archive/in.txt -> moves it into /notes/in.txt!
	if err := os.MkdirAll(filepath.Join(rootDir, "archive"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(rootDir, "notes", "move_out.txt"), filepath.Join(rootDir, "archive", "move_out.txt")); err != nil {
		t.Fatal(err)
	}
	mustWriteFile(t, filepath.Join(rootDir, "archive", "in.txt"), []byte("moved-into-notes"))
	if _, err := devRoot.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(rootDir, "archive", "in.txt"), filepath.Join(rootDir, "notes", "in.txt")); err != nil {
		t.Fatal(err)
	}
	if _, err := devRoot.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}

	// 3. Reopen devA after restart: verify DeviceID persisted & offline changes + subpath moves converge!
	devA = openA()
	defer devA.Close()
	if devA.DeviceID() != origDevID {
		t.Fatalf("DeviceID changed across restart: got %q want %q", devA.DeviceID(), origDevID)
	}
	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devB.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	assertTreesEqual(t, "A", dirA, "B", dirB)

	// Verify read-only file was atomically replaced on devB!
	if got := mustReadFile(t, filepath.Join(dirB, "ro.txt")); got != "readonly-v2-updated" {
		t.Fatalf("read-only file replace failed on B: %q", got)
	}
	// Verify subpath move-out and move-in worked cleanly on both A and B!
	if _, err := os.Stat(filepath.Join(dirB, "move_out.txt")); !os.IsNotExist(err) {
		t.Fatalf("moved-out file still present in notes on B")
	}
	if got := mustReadFile(t, filepath.Join(dirB, "in.txt")); got != "moved-into-notes" {
		t.Fatalf("moved-in file missing in notes on B: %q", got)
	}
	// Verify offline rename + edit + delete propagated!
	if got := mustReadFile(t, filepath.Join(dirB, "offline_dir_renamed", "item.txt")); got != "offline-item-v2" {
		t.Fatalf("offline dir rename+edit failed: %q", got)
	}
	if _, err := os.Stat(filepath.Join(dirB, "keep.txt")); !os.IsNotExist(err) {
		t.Fatalf("offline delete failed")
	}

	// 4. Test Pre-Push Audit blob recovery straight from native disk file AFTER wiping blobCache!
	auditData := []byte("pre-push-audit-recovery-payload-from-live-disk-file")
	mustWriteFile(t, filepath.Join(dirA, "audit.txt"), auditData)
	if _, err := devA.SyncOnce(ctx, SyncOptions{}); err != nil {
		t.Fatal(err)
	}
	// Wipe devA's blob cache completely!
	_ = os.RemoveAll(filepath.Join(dataA, "dirsync", "blobs"))
	_ = os.MkdirAll(filepath.Join(dataA, "dirsync", "blobs"), 0o700)

	bl, err := devA.state.LoadBaseline("notes")
	if err != nil {
		t.Fatal(err)
	}
	auditHash := bl["audit.txt"].Extents[0].BlobHash
	repacked, err := devA.repackMissingBlobs(ctx, []string{auditHash})
	if err != nil {
		t.Fatalf("repackMissingBlobs from live disk failed with empty cache: %v", err)
	}
	if repacked == nil || len(repacked.Blobs) != 1 || repacked.Blobs[0].Hash != auditHash {
		t.Fatalf("unexpected repacked record: %+v", repacked)
	}
}
