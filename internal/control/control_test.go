package control

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/vfs"
)

func TestControlServerAndClientAllEndpoints(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x33
	pcfg := pack.DefaultConfig()
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	hfs := vfs.New(vfs.DefaultConfig(), pcfg, mk, m, c, b)
	hfs.Start(ctx)
	defer hfs.Stop()

	sockBase := ""
	if runtime.GOOS == "darwin" {
		sockBase = "/tmp" // keep UDS path under macOS 104-byte sun_path limit
	}
	sockDir, err := os.MkdirTemp(sockBase, "hctrl-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sock := filepath.Join(sockDir, "h.sock")
	mnt := filepath.Join(base, "mnt")
	_ = os.MkdirAll(mnt, 0o755)
	srv, err := StartServer(sock, mnt, hfs)
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	defer srv.Close()

	cli := NewClient(sock)

	// 1. Write a file -> Status -> Flush -> Snapshot -> Pin -> Evict
	n, err := hfs.CreateFile(1, "hello.txt", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = hfs.WriteAt(ctx, n.Ino, bytes.Repeat([]byte("H"), 16*1024), 0)
	hfs.CloseFile(n.Ino)

	st, err := cli.Status()
	if err != nil || st.MountPoint != mnt {
		t.Fatalf("Status: st=%+v err=%v", st, err)
	}
	if err := cli.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	snapResp, err := cli.Snapshot()
	if err != nil || snapResp.RemoteID == "" {
		t.Fatalf("Snapshot: %+v err=%v", snapResp, err)
	}
	if pinned, err := cli.Pin("/hello.txt", true, true); err != nil || pinned == 0 {
		t.Fatalf("Pin: pinned=%d err=%v", pinned, err)
	}
	if _, err := cli.Pin("/hello.txt", false, false); err != nil {
		t.Fatalf("Unpin: %v", err)
	}
	if ev, err := cli.Evict("/"); err != nil || ev.EvictedFiles < 1 {
		t.Fatalf("Evict: %+v err=%v", ev, err)
	}

	// 2. Snapshots create / list / delete
	if _, err := cli.SnapCreate("s1", "ctrl-test"); err != nil {
		t.Fatalf("SnapCreate: %v", err)
	}
	snaps, err := cli.SnapList()
	if err != nil || len(snaps) != 1 || snaps[0].Name != "s1" {
		t.Fatalf("SnapList: %+v err=%v", snaps, err)
	}

	// 3. Offload dry-run -> real Offload -> Offloads list -> Jobs list -> Flush -> Restore
	srcDir := filepath.Join(base, "myproj")
	_ = os.MkdirAll(srcDir, 0o755)
	_ = os.WriteFile(filepath.Join(srcDir, "a.txt"), []byte("offload-payload"), 0o644)

	dry, err := cli.Offload(OffloadReq{Path: srcDir, Policy: "upload", EvictAfterUpload: true, DryRun: true})
	if err != nil || !dry.DryRun || dry.Files != 1 {
		t.Fatalf("Offload dry-run: %+v err=%v", dry, err)
	}
	off, err := cli.Offload(OffloadReq{Path: srcDir, Policy: "upload", EvictAfterUpload: true})
	if err != nil || off.JobID == "" {
		t.Fatalf("Offload: %+v err=%v", off, err)
	}
	offs, err := cli.Offloads()
	if err != nil || len(offs) != 1 {
		t.Fatalf("Offloads: %+v err=%v", offs, err)
	}
	jobs, err := cli.Jobs()
	if err != nil || len(jobs) < 1 {
		t.Fatalf("Jobs: %+v err=%v", jobs, err)
	}
	if err := cli.Flush(); err != nil {
		t.Fatalf("Flush after offload: %v", err)
	}
	rest, err := cli.Restore(srcDir)
	if err != nil || rest.Files != 1 {
		t.Fatalf("Restore: %+v err=%v", rest, err)
	}

	// 3b. Fast Remove (/rm) on file, non-empty dir error, recursive dir, and root rejection
	rmDir, err := hfs.Mkdir(1, "rm_target", 0o755)
	if err != nil {
		t.Fatal(err)
	}
	rmFile, err := hfs.CreateFile(rmDir.Ino, "a.bin", 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = hfs.WriteAt(ctx, rmFile.Ino, []byte("rm-payload"), 0)
	hfs.CloseFile(rmFile.Ino)
	if _, err := cli.Remove("/rm_target", false); err == nil {
		t.Error("expected error removing non-empty dir without recursive=true")
	}
	rmRes, err := cli.Remove("/rm_target", true)
	if err != nil || rmRes.DeletedFiles != 1 || rmRes.DeletedDirs != 1 {
		t.Fatalf("Remove(-r): %+v err=%v", rmRes, err)
	}
	if _, err := cli.Remove("/", true); err == nil {
		t.Error("expected error removing root /")
	}

	// 4. Purge + GC + SnapDelete
	pr, err := cli.Purge("/hello.txt", true)
	if err != nil || pr.RemovedNodes < 1 {
		t.Fatalf("Purge: %+v err=%v", pr, err)
	}
	if err := cli.SnapDelete("s1"); err != nil {
		t.Fatalf("SnapDelete: %v", err)
	}
	gcRep, err := cli.GC(GCReq{MinLiveRatio: 0.75, AllowRepack: true, Permanent: true})
	if err != nil || gcRep == nil {
		t.Fatalf("GC: %+v err=%v", gcRep, err)
	}

	// 5. Negative error paths: malformed JSON & unknown cancel job ID
	resp, err := cli.hc.Post("http://hollow/gc", "application/json", bytes.NewBufferString("{bad json"))
	if err != nil {
		t.Fatalf("raw post: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 on malformed JSON, got %d", resp.StatusCode)
	}
	if _, err := cli.CancelJob("nonexistent_job", false); err == nil {
		t.Error("expected error canceling nonexistent job")
	}

	// 6. Sync control endpoints (when sync enabled on a separate control server)
	dir2 := t.TempDir()
	m2, err := meta.Open(filepath.Join(dir2, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m2.Close()
	c2, err := cache.New(filepath.Join(dir2, "stg"), filepath.Join(dir2, "cache"), 8<<20)
	if err != nil {
		t.Fatal(err)
	}
	vcfg2 := vfs.DefaultConfig()
	vcfg2.SyncEnabled = true
	vcfg2.DeviceID = "ctrl-sync-dev"
	fs2 := vfs.New(vcfg2, pcfg, mk, m2, c2, b)
	fs2.Start(ctx)
	defer fs2.Stop()

	sock2 := filepath.Join(sockDir, "s2.sock")
	srv2, err := StartServer(sock2, mnt, fs2)
	if err != nil {
		t.Fatal(err)
	}
	defer srv2.Close()
	cli2 := NewClient(sock2)

	if _, err := fs2.Mkdir(1, "synced_dir", 0o755); err != nil {
		t.Fatal(err)
	}
	srep, err := cli2.SyncNow(true)
	if err != nil || srep.DeviceID != "ctrl-sync-dev" || srep.PushedOps < 1 {
		t.Fatalf("SyncNow: %+v err=%v", srep, err)
	}
	sst, err := cli2.SyncStatus()
	if err != nil || sst.DeviceID != "ctrl-sync-dev" {
		t.Fatalf("SyncStatus: %+v err=%v", sst, err)
	}
	cpResp, err := cli2.SyncCheckpoint()
	if err != nil || cpResp.Path == "" {
		t.Fatalf("SyncCheckpoint: %+v err=%v", cpResp, err)
	}
	if confs, err := cli2.SyncConflicts(); err != nil || len(confs) != 0 {
		t.Fatalf("SyncConflicts: %+v err=%v", confs, err)
	}
}
