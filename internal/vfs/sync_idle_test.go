package vfs

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/store"
)

// The maintenance loop of a mount with --sync calls SyncNow every few seconds. Without changes
// that used to upload a heartbeat, rewrite every entry in SQLite, and turn the next metadata
// snapshot into a full one, each time.
func TestVFSSync_IdleAutoSyncWritesNothing(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	n := newVFSSyncNode(t, "a", cloud, [32]byte{3}, start, 0, 0, 0, 0)
	for _, name := range []string{"x", "y", "z"} {
		writeFileVFS(t, ctx, n.fs, 1, name, []byte("content of "+name))
	}
	if _, err := n.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}
	if _, err := n.fs.SyncNow(ctx, false); err != nil {
		t.Fatal(err)
	}
	if _, err := n.fs.SnapshotMetaIncremental(ctx); err != nil {
		t.Fatal(err)
	}
	db := func() (out [2]time.Time) {
		for i, p := range []string{n.dbPath, n.dbPath + "-wal"} {
			if fi, err := os.Stat(p); err == nil {
				out[i] = fi.ModTime()
			}
		}
		return out
	}
	puts, before := cloud.Stats().PutRequests.Load(), db()
	for range 50 {
		n.advance(5 * time.Second)
		if _, err := n.fs.SyncNow(ctx, false); err != nil {
			t.Fatal(err)
		}
	}
	if got := cloud.Stats().PutRequests.Load() - puts; got != 0 {
		t.Errorf("%d uploads in 50 idle rounds", got)
	}
	if after := db(); after != before {
		t.Errorf("SQLite was written while idle: %v -> %v", before, after)
	}
	if n.fs.NeedsAutoSnapshot() {
		t.Error("idle rounds make the next automatic snapshot necessary")
	}
}

// A remote change that arrives while the file is open for writing is held back. It has to be
// applied once the writer is gone, even if nothing else happens.
func TestVFSSync_HeldBackChangeIsAppliedLater(t *testing.T) {
	ctx := context.Background()
	cloud, err := store.NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	mk := [32]byte{3}
	a := newVFSSyncNode(t, "a", cloud, mk, time.Now(), 0, 0, 0, 0)
	b := newVFSSyncNode(t, "b", cloud, mk, time.Now(), 0, 0, 0, 0)
	writeFileVFS(t, ctx, a.fs, 1, "doc", []byte("v1"))
	syncAllNodes(t, ctx, []*vfsSyncNode{a, b})

	nb, err := b.fs.LookupPath("/doc")
	if err != nil {
		t.Fatal(err)
	}
	b.fs.writersMu.Lock()
	b.fs.openingWrites[nb.Ino]++ // opened, nothing written yet
	b.fs.writersMu.Unlock()

	na, err := a.fs.LookupPath("/doc")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.fs.WriteAt(ctx, na.Ino, []byte("v2, longer"), 0); err != nil {
		t.Fatal(err)
	}
	a.fs.CloseFile(na.Ino)
	if _, err := a.fs.SyncNow(ctx, true); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := b.fs.SyncNow(ctx, false); err != nil {
			t.Fatal(err)
		}
	}
	if got := readFileByPathVFS(t, ctx, b.fs, "/doc"); string(got) != "v1" {
		t.Fatalf("changed under an open writer: %q", got)
	}
	b.fs.writersMu.Lock()
	delete(b.fs.openingWrites, nb.Ino)
	b.fs.writersMu.Unlock()
	if _, err := b.fs.SyncNow(ctx, false); err != nil {
		t.Fatal(err)
	}
	if got := readFileByPathVFS(t, ctx, b.fs, "/doc"); string(got) != "v2, longer" {
		t.Fatalf("held-back change never applied: %q", got)
	}
}
