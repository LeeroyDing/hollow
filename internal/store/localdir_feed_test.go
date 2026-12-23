package store

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestLocalDirChangeFeedReportsEveryNewObjectOnce(t *testing.T) {
	ctx := context.Background()
	l, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	put := func(p string) {
		t.Helper()
		if _, err := l.PutObject(ctx, p, []byte(p)); err != nil {
			t.Fatal(err)
		}
	}
	put("journals/a/seq_1")
	tok, _, _, err := l.PollSyncChanges(ctx, "")
	if err != nil || tok == "" {
		t.Fatalf("init: tok=%q err=%v", tok, err)
	}
	if again, objs, reset, err := l.PollSyncChanges(ctx, tok); err != nil || reset || len(objs) != 0 || again != tok {
		t.Fatalf("idle poll: tok=%q objs=%v reset=%v err=%v", again, objs, reset, err)
	}

	// Rapid writes share a modification time on filesystems with coarse clocks; freeze it to be sure.
	dir := filepath.Join(l.root, "sync", "journals", "a")
	frozen := time.Now().Add(-time.Hour)
	seen := map[string]int{}
	cur := tok
	for i := 2; i < 40; i++ {
		p := fmt.Sprintf("journals/a/seq_%d", i)
		put(p)
		if err := os.Chtimes(dir, frozen, frozen); err != nil {
			t.Fatal(err)
		}
		next, objs, reset, err := l.PollSyncChanges(ctx, cur)
		if err != nil || reset {
			t.Fatalf("poll %d: reset=%v err=%v", i, reset, err)
		}
		for _, o := range objs {
			seen[o.Name]++
			if raw, err := l.GetRange(ctx, o.RemoteID, 0, -1); err != nil || string(raw) != o.Name {
				t.Fatalf("remote id %q does not resolve: %q %v", o.RemoteID, raw, err)
			}
		}
		if seen[p] != 1 {
			t.Fatalf("object %s reported %d times right after it was written", p, seen[p])
		}
		cur = next
	}

	// An older cursor still replays everything after it, as a caller that failed midway needs.
	_, objs, _, err := l.PollSyncChanges(ctx, tok)
	if err != nil || len(objs) != 38 {
		t.Fatalf("replay from the first cursor: %d objects, err=%v", len(objs), err)
	}

	// New devices and deletions are changes too; unknown cursors ask for a full listing.
	put("devices/b/hb_1")
	next, objs, _, err := l.PollSyncChanges(ctx, cur)
	if err != nil || len(objs) != 1 || objs[0].Name != "devices/b/hb_1" {
		t.Fatalf("new device: objs=%v err=%v", objs, err)
	}
	if err := l.Delete(ctx, "sync/devices/b/hb_1"); err != nil {
		t.Fatal(err)
	}
	if _, objs, _, err := l.PollSyncChanges(ctx, next); err != nil || len(objs) != 0 {
		t.Fatalf("after deletion: objs=%v err=%v", objs, err)
	}
	if _, _, reset, _ := l.PollSyncChanges(ctx, "local-0-0"); !reset {
		t.Fatal("a cursor from another process must trigger a full reset")
	}
}

func TestLocalDirChangeFeedCostWhileIdle(t *testing.T) {
	ctx := context.Background()
	l, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3000 {
		if _, err := l.PutObject(ctx, fmt.Sprintf("journals/a/seq_%04d", i), nil); err != nil {
			t.Fatal(err)
		}
	}
	tok, _, _, err := l.PollSyncChanges(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	// Pretend the directory has been quiet for a while.
	for _, d := range l.feed.dirs {
		d.firstSeen = d.firstSeen.Add(-time.Minute)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if _, objs, reset, err := l.PollSyncChanges(ctx, tok); err != nil || reset || len(objs) != 0 {
			t.Fatalf("objs=%d reset=%v err=%v", len(objs), reset, err)
		}
	})
	if allocs > 200 {
		t.Fatalf("an idle poll over 3,000 journals allocates %.0f objects; it must not read their names", allocs)
	}
}
