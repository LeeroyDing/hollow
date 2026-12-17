package dirsync

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
	"github.com/wspl/hollow/internal/vfs"
	_ "modernc.org/sqlite"
)

// TestBackupToBlankMachineTimeTravelEndToEnd verifies the complete workflow:
// Server runs `ModeBackup` on a live SQLite database + directory, mutates the DB in a 2nd backup,
// and a completely blank machine mounts the vault (SyncEnabled=false) and reads BOTH historical
// snapshots under /.backups/<snap-id>/ without restoring or downloading the full archive.
func TestBackupToBlankMachineTimeTravelEndToEnd(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	key := [32]byte{0x7a, 0x7b, 0x7c, 0x7d}

	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}

	srcDir := filepath.Join(tmp, "srv-data")
	if err := os.MkdirAll(srcDir, 0o755); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(srcDir, "prod.sqlite")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`PRAGMA journal_mode=WAL; CREATE TABLE events(id INTEGER PRIMARY KEY, msg TEXT);`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 50; i++ {
		if _, err := db.Exec(`INSERT INTO events(id, msg) VALUES(?, ?)`, i, fmt.Sprintf("v1-row-%d", i)); err != nil {
			t.Fatal(err)
		}
	}

	fc := FolderConfig{
		ID:           "prod",
		LocalDir:     srcDir,
		RemotePrefix: "/prod",
		Mode:         ModeBackup,
		BackupPolicy: PolicyMirror,
		AutoSnapshot: true,
	}
	mgr, err := NewManager(Config{
		DataDir:   filepath.Join(tmp, "srv-hollow"),
		DeviceID:  "server-prod-1",
		MasterKey: key,
	}, mb, []FolderConfig{fc})
	if err != nil {
		t.Fatal(err)
	}
	defer mgr.Close()

	// Backup #1 while DB is live in WAL mode!
	if _, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}}); err != nil {
		t.Fatalf("backup #1 failed: %v", err)
	}

	// Mutate live DB (delete rows 1..25, add row 999) and run Backup #2.
	if _, err := db.Exec(`DELETE FROM events WHERE id <= 25; INSERT INTO events(id, msg) VALUES(999, 'v2-latest');`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1100 * time.Millisecond) // ensure distinct timestamp-second snapshot IDs
	if _, err := mgr.SyncOnce(ctx, SyncOptions{FolderIDs: []string{fc.ID}}); err != nil {
		t.Fatalf("backup #2 failed: %v", err)
	}
	_ = db.Close()

	st, err := hsync.NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}
	snaps, err := hsync.ListBackupSnapshots(ctx, st, key)
	if err != nil || len(snaps) != 2 {
		t.Fatalf("expected 2 backup snapshots, got len=%d err=%v", len(snaps), err)
	}
	// ListBackupSnapshots returns newest first.
	snap2ID := snaps[0].ID
	snap1ID := snaps[1].ID

	// Blank client laptop mounts the vault with SyncEnabled=false and 0 local metadata!
	m, err := meta.Open(filepath.Join(tmp, "laptop-meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	c, err := cache.New(filepath.Join(tmp, "laptop-staging"), filepath.Join(tmp, "laptop-cache"), 32<<20)
	if err != nil {
		t.Fatal(err)
	}
	laptopFS := vfs.New(vfs.Config{SyncEnabled: false}, pack.DefaultConfig(), key, m, c, mb)
	laptopFS.Start(ctx)
	defer laptopFS.Stop()

	// Verify both historical SQLite backups are valid, queryable SQLite databases with exact point-in-time rows!
	checkSnapDB := func(snapID string, wantCount int, wantMsgID int, wantMsg string) {
		t.Helper()
		node, err := laptopFS.LookupPath("/.backups/" + snapID + "/prod.sqlite")
		if err != nil {
			t.Fatalf("Lookup %s/prod.sqlite: %v", snapID, err)
		}
		buf := make([]byte, node.Size)
		if n, err := laptopFS.ReadAt(ctx, node.Ino, buf, 0); err != nil || int64(n) != node.Size {
			t.Fatalf("ReadAt %s/prod.sqlite: n=%d err=%v", snapID, n, err)
		}
		if len(buf) < 20 || buf[18] != 1 || buf[19] != 1 {
			t.Fatalf("snap %s WAL backup was not normalized to rollback journal header (1,1): got (%d,%d)", snapID, buf[18], buf[19])
		}
		roDir := filepath.Join(tmp, "ro-"+snapID)
		if err := os.MkdirAll(roDir, 0o755); err != nil {
			t.Fatal(err)
		}
		checkFile := filepath.Join(roDir, "prod.sqlite")
		if err := os.WriteFile(checkFile, buf, 0o444); err != nil {
			t.Fatal(err)
		}
		_ = os.Chmod(roDir, 0o555)
		defer func() {
			_ = os.Chmod(roDir, 0o755)
			_ = os.Chmod(checkFile, 0o644)
		}()
		qdb, err := sql.Open("sqlite", sqliteFileURI(checkFile, "mode=ro"))
		if err != nil {
			t.Fatal(err)
		}
		defer qdb.Close()
		var cnt int
		if err := qdb.QueryRow(`SELECT COUNT(*) FROM events`).Scan(&cnt); err != nil {
			t.Fatalf("COUNT(*) in %s: %v", snapID, err)
		}
		if cnt != wantCount {
			t.Fatalf("snap %s row count got %d want %d", snapID, cnt, wantCount)
		}
		var msg string
		if err := qdb.QueryRow(`SELECT msg FROM events WHERE id = ?`, wantMsgID).Scan(&msg); err != nil {
			t.Fatalf("SELECT id=%d in %s: %v", wantMsgID, snapID, err)
		}
		if msg != wantMsg {
			t.Fatalf("snap %s id=%d got %q want %q", snapID, wantMsgID, msg, wantMsg)
		}
	}

	checkSnapDB(snap1ID, 50, 1, "v1-row-1")
	checkSnapDB(snap2ID, 26, 999, "v2-latest")
}
