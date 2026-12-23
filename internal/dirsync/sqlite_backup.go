package dirsync

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	sqlite "modernc.org/sqlite"
)

const (
	sqliteHeaderMagic = "SQLite format 3\x00"
	sqliteMinFileSize = 100

	sqliteErrBusy   = 5
	sqliteErrLocked = 6
	sqliteErrNotADB = 26
)

type sqliteBackuper interface {
	NewBackup(dstUri string) (*sqlite.Backup, error)
}

// isSQLiteFile checks whether absPath begins with the 16-byte SQLite 3 header magic
// and has at least a full 100-byte SQLite database header.
func isSQLiteFile(absPath string, size int64) bool {
	if size < sqliteMinFileSize {
		return false
	}
	f, err := openShared(absPath)
	if err != nil {
		return false
	}
	defer f.Close()
	var hdr [16]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return false
	}
	return string(hdr[:]) == sqliteHeaderMagic
}

// sqliteSiblingBase strips -wal / -shm / -journal from rel if present.
func sqliteSiblingBase(rel string) (base string, ok bool) {
	for _, suf := range []string{"-wal", "-shm", "-journal"} {
		if strings.HasSuffix(rel, suf) && len(rel) > len(suf) {
			return rel[:len(rel)-len(suf)], true
		}
	}
	return "", false
}

// sqliteSourceStamp computes an exact composite fingerprint covering the main SQLite file
// plus its -wal and -journal siblings so uncheckpointed WAL writes are always detected while
// untouched databases skip online backup completely.
func sqliteSourceStamp(absPath string, mainSize, mainMtimeNS int64) (stamp string, maxMtimeNS int64) {
	maxMtimeNS = mainMtimeNS
	var walSize, walMT, jrnSize, jrnMT int64
	if fi, err := os.Stat(absPath + "-wal"); err == nil && fi.Mode().IsRegular() {
		walSize = fi.Size()
		walMT = fi.ModTime().UnixNano()
		if walMT > maxMtimeNS {
			maxMtimeNS = walMT
		}
	}
	if fi, err := os.Stat(absPath + "-journal"); err == nil && fi.Mode().IsRegular() {
		jrnSize = fi.Size()
		jrnMT = fi.ModTime().UnixNano()
		if jrnMT > maxMtimeNS {
			maxMtimeNS = jrnMT
		}
	}
	stamp = fmt.Sprintf("%d:%d:%d:%d:%d:%d", mainSize, mainMtimeNS, walSize, walMT, jrnSize, jrnMT)
	return stamp, maxMtimeNS
}

// sqliteFileURI builds an RFC-compliant SQLite file: URI valid on Unix and Windows.
func sqliteFileURI(absPath string, query string) string {
	slashed := filepath.ToSlash(absPath)
	repl := strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23")
	esc := repl.Replace(slashed)
	var u string
	switch {
	case strings.HasPrefix(esc, "//"):
		u = "file:" + esc
	case strings.HasPrefix(esc, "/"):
		u = "file://" + esc
	default:
		u = "file:///" + esc
	}
	if query != "" {
		u += "?" + query
	}
	return u
}

func cleanupSQLiteTemp(snapPath string) {
	if snapPath == "" {
		return
	}
	_ = os.Remove(snapPath)
	_ = os.Remove(snapPath + "-wal")
	_ = os.Remove(snapPath + "-shm")
	_ = os.Remove(snapPath + "-journal")
}

func sqlitePrimaryCode(err error) (int, bool) {
	if err == nil {
		return 0, false
	}
	var se *sqlite.Error
	if errors.As(err, &se) {
		return se.Code() & 0xff, true
	}
	return 0, false
}

func isSQLiteBusyErr(err error) bool {
	if code, ok := sqlitePrimaryCode(err); ok {
		return code == sqliteErrBusy || code == sqliteErrLocked
	}
	return false
}

func isSQLiteNotADB(err error) bool {
	if code, ok := sqlitePrimaryCode(err); ok {
		return code == sqliteErrNotADB
	}
	return false
}

// sqliteOnlineBackup creates a transactionally consistent, page-for-page snapshot of a live
// SQLite database (WAL or rollback journal) into a temporary file using SQLite's online
// backup API (sqlite3_backup_init / sqlite3_backup_step / sqlite3_backup_finish).
//
// Unlike VACUUM INTO, sqlite3_backup preserves exact B-tree page offsets so unchanged 64-256 KiB
// FastCDC chunks deduplicate cleanly across backups while folding all committed WAL frames into
// a single self-contained database file.
// cleanStaleSQLiteTemps removes any orphaned temporary SQLite backup files left behind by a prior crash.
func cleanStaleSQLiteTemps(tmpDir string) {
	entries, err := os.ReadDir(tmpDir)
	if err != nil {
		return
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "hollow-sqlite-snap-") {
			_ = os.Remove(filepath.Join(tmpDir, e.Name()))
		}
	}
}

func sqliteOnlineBackup(ctx context.Context, srcPath string, tmpDir string) (string, error) {
	if tmpDir != "" {
		if err := os.MkdirAll(tmpDir, 0o700); err != nil {
			return "", fmt.Errorf("create sqlite temp dir: %w", err)
		}
	}
	tmpFile, err := os.CreateTemp(tmpDir, "hollow-sqlite-snap-*.db")
	if err != nil {
		return "", fmt.Errorf("create temp sqlite snapshot: %w", err)
	}
	snapPath := tmpFile.Name()
	if err := tmpFile.Close(); err != nil {
		cleanupSQLiteTemp(snapPath)
		return "", err
	}

	// Open source with query_only=ON + generous busy_timeout so our backup connection never mutates
	// the live DB while still allowing SQLite to read active -wal/-shm shared state cleanly.
	srcURI := sqliteFileURI(srcPath, "_pragma=busy_timeout(10000)&_pragma=query_only(ON)")
	srcDB, err := sql.Open("sqlite", srcURI)
	if err != nil {
		cleanupSQLiteTemp(snapPath)
		return "", err
	}
	srcDB.SetMaxOpenConns(1)
	defer srcDB.Close()

	// Fallback to read-only URI if source file permissions prevent read-write open (e.g. chmod 0444).
	conn, err := srcDB.Conn(ctx)
	if err != nil {
		_ = srcDB.Close()
		roURI := sqliteFileURI(srcPath, "mode=ro&_pragma=busy_timeout(10000)&_pragma=query_only(ON)")
		srcDB, err = sql.Open("sqlite", roURI)
		if err != nil {
			cleanupSQLiteTemp(snapPath)
			return "", err
		}
		srcDB.SetMaxOpenConns(1)
		defer srcDB.Close()
		conn, err = srcDB.Conn(ctx)
		if err != nil {
			cleanupSQLiteTemp(snapPath)
			return "", err
		}
	}
	defer conn.Close()

	dstURI := sqliteFileURI(snapPath, "_pragma=synchronous(OFF)&_pragma=journal_mode(OFF)")

	const stepPages int32 = 4096 // ~16 MiB per step
	rawErr := conn.Raw(func(driverConn any) error {
		bkr, ok := driverConn.(sqliteBackuper)
		if !ok {
			return errors.New("sqlite driver connection does not support online backup")
		}
		bk, err := bkr.NewBackup(dstURI)
		if err != nil {
			return err
		}
		var stepErr error
		prevRem := -1
		restarts := 0
		steps := 0
		busyDeadline := time.Now().Add(15 * time.Second)

		for {
			if err := ctx.Err(); err != nil {
				_ = bk.Finish()
				return err
			}
			nPages := stepPages
			// If an aggressive external writer keeps resetting incremental backup progress,
			// switch to a single atomic pass so the snapshot finishes deterministically.
			if restarts >= 2 || steps >= 64 {
				nPages = -1
			}
			more, err := bk.Step(nPages)
			if err != nil {
				if isSQLiteBusyErr(err) && time.Now().Before(busyDeadline) {
					select {
					case <-ctx.Done():
						_ = bk.Finish()
						return ctx.Err()
					case <-time.After(25 * time.Millisecond):
						continue
					}
				}
				stepErr = err
				break
			}
			steps++
			if !more {
				break
			}
			rem := bk.Remaining()
			if prevRem >= 0 && rem >= prevRem {
				restarts++
			}
			prevRem = rem
		}

		finErr := bk.Finish()
		if stepErr != nil {
			return stepErr
		}
		return finErr
	})
	if rawErr != nil {
		cleanupSQLiteTemp(snapPath)
		return "", rawErr
	}
	normalizeSQLiteSnapshotJournalMode(ctx, snapPath)
	return snapPath, nil
}

// normalizeSQLiteSnapshotJournalMode switches a standalone WAL-mode backup copy (header bytes 18..19 == 2,2)
// to rollback DELETE mode (1,1) via SQLite's own PRAGMA. Because sqlite3_backup already folded all WAL frames
// into snapPath with no -wal file, normalizing to DELETE preserves every B-tree page offset (keeping FastCDC
// dedup intact) while allowing plain `sqlite3` / apps to query historical backups directly on read-only mounts
// (such as /.backups/<snap-id>/) without needing write permission for a -shm file or `immutable=1`.
func normalizeSQLiteSnapshotJournalMode(ctx context.Context, snapPath string) {
	f, err := os.Open(snapPath)
	if err != nil {
		return
	}
	var hdr [20]byte
	_, rerr := io.ReadFull(f, hdr[:])
	_ = f.Close()
	if rerr != nil || string(hdr[:16]) != sqliteHeaderMagic || (hdr[18] != 2 && hdr[19] != 2) {
		return
	}
	dstURI := sqliteFileURI(snapPath, "_pragma=synchronous(OFF)")
	db, err := sql.Open("sqlite", dstURI)
	if err != nil {
		return
	}
	db.SetMaxOpenConns(1)
	_, _ = db.ExecContext(ctx, `PRAGMA journal_mode=DELETE;`)
	_ = db.Close()
	_ = os.Remove(snapPath + "-wal")
	_ = os.Remove(snapPath + "-shm")
	_ = os.Remove(snapPath + "-journal")
}

// runFolderHook executes an optional shell command before or after scanning a folder.
// For stage == "post", the hook runs under context.WithoutCancel(ctx) with a bounded timeout
// so Ctrl+C / SIGTERM / scan errors still unmount or thaw LVM/ZFS/APFS snapshots reliably.
func runFolderHook(ctx context.Context, fc FolderConfig, stage, hookCmd string, timeout time.Duration) error {
	hookCmd = strings.TrimSpace(hookCmd)
	if hookCmd == "" {
		return nil
	}
	if timeout <= 0 {
		timeout = 5 * time.Minute
	}
	baseCtx := ctx
	if stage == "post" {
		baseCtx = context.WithoutCancel(ctx)
		if ctx.Err() != nil && timeout > 60*time.Second {
			timeout = 60 * time.Second
		}
	}
	hctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	cmd := shellCommandContext(hctx, hookCmd)
	if fi, err := os.Stat(fc.LocalDir); err == nil && fi.IsDir() {
		cmd.Dir = fc.LocalDir
	}
	cmd.Env = append(os.Environ(),
		"HOLLOW_FOLDER_ID="+fc.ID,
		"HOLLOW_LOCAL_DIR="+fc.LocalDir,
		"HOLLOW_REMOTE_PREFIX="+fc.RemotePrefix,
		"HOLLOW_MODE="+string(fc.Mode),
		"HOLLOW_HOOK_STAGE="+stage,
	)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(out.String())
		if len(msg) > 512 {
			msg = msg[:512] + "..."
		}
		if msg != "" {
			return fmt.Errorf("%s-hook failed (%w): %s", stage, err, msg)
		}
		return fmt.Errorf("%s-hook failed: %w", stage, err)
	}
	return nil
}
