package dirsync

import (
	"os"
	"path/filepath"
	"testing"
)

// A file that is being uploaded can still be saved, renamed, and deleted by other programs.
func TestReadingLeavesFilesFree(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "f")
	open := func(content string) *os.File {
		t.Helper()
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		f, err := openShared(p)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		return f
	}
	f := open("old")
	if err := os.Rename(p, p+"2"); err != nil {
		t.Errorf("rename: %v", err)
	}
	var b [3]byte
	if n, err := f.ReadAt(b[:], 0); err != nil || string(b[:n]) != "old" {
		t.Errorf("read %q after the rename: %v", b[:n], err)
	}
	_ = open("deleted")
	if err := os.Remove(p); err != nil {
		t.Errorf("delete: %v", err)
	}
	if _, err := openShared(filepath.Join(dir, "none")); !os.IsNotExist(err) {
		t.Errorf("opening a missing file: %v", err)
	}
}
