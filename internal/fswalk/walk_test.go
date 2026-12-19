package fswalk

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestWalkDirChunkedFlatAndNested(t *testing.T) {
	root := t.TempDir()
	const flatFiles = 500
	for i := 0; i < flatFiles; i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("f_%04d.bin", i)), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	subA := filepath.Join(root, "sub_a")
	subB := filepath.Join(root, "sub_b", "nested")
	skipDir := filepath.Join(root, "skip_me")
	for _, d := range []string{subA, subB, skipDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(subA, "a.txt"), []byte("a"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subB, "b.txt"), []byte("b"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(skipDir, "hidden.txt"), []byte("nope"), 0o644); err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" {
		// Symlink to a directory must NOT be followed into its target.
		if err := os.Symlink(subA, filepath.Join(root, "link_to_sub_a")); err != nil {
			t.Fatal(err)
		}
	}

	seen := make(map[string]bool)
	var visitedDirs []string
	// Use tiny chunkSize=17 to force dozens of ReadDir chunks across the flat directory.
	err := WalkDirChunked(root, 17, func(abs string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if abs == root {
			return nil
		}
		rel, err := filepath.Rel(root, abs)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() && rel == "skip_me" {
			return filepath.SkipDir
		}
		if seen[rel] {
			t.Errorf("duplicate visit of %q", rel)
		}
		seen[rel] = true
		if d.IsDir() {
			visitedDirs = append(visitedDirs, rel)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDirChunked: %v", err)
	}

	if seen["skip_me/hidden.txt"] {
		t.Fatalf("SkipDir failed: visited skipped child")
	}
	if !seen["sub_a/a.txt"] || !seen["sub_b/nested/b.txt"] {
		t.Fatalf("missing nested files: seen sub_a/a.txt=%v sub_b/nested/b.txt=%v", seen["sub_a/a.txt"], seen["sub_b/nested/b.txt"])
	}
	if runtime.GOOS != "windows" {
		if !seen["link_to_sub_a"] {
			t.Fatalf("expected symlink entry itself to be visited")
		}
		if seen["link_to_sub_a/a.txt"] {
			t.Fatalf("symlink to directory must not be traversed")
		}
	}
	for i := 0; i < flatFiles; i++ {
		name := fmt.Sprintf("f_%04d.bin", i)
		if !seen[name] {
			t.Fatalf("missing flat file %s", name)
		}
	}
	if len(visitedDirs) != 3 {
		t.Fatalf("expected 3 non-skipped dirs (sub_a, sub_b, sub_b/nested), got %v", visitedDirs)
	}
}

func TestWalkDirChunkedSkipAllAndFileSkipDir(t *testing.T) {
	root := t.TempDir()
	for i := 0; i < 20; i++ {
		if err := os.WriteFile(filepath.Join(root, fmt.Sprintf("f_%02d", i)), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	sub := filepath.Join(root, "zsub")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "child"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	// SkipAll must stop immediately after 3 entries.
	count := 0
	err := WalkDirChunked(root, 4, func(abs string, d fs.DirEntry, werr error) error {
		if werr != nil || abs == root {
			return werr
		}
		count++
		if count == 3 {
			return filepath.SkipAll
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDirChunked SkipAll: %v", err)
	}
	if count != 3 {
		t.Fatalf("SkipAll visited %d entries, want 3", count)
	}

	// Returning SkipDir on a non-dir entry skips remaining entries in that dir.
	fileVisits := 0
	err = WalkDirChunked(root, 4, func(abs string, d fs.DirEntry, werr error) error {
		if werr != nil || abs == root {
			return werr
		}
		if !d.IsDir() {
			fileVisits++
			return filepath.SkipDir
		}
		return nil
	})
	if err != nil {
		t.Fatalf("WalkDirChunked file SkipDir: %v", err)
	}
	if fileVisits != 1 {
		t.Fatalf("expected SkipDir on file to stop current dir after 1 file, got %d", fileVisits)
	}
}
