package update

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestSemVerParsingAndOrder(t *testing.T) {
	ordered := []string{
		"v0.0.1",
		"v0.1.0-alpha.1",
		"v0.1.0-alpha.2",
		"v0.1.0-beta.1",
		"v0.1.0-rc.1",
		"v0.1.0-rc.2",
		"v0.1.0-rc.10",
		"v0.1.0",
		"v0.1.1",
		"v0.2.0",
		"v1.0.0",
	}
	for i := 0; i < len(ordered); i++ {
		vi, err := ParseSemVer(ordered[i])
		if err != nil {
			t.Fatalf("ParseSemVer(%q): %v", ordered[i], err)
		}
		if vi.Compare(vi) != 0 {
			t.Fatalf("%q != itself", ordered[i])
		}
		for j := i + 1; j < len(ordered); j++ {
			vj, _ := ParseSemVer(ordered[j])
			if vi.Compare(vj) >= 0 {
				t.Fatalf("expected %s < %s", ordered[i], ordered[j])
			}
			if !IsNewer(ordered[i], ordered[j]) {
				t.Fatalf("expected IsNewer(%s, %s) == true", ordered[i], ordered[j])
			}
			if IsNewer(ordered[j], ordered[i]) {
				t.Fatalf("expected IsNewer(%s, %s) == false", ordered[j], ordered[i])
			}
		}
	}
	if !IsNewer("dev", "v0.1.0") {
		t.Fatal("expected dev < v0.1.0")
	}
	if _, err := ParseSemVer("not-a-version"); err == nil {
		t.Fatal("expected invalid semver to fail")
	}
}

func makeTarGz(t *testing.T, dirName, binName string, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gw)
	name := dirName + "/" + binName
	if err := tw.WriteHeader(&tar.Header{
		Name:     name,
		Mode:     0o755,
		Size:     int64(len(content)),
		Typeflag: tar.TypeReg,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := tw.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func makeZip(t *testing.T, dirName, binName string, content []byte) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	w, err := zw.Create(dirName + "/" + binName)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func sha256Hex(b []byte) string {
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func newMockReleaseServer(t *testing.T, latestStable string, allTags []string, files map[string][]byte) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch {
		case r.URL.Path == "/wspl/hollow/releases/latest":
			w.Header().Set("Location", "/wspl/hollow/releases/tag/"+latestStable)
			w.WriteHeader(http.StatusFound)
		case r.URL.Path == "/repos/wspl/hollow/releases/latest":
			_ = json.NewEncoder(w).Encode(map[string]any{"tag_name": latestStable})
		case r.URL.Path == "/repos/wspl/hollow/releases":
			out := make([]map[string]any, 0, len(allTags))
			for _, tag := range allTags {
				out = append(out, map[string]any{"tag_name": tag, "draft": false})
			}
			_ = json.NewEncoder(w).Encode(out)
		default:
			if b, ok := files[r.URL.Path]; ok {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(b)
				return
			}
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func TestUpdater_ApplyTarGzAndZipAndTamperReject(t *testing.T) {
	ctx := context.Background()
	newUnixBin := []byte("#!/bin/sh\necho hollow-v0.2.0\n")
	newWinBin := []byte("MZ-fake-windows-hollow-v0.2.0-binary")

	tgzName := "hollow_v0.2.0_linux_amd64.tar.gz"
	zipName := "hollow_v0.2.0_windows_amd64.zip"
	tgz := makeTarGz(t, "hollow_v0.2.0_linux_amd64", "hollow", newUnixBin)
	zp := makeZip(t, "hollow_v0.2.0_windows_amd64", "hollow.exe", newWinBin)
	checksums := []byte(fmt.Sprintf("%s  %s\n%s  %s\n", sha256Hex(tgz), tgzName, sha256Hex(zp), zipName))

	files := map[string][]byte{
		"/wspl/hollow/releases/download/v0.2.0/" + tgzName:       tgz,
		"/wspl/hollow/releases/download/v0.2.0/" + zipName:       zp,
		"/wspl/hollow/releases/download/v0.2.0/checksums.txt":    checksums,
	}
	srv, _ := newMockReleaseServer(t, "v0.2.0", []string{"v0.2.0", "v0.3.0-rc.1"}, files)
	u := &Updater{
		Repo:          DefaultRepo,
		GitHubWebBase: srv.URL,
		GitHubAPIBase: srv.URL,
		HTTPClient:    srv.Client(),
	}

	// 1. Check prerelease filtering
	c1, err := u.Check(ctx, Options{CurrentVersion: "v0.1.0", Prerelease: false})
	if err != nil || c1.LatestVersion != "v0.2.0" || !c1.UpdateAvailable {
		t.Fatalf("stable check failed: %+v err=%v", c1, err)
	}
	c2, err := u.Check(ctx, Options{CurrentVersion: "v0.2.0", Prerelease: true})
	if err != nil || c2.LatestVersion != "v0.3.0-rc.1" || !c2.UpdateAvailable {
		t.Fatalf("prerelease check failed: %+v err=%v", c2, err)
	}
	cUpToDate, err := u.Check(ctx, Options{CurrentVersion: "v0.2.0"})
	if err != nil || cUpToDate.UpdateAvailable {
		t.Fatalf("expected up-to-date: %+v err=%v", cUpToDate, err)
	}

	// 2. Apply Unix tar.gz atomic replacement
	tmpDir := t.TempDir()
	unixTarget := filepath.Join(tmpDir, "hollow")
	if err := os.WriteFile(unixTarget, []byte("old-v0.1.0"), 0o755); err != nil {
		t.Fatal(err)
	}
	res, err := u.Apply(ctx, Options{
		CurrentVersion: "v0.1.0",
		TargetPath:     unixTarget,
		GOOS:           "linux",
		GOARCH:         "amd64",
	})
	if err != nil || !res.Updated {
		t.Fatalf("unix apply failed: %+v err=%v", res, err)
	}
	gotUnix, err := os.ReadFile(unixTarget)
	if err != nil || !bytes.Equal(gotUnix, newUnixBin) {
		t.Fatalf("unix binary mismatch: got=%q err=%v", gotUnix, err)
	}

	// 3. Apply Windows zip rename-swap replacement
	winTarget := filepath.Join(tmpDir, "hollow.exe")
	if err := os.WriteFile(winTarget, []byte("old-win-v0.1.0"), 0o755); err != nil {
		t.Fatal(err)
	}
	resWin, err := u.Apply(ctx, Options{
		CurrentVersion: "v0.1.0",
		TargetPath:     winTarget,
		GOOS:           "windows",
		GOARCH:         "amd64",
	})
	if err != nil || !resWin.Updated {
		t.Fatalf("windows apply failed: %+v err=%v", resWin, err)
	}
	gotWin, err := os.ReadFile(winTarget)
	if err != nil || !bytes.Equal(gotWin, newWinBin) {
		t.Fatalf("windows binary mismatch: got=%q err=%v", gotWin, err)
	}
	if _, err := os.Stat(winTarget + staleSuffix); !os.IsNotExist(err) {
		t.Fatalf("expected .old file to be cleaned up when not locked, err=%v", err)
	}

	// 4. Tampered archive MUST be rejected without modifying target binary!
	files["/wspl/hollow/releases/download/v0.2.0/"+tgzName] = append([]byte(nil), tgz...)
	files["/wspl/hollow/releases/download/v0.2.0/"+tgzName][len(tgz)-1] ^= 0xFF
	origSafe := []byte("untouched-safe-binary")
	if err := os.WriteFile(unixTarget, origSafe, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := u.Apply(ctx, Options{
		CurrentVersion: "v0.1.0",
		TargetPath:     unixTarget,
		GOOS:           "linux",
		GOARCH:         "amd64",
	}); err == nil {
		t.Fatal("expected checksum mismatch error on tampered archive")
	}
	afterTamper, _ := os.ReadFile(unixTarget)
	if !bytes.Equal(afterTamper, origSafe) {
		t.Fatal("target binary was modified despite checksum mismatch!")
	}
}

func TestUpdater_CheckCachedThrottleAndOptOut(t *testing.T) {
	ctx := context.Background()
	srv, hits := newMockReleaseServer(t, "v0.2.0", []string{"v0.2.0"}, nil)
	u := &Updater{
		Repo:          DefaultRepo,
		GitHubWebBase: srv.URL,
		GitHubAPIBase: srv.URL,
		HTTPClient:    srv.Client(),
	}
	dataDir := t.TempDir()

	// dev build -> never hits network
	if r := u.CheckCached(ctx, dataDir, "dev", time.Hour); r != nil {
		t.Fatalf("expected nil for dev build, got %+v", r)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 hits for dev build, got %d", hits.Load())
	}

	// 1st call for v0.1.0 -> hits network once and writes cache
	r1 := u.CheckCached(ctx, dataDir, "v0.1.0", time.Hour)
	if r1 == nil || !r1.UpdateAvailable || r1.LatestVersion != "v0.2.0" {
		t.Fatalf("unexpected 1st CheckCached result: %+v", r1)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 hit, got %d", hits.Load())
	}

	// 2nd call within TTL -> served from cache (0 additional network hits!)
	r2 := u.CheckCached(ctx, dataDir, "v0.1.0", time.Hour)
	if r2 == nil || r2.LatestVersion != "v0.2.0" {
		t.Fatalf("unexpected cached CheckCached result: %+v", r2)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected still 1 hit from cache, got %d", hits.Load())
	}

	// Opt-out via env var
	t.Setenv("HOLLOW_NO_UPDATE_CHECK", "1")
	if r3 := u.CheckCached(ctx, dataDir, "v0.1.0", time.Hour); r3 != nil {
		t.Fatalf("expected nil when HOLLOW_NO_UPDATE_CHECK=1, got %+v", r3)
	}
}
