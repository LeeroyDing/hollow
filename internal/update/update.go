package update

import (
	"archive/tar"
	"archive/zip"
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	DefaultRepo        = "wspl/hollow"
	DefaultGitHubWeb   = "https://github.com"
	DefaultGitHubAPI   = "https://api.github.com"
	DefaultCheckTTL    = 24 * time.Hour
	maxArchiveBytes    = 128 << 20 // 128 MiB cap on release archive
	maxBinaryBytes     = 256 << 20 // 256 MiB cap on extracted binary
	staleSuffix        = ".old"
	checkCacheFilename = "update_check.json"
)

// Options controls Update Check and Apply operations.
type Options struct {
	CurrentVersion string
	TargetVersion  string // optional explicit SemVer tag (e.g. "v0.2.0"); empty = latest
	Prerelease     bool   // include prereleases when resolving latest
	Force          bool   // reinstall even if already at target version
	TargetPath     string // optional binary path override; empty = current os.Executable()
	GOOS           string // optional OS override (defaults to runtime.GOOS)
	GOARCH         string // optional arch override (defaults to runtime.GOARCH)
}

// Result describes the outcome of Check or Apply.
type Result struct {
	CurrentVersion  string `json:"current_version"`
	LatestVersion   string `json:"latest_version"`
	UpdateAvailable bool   `json:"update_available"`
	Updated         bool   `json:"updated"`
	BinaryPath      string `json:"binary_path,omitempty"`
	ReleaseURL      string `json:"release_url,omitempty"`
	CheckOnly       bool   `json:"check_only,omitempty"`
}

// Updater checks GitHub Releases, verifies SHA-256 checksums, and atomically replaces the binary.
type Updater struct {
	Repo          string
	GitHubWebBase string
	GitHubAPIBase string
	HTTPClient    *http.Client
}

// NewUpdater creates an Updater targeting the official wspl/hollow GitHub Releases.
func NewUpdater() *Updater {
	return &Updater{
		Repo:          DefaultRepo,
		GitHubWebBase: DefaultGitHubWeb,
		GitHubAPIBase: DefaultGitHubAPI,
		HTTPClient: &http.Client{
			Timeout: 2 * time.Minute,
		},
	}
}

func (u *Updater) repo() string {
	if u.Repo != "" {
		return u.Repo
	}
	return DefaultRepo
}

func (u *Updater) webBase() string {
	if u.GitHubWebBase != "" {
		return strings.TrimRight(u.GitHubWebBase, "/")
	}
	return DefaultGitHubWeb
}

func (u *Updater) apiBase() string {
	if u.GitHubAPIBase != "" {
		return strings.TrimRight(u.GitHubAPIBase, "/")
	}
	return DefaultGitHubAPI
}

func (u *Updater) client() *http.Client {
	if u.HTTPClient != nil {
		return u.HTTPClient
	}
	return &http.Client{Timeout: 2 * time.Minute}
}

// CleanupStaleBinary silently removes any leftover "<exe>.old" binary created during
// a previous Windows self-update. Safe to call on every CLI startup.
func CleanupStaleBinary() {
	exe, err := resolveExecutablePath("")
	if err != nil || exe == "" {
		return
	}
	_ = os.Remove(exe + staleSuffix)
}

func resolveExecutablePath(override string) (string, error) {
	p := override
	if p == "" {
		var err error
		p, err = os.Executable()
		if err != nil {
			return "", fmt.Errorf("resolve executable path: %w", err)
		}
	}
	if resolved, err := filepath.EvalSymlinks(p); err == nil {
		return resolved, nil
	}
	return p, nil
}

// ReleaseURL returns the GitHub release page URL for tag.
func (u *Updater) ReleaseURL(tag string) string {
	return fmt.Sprintf("%s/%s/releases/tag/%s", u.webBase(), u.repo(), tag)
}

// ResolveLatest determines the latest available SemVer tag from GitHub Releases.
// For stable releases, it first uses the lightweight HTTP redirect on /releases/latest
// (avoiding unauthenticated GitHub API rate limits) and falls back to the REST API.
func (u *Updater) ResolveLatest(ctx context.Context, prerelease bool) (string, error) {
	if !prerelease {
		if tag, err := u.resolveLatestViaRedirect(ctx); err == nil {
			return tag, nil
		}
		return u.resolveLatestViaAPI(ctx, false)
	}
	return u.resolveLatestViaAPI(ctx, true)
}

func (u *Updater) resolveLatestViaRedirect(ctx context.Context) (string, error) {
	url := fmt.Sprintf("%s/%s/releases/latest", u.webBase(), u.repo())
	cli := *u.client()
	cli.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		return http.ErrUseLastResponse
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "hollow-updater")
	resp, err := cli.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	loc := resp.Header.Get("Location")
	if resp.StatusCode >= 300 && resp.StatusCode < 400 && loc != "" {
		idx := strings.LastIndex(loc, "/tag/")
		if idx >= 0 {
			tag := strings.TrimSpace(loc[idx+5:])
			if sv, perr := ParseSemVer(tag); perr == nil {
				return sv.Raw, nil
			}
		}
	}
	return "", fmt.Errorf("redirect lookup returned status %d", resp.StatusCode)
}

func (u *Updater) resolveLatestViaAPI(ctx context.Context, prerelease bool) (string, error) {
	type ghRelease struct {
		TagName    string `json:"tag_name"`
		Draft      bool   `json:"draft"`
		Prerelease bool   `json:"prerelease"`
	}

	if !prerelease {
		url := fmt.Sprintf("%s/repos/%s/releases/latest", u.apiBase(), u.repo())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return "", err
		}
		req.Header.Set("User-Agent", "hollow-updater")
		req.Header.Set("Accept", "application/vnd.github+json")
		resp, err := u.client().Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("github releases/latest returned HTTP %d", resp.StatusCode)
		}
		var rel ghRelease
		if err := json.NewDecoder(resp.Body).Decode(&rel); err != nil {
			return "", err
		}
		sv, err := ParseSemVer(rel.TagName)
		if err != nil {
			return "", err
		}
		return sv.Raw, nil
	}

	url := fmt.Sprintf("%s/repos/%s/releases?per_page=20", u.apiBase(), u.repo())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "hollow-updater")
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := u.client().Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("github releases returned HTTP %d", resp.StatusCode)
	}
	var rels []ghRelease
	if err := json.NewDecoder(resp.Body).Decode(&rels); err != nil {
		return "", err
	}
	var best SemVer
	found := false
	for _, r := range rels {
		if r.Draft {
			continue
		}
		sv, err := ParseSemVer(r.TagName)
		if err != nil {
			continue
		}
		if !found || sv.Compare(best) > 0 {
			best = sv
			found = true
		}
	}
	if !found {
		return "", errors.New("no SemVer releases found")
	}
	return best.Raw, nil
}

// Check queries GitHub Releases without modifying the local binary.
func (u *Updater) Check(ctx context.Context, opts Options) (*Result, error) {
	targetTag := opts.TargetVersion
	if targetTag != "" {
		sv, err := ParseSemVer(targetTag)
		if err != nil {
			return nil, fmt.Errorf("invalid target version %q: %w", targetTag, err)
		}
		targetTag = sv.Raw
	} else {
		var err error
		targetTag, err = u.ResolveLatest(ctx, opts.Prerelease)
		if err != nil {
			return nil, fmt.Errorf("resolve latest release: %w", err)
		}
	}
	avail := IsNewer(opts.CurrentVersion, targetTag)
	if opts.TargetVersion != "" && opts.CurrentVersion != targetTag {
		avail = true
	}
	return &Result{
		CurrentVersion:  opts.CurrentVersion,
		LatestVersion:   targetTag,
		UpdateAvailable: avail,
		ReleaseURL:      u.ReleaseURL(targetTag),
		CheckOnly:       true,
	}, nil
}

// ArchiveName returns the release archive filename for a given version, OS, and architecture.
func ArchiveName(tag, goos, goarch string) (archive string, binName string, err error) {
	switch goos {
	case "darwin", "linux":
		if goarch != "amd64" && goarch != "arm64" {
			return "", "", fmt.Errorf("unsupported arch %s/%s", goos, goarch)
		}
		return fmt.Sprintf("hollow_%s_%s_%s.tar.gz", tag, goos, goarch), "hollow", nil
	case "windows":
		if goarch != "amd64" && goarch != "arm64" {
			return "", "", fmt.Errorf("unsupported arch %s/%s", goos, goarch)
		}
		return fmt.Sprintf("hollow_%s_%s_%s.zip", tag, goos, goarch), "hollow.exe", nil
	default:
		return "", "", fmt.Errorf("unsupported OS %q", goos)
	}
}

// Apply checks for an update, downloads the matching release archive and checksums.txt,
// verifies SHA-256, extracts the binary, and atomically replaces the target executable.
func (u *Updater) Apply(ctx context.Context, opts Options) (*Result, error) {
	chk, err := u.Check(ctx, opts)
	if err != nil {
		return nil, err
	}
	chk.CheckOnly = false

	targetPath, err := resolveExecutablePath(opts.TargetPath)
	if err != nil {
		return nil, err
	}
	chk.BinaryPath = targetPath

	if !chk.UpdateAvailable && !opts.Force {
		return chk, nil
	}

	goos := opts.GOOS
	if goos == "" {
		goos = runtime.GOOS
	}
	goarch := opts.GOARCH
	if goarch == "" {
		goarch = runtime.GOARCH
	}

	archiveName, binName, err := ArchiveName(chk.LatestVersion, goos, goarch)
	if err != nil {
		return nil, err
	}
	baseDL := fmt.Sprintf("%s/%s/releases/download/%s", u.webBase(), u.repo(), chk.LatestVersion)

	checksumBytes, err := u.downloadBytes(ctx, baseDL+"/checksums.txt", 1<<20)
	if err != nil {
		return nil, fmt.Errorf("download checksums.txt: %w", err)
	}
	expectedHash, err := parseChecksum(checksumBytes, archiveName)
	if err != nil {
		return nil, err
	}

	archiveBytes, err := u.downloadBytes(ctx, baseDL+"/"+archiveName, maxArchiveBytes)
	if err != nil {
		return nil, fmt.Errorf("download %s: %w", archiveName, err)
	}
	sum := sha256.Sum256(archiveBytes)
	actualHash := hex.EncodeToString(sum[:])
	if !strings.EqualFold(actualHash, expectedHash) {
		return nil, fmt.Errorf("checksum mismatch for %s: expected %s, got %s", archiveName, expectedHash, actualHash)
	}

	var binBytes []byte
	if strings.HasSuffix(archiveName, ".tar.gz") {
		binBytes, err = extractFromTarGz(archiveBytes, binName)
	} else {
		binBytes, err = extractFromZip(archiveBytes, binName)
	}
	if err != nil {
		return nil, fmt.Errorf("extract %s from %s: %w", binName, archiveName, err)
	}

	if err := replaceBinaryAtomic(targetPath, binBytes, goos == "windows"); err != nil {
		return nil, err
	}

	chk.Updated = true
	return chk, nil
}

func (u *Updater) downloadBytes(ctx context.Context, url string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "hollow-updater")
	resp, err := u.client().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d from %s", resp.StatusCode, url)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("download exceeded safety cap (%d bytes)", maxBytes)
	}
	return data, nil
}

func parseChecksum(checksumFile []byte, filename string) (string, error) {
	sc := bufio.NewScanner(bytes.NewReader(checksumFile))
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 2 {
			name := strings.TrimPrefix(fields[1], "*")
			if name == filename {
				h := strings.ToLower(fields[0])
				if len(h) != 64 {
					return "", fmt.Errorf("malformed sha256 entry for %s", filename)
				}
				return h, nil
			}
		}
	}
	return "", fmt.Errorf("checksum entry for %s not found in checksums.txt", filename)
}

func extractFromTarGz(archive []byte, wantName string) ([]byte, error) {
	gr, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	tr := tar.NewReader(gr)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		clean := path.Clean(strings.ReplaceAll(hdr.Name, "\\", "/"))
		if strings.HasPrefix(clean, "..") || strings.HasPrefix(clean, "/") {
			continue
		}
		if path.Base(clean) == wantName {
			if hdr.Size > maxBinaryBytes {
				return nil, fmt.Errorf("binary %q exceeds max allowed size", wantName)
			}
			b, err := io.ReadAll(io.LimitReader(tr, maxBinaryBytes+1))
			if err != nil {
				return nil, err
			}
			if int64(len(b)) > maxBinaryBytes {
				return nil, fmt.Errorf("binary %q exceeds max allowed size", wantName)
			}
			if len(b) == 0 {
				return nil, fmt.Errorf("binary %q is empty", wantName)
			}
			return b, nil
		}
	}
	return nil, fmt.Errorf("binary %q not found in tar.gz", wantName)
}

func extractFromZip(archive []byte, wantName string) ([]byte, error) {
	zr, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
	if err != nil {
		return nil, err
	}
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		clean := path.Clean(strings.ReplaceAll(f.Name, "\\", "/"))
		if strings.HasPrefix(clean, "..") || strings.HasPrefix(clean, "/") {
			continue
		}
		if strings.EqualFold(path.Base(clean), wantName) {
			if f.UncompressedSize64 > uint64(maxBinaryBytes) {
				return nil, fmt.Errorf("binary %q exceeds max allowed size", wantName)
			}
			rc, err := f.Open()
			if err != nil {
				return nil, err
			}
			b, rerr := io.ReadAll(io.LimitReader(rc, maxBinaryBytes+1))
			_ = rc.Close()
			if rerr != nil {
				return nil, rerr
			}
			if int64(len(b)) > maxBinaryBytes {
				return nil, fmt.Errorf("binary %q exceeds max allowed size", wantName)
			}
			if len(b) == 0 {
				return nil, fmt.Errorf("binary %q is empty", wantName)
			}
			return b, nil
		}
	}
	return nil, fmt.Errorf("binary %q not found in zip", wantName)
}

func replaceBinaryAtomic(targetPath string, newBytes []byte, windowsSwap bool) error {
	dir := filepath.Dir(targetPath)
	perm := os.FileMode(0o755)
	if fi, err := os.Stat(targetPath); err == nil {
		perm = fi.Mode().Perm()
		if perm&0o100 == 0 {
			perm |= 0o755
		}
	}

	var rnd [6]byte
	_, _ = rand.Read(rnd[:])
	tmpPath := filepath.Join(dir, fmt.Sprintf(".hollow-update-%s.tmp", hex.EncodeToString(rnd[:])))
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		return fmt.Errorf("stage updated binary in %s (try running with elevated permissions): %w", dir, err)
	}
	if _, err := f.Write(newBytes); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write staged binary: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync staged binary: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if !windowsSwap {
		_ = os.Chmod(tmpPath, perm)
		if err := os.Rename(tmpPath, targetPath); err != nil {
			_ = os.Remove(tmpPath)
			return fmt.Errorf("replace %s (try running with sudo): %w", targetPath, err)
		}
		return nil
	}

	// Windows cannot overwrite a running executable directly, but DOES allow renaming it to .old
	// and moving the new binary into place. The .old file is removed on next startup if still locked.
	oldPath := targetPath + staleSuffix
	_ = os.Remove(oldPath)
	movedOld := false
	if _, err := os.Stat(targetPath); err == nil {
		if err := os.Rename(targetPath, oldPath); err != nil {
			_ = os.Remove(tmpPath)
			return fmt.Errorf("move current binary aside (%s): %w", oldPath, err)
		}
		movedOld = true
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		if movedOld {
			_ = os.Rename(oldPath, targetPath)
		}
		_ = os.Remove(tmpPath)
		return fmt.Errorf("install updated binary to %s: %w", targetPath, err)
	}
	// Best-effort immediate cleanup (succeeds when targetPath is not currently running).
	_ = os.Remove(oldPath)
	return nil
}

// =========================================================================
// Throttled 24h Passive Update Check & Daemon Auto-Update Loop
// =========================================================================

type cachedCheckState struct {
	CheckedAt     time.Time `json:"checked_at"`
	LatestVersion string    `json:"latest_version"`
	ReleaseURL    string    `json:"release_url"`
}

// CheckCached checks for a newer stable release at most once per ttl, persisting state
// under dataDir/update_check.json. It returns nil silently when:
//   - HOLLOW_NO_UPDATE_CHECK is set (non-empty, not "0")
//   - currentVersion is not a tagged SemVer release (e.g. local "dev" builds)
//   - no newer release exists or the network is unavailable.
func (u *Updater) CheckCached(ctx context.Context, dataDir, currentVersion string, ttl time.Duration) *Result {
	if v := strings.TrimSpace(os.Getenv("HOLLOW_NO_UPDATE_CHECK")); v != "" && v != "0" && !strings.EqualFold(v, "false") {
		return nil
	}
	if _, err := ParseSemVer(currentVersion); err != nil {
		return nil
	}
	if ttl <= 0 {
		ttl = DefaultCheckTTL
	}

	cachePath := filepath.Join(dataDir, checkCacheFilename)
	var st cachedCheckState
	if b, err := os.ReadFile(cachePath); err == nil && json.Unmarshal(b, &st) == nil {
		if st.LatestVersion != "" && time.Since(st.CheckedAt) < ttl {
			if IsNewer(currentVersion, st.LatestVersion) {
				return &Result{
					CurrentVersion:  currentVersion,
					LatestVersion:   st.LatestVersion,
					UpdateAvailable: true,
					ReleaseURL:      st.ReleaseURL,
					CheckOnly:       true,
				}
			}
			return nil
		}
	}

	checkCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	res, err := u.Check(checkCtx, Options{CurrentVersion: currentVersion})
	if err != nil {
		return nil
	}
	st = cachedCheckState{
		CheckedAt:     time.Now().UTC(),
		LatestVersion: res.LatestVersion,
		ReleaseURL:    res.ReleaseURL,
	}
	if dataDir != "" {
		_ = os.MkdirAll(dataDir, 0o700)
		if b, merr := json.MarshalIndent(st, "", "  "); merr == nil {
			_ = os.WriteFile(cachePath, b, 0o600)
		}
	}
	if !res.UpdateAvailable {
		return nil
	}
	return res
}

// StartAutoUpdateLoop periodically checks for newer releases and atomically upgrades the binary
// on disk without disrupting active FUSE mounts or sync loops. The new binary takes effect on
// the next restart. Stops cleanly when ctx is canceled.
func (u *Updater) StartAutoUpdateLoop(ctx context.Context, currentVersion string, interval time.Duration, prerelease bool, logf func(format string, args ...any)) {
	if interval <= 0 {
		interval = DefaultCheckTTL
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	go func() {
		installedVersion := currentVersion
		runOnce := func() {
			// Skip auto-upgrade on untagged dev builds so local development binaries are never overwritten.
			if _, err := ParseSemVer(installedVersion); err != nil {
				return
			}
			callCtx, cancel := context.WithTimeout(ctx, 3*time.Minute)
			defer cancel()
			res, err := u.Apply(callCtx, Options{
				CurrentVersion: installedVersion,
				Prerelease:     prerelease,
			})
			if err != nil {
				logf("auto-update: check/install failed: %v", err)
				return
			}
			if res.Updated {
				logf("auto-update: upgraded binary %s -> %s at %s (will activate on next restart)",
					installedVersion, res.LatestVersion, res.BinaryPath)
				installedVersion = res.LatestVersion
			}
		}

		// Initial delayed check shortly after startup so daemon boot isn't slowed down.
		initTimer := time.NewTimer(15 * time.Second)
		select {
		case <-ctx.Done():
			initTimer.Stop()
			return
		case <-initTimer.C:
			runOnce()
		}

		tk := time.NewTicker(interval)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tk.C:
				runOnce()
			}
		}
	}()
}
