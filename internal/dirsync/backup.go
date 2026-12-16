package dirsync

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

// RestoreReport summarizes one point-in-time backup snapshot restore.
type RestoreReport struct {
	SnapshotID      string `json:"snapshot_id"`
	RemotePrefix    string `json:"remote_prefix"`
	DestDir         string `json:"dest_dir"`
	RestoredFiles   int    `json:"restored_files"`
	RestoredDirs    int    `json:"restored_dirs"`
	RestoredLinks   int    `json:"restored_links"`
	RestoredBytes   int64  `json:"restored_bytes"`
	DownloadedBytes int64  `json:"downloaded_bytes"`
}

func buildBackupSnapshot(
	fc FolderConfig,
	deviceID string,
	note string,
	now time.Time,
	proj *hsync.Projection,
	eng *hsync.Engine,
) (*hsync.BackupSnapshot, error) {
	sub := extractRemoteSubtree(proj, fc.RemotePrefix)
	rels := make([]string, 0, len(sub))
	for rel, pe := range sub {
		if pe.IsConflictCopy {
			continue
		}
		rels = append(rels, rel)
	}
	sort.Strings(rels)

	entries := make([]hsync.BackupEntry, 0, len(rels))
	blobs := make(map[string]hsync.BlobRecord)
	var totalBytes int64
	var fileCount, dirCount int

	var digestBuf strings.Builder
	for _, rel := range rels {
		pe := sub[rel]
		ent := hsync.BackupEntry{
			RelPath:     rel,
			Kind:        pe.Kind,
			Mode:        pe.Mode,
			Size:        pe.Size,
			MtimeNS:     pe.MtimeNS,
			Target:      pe.Target,
			ContentHash: pe.ContentHash,
			Extents:     cloneExtents(pe.Extents),
		}
		entries = append(entries, ent)
		fmt.Fprintf(&digestBuf, "%s|%d|%d|%s|%s\n", rel, pe.Kind, pe.Size, pe.ContentHash, pe.Target)
		switch pe.Kind {
		case meta.KindDir:
			dirCount++
		case meta.KindFile:
			fileCount++
			totalBytes += pe.Size
			for _, ex := range pe.Extents {
				if _, seen := blobs[ex.BlobHash]; !seen {
					br, ok := eng.LookupLiveBlob(ex.BlobHash)
					if !ok {
						return nil, fmt.Errorf("backup snapshot: blob %s missing from pack catalog", ex.BlobHash)
					}
					blobs[ex.BlobHash] = br
				}
			}
		}
	}

	treeHash := crypto.HashHex(crypto.HashBytes([]byte(digestBuf.String())))
	snapID := fmt.Sprintf("%s-%s-%s",
		sanitizeSnapSlug(fc.ID),
		now.UTC().Format("20060102-150405"),
		randomHex(3),
	)

	return &hsync.BackupSnapshot{
		Version:      hsync.WireFormatVersion,
		ID:           snapID,
		FolderID:     fc.ID,
		RemotePrefix: fc.RemotePrefix,
		DeviceID:     deviceID,
		Policy:       string(fc.BackupPolicy),
		Note:         note,
		CreatedNS:    now.UnixNano(),
		TreeHash:     treeHash,
		FileCount:    fileCount,
		DirCount:     dirCount,
		TotalBytes:   totalBytes,
		Entries:      entries,
		Blobs:        blobs,
	}, nil
}

func sanitizeSnapSlug(s string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(s) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "backup"
	}
	return out
}

// ListBackupSnapshots returns all encrypted backup snapshots stored in the vault, optionally filtered by prefix.
func (m *Manager) ListBackupSnapshots(ctx context.Context, prefixFilter string) ([]hsync.BackupSnapshotSummary, error) {
	all, err := hsync.ListBackupSnapshots(ctx, m.syncStore, m.cfg.MasterKey)
	if err != nil {
		return nil, err
	}
	if prefixFilter == "" {
		return all, nil
	}
	norm, err := NormalizeRemotePrefix(prefixFilter)
	if err != nil {
		return nil, err
	}
	var out []hsync.BackupSnapshotSummary
	for _, s := range all {
		if s.RemotePrefix == norm {
			out = append(out, s)
		}
	}
	return out, nil
}

// DeleteBackupSnapshot removes a backup snapshot manifest so subsequent GC can reclaim unreferenced packs.
func (m *Manager) DeleteBackupSnapshot(ctx context.Context, snapID string) error {
	return hsync.DeleteBackupSnapshot(ctx, m.syncStore, snapID)
}

// RestoreBackupSnapshot restores any encrypted point-in-time backup snapshot bit-exact into destDir.
// Works on any machine with the master key without requiring FUSE/WinFsp or journal replay.
func (m *Manager) RestoreBackupSnapshot(ctx context.Context, snapID, destDir string) (*RestoreReport, error) {
	snap, _, err := hsync.GetBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, snapID)
	if err != nil {
		return nil, err
	}
	absDest, err := filepath.Abs(destDir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absDest, 0o755); err != nil {
		return nil, err
	}

	tmpDir := filepath.Join(absDest, stagingDirName)
	if err := os.MkdirAll(tmpDir, 0o700); err != nil {
		return nil, err
	}
	hideTempDir(tmpDir)
	defer os.RemoveAll(tmpDir)

	fetcher := newBlobFetcher(m.cfg.MasterKey, m.backend, m.blobCache, m.cfg.MaxDownloads)
	wantedHashes := make(map[string]bool, len(snap.Blobs))
	recs := make([]hsync.BlobRecord, 0, len(snap.Blobs))
	for h, br := range snap.Blobs {
		wantedHashes[h] = true
		recs = append(recs, br)
	}
	localSources := m.findLocalBlobSources(wantedHashes)

	// Coalesced prefetch for small/medium restore sets
	var prefetch []hsync.BlobRecord
	var prefBytes int64
	for _, br := range recs {
		if prefBytes+br.EncLen > 64*1024*1024 {
			break
		}
		prefetch = append(prefetch, br)
		prefBytes += br.EncLen
	}
	if err := fetcher.Prefetch(ctx, prefetch, localSources); err != nil {
		return nil, err
	}

	rep := &RestoreReport{
		SnapshotID:   snap.ID,
		RemotePrefix: snap.RemotePrefix,
		DestDir:      absDest,
	}

	// 1. Create directories top-down.
	var dirs []hsync.BackupEntry
	var leaves []hsync.BackupEntry
	for _, ent := range snap.Entries {
		if err := ValidateRelPath(ent.RelPath); err != nil {
			return nil, fmt.Errorf("invalid path in snapshot: %w", err)
		}
		if ent.Kind == meta.KindDir {
			dirs = append(dirs, ent)
		} else {
			leaves = append(leaves, ent)
		}
	}
	sort.Slice(dirs, func(i, j int) bool {
		di, dj := pathDepth(dirs[i].RelPath), pathDepth(dirs[j].RelPath)
		if di != dj {
			return di < dj
		}
		return dirs[i].RelPath < dirs[j].RelPath
	})
	for _, d := range dirs {
		abs := filepath.Join(absDest, filepath.FromSlash(d.RelPath))
		perm := os.FileMode(d.Mode) & os.ModePerm
		if perm == 0 {
			perm = 0o755
		}
		if err := os.MkdirAll(abs, perm|0o700); err != nil {
			return nil, err
		}
		rep.RestoredDirs++
	}

	lookupBlob := func(hash string) (hsync.BlobRecord, bool) {
		if br, ok := snap.Blobs[hash]; ok {
			return br, true
		}
		return m.eng.LookupLiveBlob(hash)
	}

	// 2. Restore files and symlinks atomically.
	for _, ent := range leaves {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dstAbs := filepath.Join(absDest, filepath.FromSlash(ent.RelPath))
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			return nil, err
		}
		switch ent.Kind {
		case meta.KindSymlink:
			tmpLink := filepath.Join(tmpDir, "sym_"+randomHex(6))
			if err := os.Symlink(ent.Target, tmpLink); err != nil {
				if isSymlinkPrivilegeErr(err) {
					continue
				}
				return nil, fmt.Errorf("restore symlink %s: %w", ent.RelPath, err)
			}
			if err := replaceFileAtomic(tmpLink, dstAbs); err != nil {
				_ = os.Remove(tmpLink)
				return nil, fmt.Errorf("restore symlink %s: %w", ent.RelPath, err)
			}
			rep.RestoredLinks++

		case meta.KindFile:
			tmpFile := filepath.Join(tmpDir, "rst_"+randomHex(6))
			if err := writeExtentsToTempFile(ctx, tmpFile, ent.Extents, ent.Size, ent.Mode, ent.MtimeNS, lookupBlob, fetcher, localSources); err != nil {
				return nil, fmt.Errorf("restore file %s: %w", ent.RelPath, err)
			}
			if err := replaceFileAtomic(tmpFile, dstAbs); err != nil {
				_ = os.Remove(tmpFile)
				return nil, fmt.Errorf("install restored file %s: %w", ent.RelPath, err)
			}
			if runtime.GOOS != "windows" && ent.Mode != 0 {
				_ = os.Chmod(dstAbs, os.FileMode(ent.Mode)&os.ModePerm)
			}
			rep.RestoredFiles++
			rep.RestoredBytes += ent.Size
		}
	}

	rep.DownloadedBytes = fetcher.DownloadedBytes()
	return rep, nil
}
