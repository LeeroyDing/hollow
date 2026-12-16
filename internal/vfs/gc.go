package vfs

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/zan/hollow/internal/meta"
)

const (
	// Virtual inode encoding for read-only /.snapshots/<name>/... browsing.
	snapRootIno int64 = 1 << 57
	snapBit     int64 = 1 << 56
	snapInoMask int64 = (1 << 36) - 1
)

func isSnapIno(ino int64) bool {
	return ino == snapRootIno || (ino&snapBit) != 0
}

func encodeSnapIno(snapID, origIno int64) int64 {
	return snapBit | (snapID << 36) | (origIno & snapInoMask)
}

func decodeSnapIno(ino int64) (snapID, origIno int64) {
	return (ino &^ snapBit) >> 36, ino & snapInoMask
}

// GCOptions controls hollow gc behavior.
type GCOptions struct {
	DryRun           bool            // compute plan without modifying DB or cloud
	MinLiveRatio     float64         // sparse packs with 0 < liveRatio < MinLiveRatio get repacked (default 0.60)
	MinPackSize      int64           // compact healthy tiny packs smaller than this threshold when >=2 exist (0 = disabled; CLI defaults 4 MiB)
	TargetPackSize   int64           // target repacked .hpk size (default 32 MiB)
	Permanent        bool            // false = move old packs to Drive Trash (30-day undo); true = permanent DELETE
	AllowRepack      bool            // false = Gear-1 dead-pack-only (0 bandwidth); true = dead + sparse + tiny repack
	GracePeriod      time.Duration   // skip packs newer than GracePeriod (e.g. 24h for Auto-GC, 0 for manual)
	FilterPackIDs    map[string]bool // if non-nil, only consider packs in this set (used by Purge)
	ScanCloudOrphans bool            // also list backend packs/ and remove any untracked .hpk left by an earlier crash
	SkipSnapshot     bool            // only for internal unit tests; production ALWAYS uploads cloud snapshot first!
}

type GCReport struct {
	DryRun           bool  `json:"dry_run"`
	DeadPacks        int   `json:"dead_packs"`
	SparsePacks      int   `json:"sparse_packs"`
	TinyPacks        int   `json:"tiny_packs"`
	HealthyPacks     int   `json:"healthy_packs"`
	SkippedGrace     int   `json:"skipped_grace"`
	NewPacks         int   `json:"new_packs"`
	MovedBlobs       int   `json:"moved_blobs"`
	DeletedBlobs     int   `json:"deleted_blobs"`
	CloudOrphans     int   `json:"cloud_orphans"`
	ReclaimableBytes int64 `json:"reclaimable_bytes"`
	ReclaimedBytes   int64 `json:"reclaimed_bytes"`
	DownloadBytes    int64 `json:"download_bytes"`
	UploadBytes      int64 `json:"upload_bytes"`
	SnapshotUploaded bool  `json:"snapshot_uploaded"`
}

func newGCPackID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "p_" + hex.EncodeToString(b[:])
}

// RunGC performs 3-stage garbage collection and zero-decrypt ciphertext defragmentation:
//  1. Mark purely in local SQLite (0 network requests): Dead (0% live), Sparse (< MinLiveRatio), Healthy.
//  2. Zero-decrypt repack of Sparse packs' live blobs (sorted by directory locality; AEAD does not bind pack_id/offset).
//  3. Two-phase atomic commit: CommitGC -> MANDATORY cloud metadata snapshot -> Trash/Delete old packs!
func (f *FS) RunGC(ctx context.Context, opt GCOptions) (*GCReport, error) {
	f.gcMu.Lock()
	defer f.gcMu.Unlock()

	if opt.MinLiveRatio <= 0 || opt.MinLiveRatio > 1.0 {
		opt.MinLiveRatio = 0.60
	}
	if opt.TargetPackSize <= 0 {
		opt.TargetPackSize = 32 * 1024 * 1024
	}

	infos, err := f.meta.AnalyzeGC()
	if err != nil {
		return nil, fmt.Errorf("analyze gc: %w", err)
	}

	nowNS := time.Now().UnixNano()
	graceCutoff := nowNS - opt.GracePeriod.Nanoseconds()

	rep := &GCReport{DryRun: opt.DryRun}
	var deadPacks []meta.PackGCInfo
	var sparsePacks []meta.PackGCInfo
	var tinyCandidates []meta.PackGCInfo
	var tinyLiveBytes int64

	tinyCutoff := opt.MinPackSize
	if tinyCutoff > opt.TargetPackSize/2 {
		tinyCutoff = opt.TargetPackSize / 2
	}

	for _, info := range infos {
		if opt.FilterPackIDs != nil && !opt.FilterPackIDs[info.Pack.PackID] {
			continue
		}
		if opt.GracePeriod > 0 && info.Pack.CreatedNS > graceCutoff {
			rep.SkippedGrace++
			continue
		}
		if len(info.LiveBlobs) == 0 {
			deadPacks = append(deadPacks, info)
			rep.DeadPacks++
			rep.ReclaimableBytes += info.Pack.Size
			rep.DeletedBlobs += len(info.DeadBlobs)
		} else if info.LiveRatio < opt.MinLiveRatio {
			sparsePacks = append(sparsePacks, info)
			rep.SparsePacks++
			if opt.AllowRepack {
				rep.ReclaimableBytes += info.DeadBytes
				if len(info.LiveBlobs) >= 4 {
					rep.DownloadBytes += info.Pack.Size
				} else {
					rep.DownloadBytes += info.LiveBytes
				}
				rep.UploadBytes += info.LiveBytes
				rep.MovedBlobs += len(info.LiveBlobs)
				rep.DeletedBlobs += len(info.DeadBlobs)
			}
		} else if opt.FilterPackIDs == nil && tinyCutoff > 0 && info.Pack.Size < tinyCutoff {
			tinyCandidates = append(tinyCandidates, info)
			tinyLiveBytes += info.LiveBytes
		} else {
			rep.HealthyPacks++
		}
	}

	// Only compact tiny packs when doing so strictly reduces cloud pack count
	// (>=2 tiny packs that merge into fewer packs, or piggybacking on sparse repack).
	var tinyPacks []meta.PackGCInfo
	estMergedTiny := (tinyLiveBytes + opt.TargetPackSize - 1) / opt.TargetPackSize
	if (len(tinyCandidates) >= 2 && estMergedTiny < int64(len(tinyCandidates))) ||
		(len(tinyCandidates) >= 1 && len(sparsePacks) >= 1) {
		tinyPacks = tinyCandidates
		rep.TinyPacks = len(tinyPacks)
		if opt.AllowRepack {
			for _, tp := range tinyPacks {
				rep.ReclaimableBytes += tp.DeadBytes
				if len(tp.LiveBlobs) >= 4 {
					rep.DownloadBytes += tp.Pack.Size
				} else {
					rep.DownloadBytes += tp.LiveBytes
				}
				rep.UploadBytes += tp.LiveBytes
				rep.MovedBlobs += len(tp.LiveBlobs)
				rep.DeletedBlobs += len(tp.DeadBlobs)
			}
		}
	} else {
		rep.HealthyPacks += len(tinyCandidates)
	}

	var cloudOrphans []struct {
		remoteID string
		size     int64
	}
	if opt.ScanCloudOrphans && f.packer.ActiveUploads() == 0 {
		knownRemote := make(map[string]bool, len(infos))
		for _, info := range infos {
			knownRemote[info.Pack.RemoteID] = true
		}
		if remotePacks, lerr := f.backend.ListPacks(ctx); lerr == nil {
			for _, rp := range remotePacks {
				if knownRemote[rp.RemoteID] {
					continue
				}
				if opt.GracePeriod > 0 && time.Since(rp.ModTime) < opt.GracePeriod {
					continue
				}
				cloudOrphans = append(cloudOrphans, struct {
					remoteID string
					size     int64
				}{remoteID: rp.RemoteID, size: rp.Size})
				rep.CloudOrphans++
				rep.ReclaimableBytes += rp.Size
			}
		} else {
			log.Printf("gc: cloud orphan scan warning: %v", lerr)
		}
	}

	if opt.DryRun {
		return rep, nil
	}
	if !opt.AllowRepack {
		sparsePacks = nil
		tinyPacks = nil
	}
	repackPacks := make([]meta.PackGCInfo, 0, len(sparsePacks)+len(tinyPacks))
	repackPacks = append(repackPacks, sparsePacks...)
	repackPacks = append(repackPacks, tinyPacks...)
	if len(deadPacks) == 0 && len(repackPacks) == 0 && len(cloudOrphans) == 0 {
		return rep, nil
	}

	// Stage 2: Zero-decrypt ciphertext repack for sparsePacks + tinyPacks (re-clustered by directory locality).
	type fetchedCipher struct {
		blob   meta.Blob
		cipher []byte
		locKey string
	}
	var allLive []fetchedCipher
	var actualDownload int64

	if len(repackPacks) > 0 {
		// Fetch raw ciphertext for each sparse/tiny pack (1 whole-pack GET if >=4 live blobs, else targeted Range GETs).
		var liveHashes []string
		for _, sp := range repackPacks {
			for _, b := range sp.LiveBlobs {
				liveHashes = append(liveHashes, b.Hash)
			}
		}
		locKeys, _ := f.meta.BlobLocalityKeys(liveHashes)

		var fetchMu sync.Mutex
		var fetchWG sync.WaitGroup
		var firstErr error
		sem := make(chan struct{}, 8)

		for _, sp := range repackPacks {
			sp := sp
			sem <- struct{}{}
			fetchWG.Add(1)
			go func() {
				defer fetchWG.Done()
				defer func() { <-sem }()
				if len(sp.LiveBlobs) >= 4 {
					// 1 HTTP GET for the whole old pack, slice live ciphertexts in RAM.
					rawPack, err := f.backend.GetRange(ctx, sp.Pack.RemoteID, 0, -1)
					if err != nil {
						fetchMu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("gc fetch sparse pack %s: %w", sp.Pack.PackID, err)
						}
						fetchMu.Unlock()
						return
					}
					fetchMu.Lock()
					actualDownload += int64(len(rawPack))
					for _, b := range sp.LiveBlobs {
						if b.PackOffset+b.EncLen > int64(len(rawPack)) {
							if firstErr == nil {
								firstErr = fmt.Errorf("gc blob %s out of range in pack %s", b.Hash, sp.Pack.PackID)
							}
							break
						}
						c := append([]byte(nil), rawPack[b.PackOffset:b.PackOffset+b.EncLen]...)
						lk := locKeys[b.Hash]
						if lk == "" {
							lk = fmt.Sprintf("z_%s_%016d", b.PackID, b.PackOffset)
						}
						allLive = append(allLive, fetchedCipher{blob: b, cipher: c, locKey: lk})
					}
					fetchMu.Unlock()
				} else {
					// <= 3 live blobs: exact Range-GET per live blob!
					for _, b := range sp.LiveBlobs {
						c, err := f.backend.GetRange(ctx, sp.Pack.RemoteID, b.PackOffset, b.EncLen)
						if err != nil {
							fetchMu.Lock()
							if firstErr == nil {
								firstErr = fmt.Errorf("gc range fetch blob %s: %w", b.Hash, err)
							}
							fetchMu.Unlock()
							return
						}
						lk := locKeys[b.Hash]
						if lk == "" {
							lk = fmt.Sprintf("z_%s_%016d", b.PackID, b.PackOffset)
						}
						fetchMu.Lock()
						actualDownload += int64(len(c))
						allLive = append(allLive, fetchedCipher{blob: b, cipher: c, locKey: lk})
						fetchMu.Unlock()
					}
				}
			}()
		}
		fetchWG.Wait()
		if firstErr != nil {
			return nil, firstErr
		}
	}

	// Re-cluster live blobs by directory locality so cold directory reads are even faster after GC!
	sort.Slice(allLive, func(i, j int) bool {
		return allLive[i].locKey < allLive[j].locKey
	})

	// Build and upload new compacted .hpk packs (zero decryption, zero re-encryption!).
	var newPacks []meta.Pack
	var moves []meta.BlobMove
	var actualUpload int64

	if len(allLive) > 0 {
		var curBuf bytes.Buffer
		var curMoves []meta.BlobMove
		curID := newGCPackID()

		uploadCur := func() error {
			if len(curMoves) == 0 {
				return nil
			}
			rid, err := f.backend.PutPack(ctx, curID, curBuf.Bytes())
			if err != nil {
				return fmt.Errorf("gc upload compacted pack %s: %w", curID, err)
			}
			actualUpload += int64(curBuf.Len())
			newPacks = append(newPacks, meta.Pack{
				PackID:    curID,
				RemoteID:  rid,
				Size:      int64(curBuf.Len()),
				BlobCount: len(curMoves),
				CreatedNS: time.Now().UnixNano(),
			})
			moves = append(moves, curMoves...)
			curID = newGCPackID()
			curBuf.Reset()
			curMoves = nil
			return nil
		}

		for _, fc := range allLive {
			if int64(curBuf.Len()) > 0 && int64(curBuf.Len()+len(fc.cipher)) > opt.TargetPackSize+64*1024 {
				if err := uploadCur(); err != nil {
					return nil, err
				}
			}
			off := int64(curBuf.Len())
			curBuf.Write(fc.cipher)
			curMoves = append(curMoves, meta.BlobMove{
				Hash:      fc.blob.Hash,
				NewPackID: curID,
				NewOffset: off,
			})
		}
		if err := uploadCur(); err != nil {
			return nil, err
		}
	}

	// Collect dead blobs and obsolete old packs.
	var deadBlobHashes []string
	var oldPackIDs []string
	oldPackByID := make(map[string]meta.Pack)
	for _, dp := range deadPacks {
		oldPackIDs = append(oldPackIDs, dp.Pack.PackID)
		oldPackByID[dp.Pack.PackID] = dp.Pack
		for _, b := range dp.DeadBlobs {
			deadBlobHashes = append(deadBlobHashes, b.Hash)
		}
	}
	for _, sp := range repackPacks {
		oldPackIDs = append(oldPackIDs, sp.Pack.PackID)
		oldPackByID[sp.Pack.PackID] = sp.Pack
		for _, b := range sp.DeadBlobs {
			deadBlobHashes = append(deadBlobHashes, b.Hash)
		}
	}

	// Stage 3a: Atomic SQLite switch linearized against Packer's dedup/large-file blob pins
	// so live GC can NEVER delete a blob an in-flight upload is referencing!
	var removedPackIDs []string
	var deletedBlobs []string
	err = f.packer.WithGCCommitLock(func(isPinned func(string) bool) error {
		var cerr error
		removedPackIDs, deletedBlobs, cerr = f.meta.CommitGCProtected(newPacks, moves, deadBlobHashes, oldPackIDs, isPinned)
		return cerr
	})
	if err != nil {
		return nil, fmt.Errorf("commit gc: %w", err)
	}

	// Invalidate in-memory extent & pack caches immediately so readers use the new pack locations.
	f.invalidateAllCaches()

	// Stage 3b: MANDATORY cloud metadata snapshot BEFORE removing any old pack on cloud!
	// If this fails, we keep old packs intact so disaster recovery can never see dangling pack IDs.
	if !opt.SkipSnapshot && len(removedPackIDs) > 0 {
		if _, _, _, _, err := f.SnapshotMeta(ctx); err != nil {
			return nil, fmt.Errorf("gc aborted cloud pack deletion because metadata snapshot upload failed: %w", err)
		}
		rep.SnapshotUploaded = true
	}

	// Stage 3c: Trash (30-day safety net) or permanently Delete obsolete old packs on cloud,
	// and evict dead blobs from local SSD cache.
	var reclaimed int64
	for _, pid := range removedPackIDs {
		oldP := oldPackByID[pid]
		var derr error
		if opt.Permanent {
			derr = f.backend.Delete(ctx, oldP.RemoteID)
		} else {
			derr = f.backend.Trash(ctx, oldP.RemoteID)
		}
		if derr != nil {
			log.Printf("gc: warning removing old pack %s (%s): %v", pid, oldP.RemoteID, derr)
			continue
		}
		reclaimed += oldP.Size
	}
	for _, co := range cloudOrphans {
		var derr error
		if opt.Permanent {
			derr = f.backend.Delete(ctx, co.remoteID)
		} else {
			derr = f.backend.Trash(ctx, co.remoteID)
		}
		if derr != nil {
			log.Printf("gc: warning removing cloud orphan %s: %v", co.remoteID, derr)
			continue
		}
		reclaimed += co.size
	}
	for _, h := range deletedBlobs {
		f.cache.EvictBlob(h)
	}

	rep.NewPacks = len(newPacks)
	rep.DownloadBytes = actualDownload
	rep.UploadBytes = actualUpload
	rep.ReclaimedBytes = reclaimed - actualUpload
	if rep.ReclaimedBytes < 0 {
		rep.ReclaimedBytes = 0
	}
	return rep, nil
}

// PurgePath removes relPath from active tree AND every historical snapshot, then runs
// targeted GC on all affected packs so purged ciphertext is scrubbed out of cloud storage.
func (f *FS) PurgePath(ctx context.Context, relPath string, permanent bool) (removedNodes int, rep *GCReport, err error) {
	removedNodes, affectedPacks, err := f.meta.PurgePath(relPath)
	if err != nil {
		return 0, nil, err
	}
	f.invalidateAllCaches()
	if len(affectedPacks) == 0 {
		return removedNodes, &GCReport{}, nil
	}
	// MinLiveRatio=1.0 forces repacking any pack that lost even 1 byte from the purged path!
	rep, err = f.RunGC(ctx, GCOptions{
		DryRun:        false,
		MinLiveRatio:  1.0,
		Permanent:     permanent,
		AllowRepack:   true,
		GracePeriod:   0,
		FilterPackIDs: affectedPacks,
	})
	return removedNodes, rep, err
}

func (f *FS) invalidateAllCaches() {
	f.extMu.Lock()
	f.extCache = make(map[int64]extCacheEntry)
	f.extMu.Unlock()
	f.packInfoMu.Lock()
	f.packBlobs = make(map[string][]meta.Blob)
	f.packInfoMu.Unlock()
	f.hitMu.Lock()
	f.packHits = make(map[string]*packHitRecord)
	f.hitMu.Unlock()
	f.refreshPinnedBlobs()
}

// RestoreLocalDir reverses OffloadLocalDir: hydrates every file in the offloaded subtree
// back into a real local directory, verifies sizes, and atomically replaces the symlink/junction.
func (f *FS) RestoreLocalDir(ctx context.Context, origPath string) (fileCount int, totalBytes int64, err error) {
	absOrig, err := canonicalizePath(origPath)
	if err != nil {
		return 0, 0, err
	}
	rec, err := f.meta.GetOffload(absOrig)
	if err != nil {
		// Fallback to uncanonicalized Abs for records created prior to canonicalization.
		if alt, aerr := filepath.Abs(origPath); aerr == nil && alt != absOrig {
			if rec2, err2 := f.meta.GetOffload(alt); err2 == nil {
				absOrig = alt
				rec = rec2
				err = nil
			}
		}
		if err != nil {
			return 0, 0, fmt.Errorf("no offload record for %s: %w", absOrig, err)
		}
	}
	// Stop scheduling any new uploads for this offload immediately.
	canceledInos := f.cancelJobsForOrigPath(absOrig, rec.RootIno)
	fi, err := os.Lstat(absOrig)
	if err != nil {
		return 0, 0, err
	}
	// Ensure origPath is still a link/reparse point before replacing it.
	if fi.Mode()&os.ModeSymlink == 0 && fi.Mode().IsDir() {
		// On Windows, NTFS Junctions report ModeSymlink or ModeIrregular; if it's a normal real dir, abort safely!
		if _, rerr := os.Readlink(absOrig); rerr != nil {
			return 0, 0, fmt.Errorf("%s appears to be a real directory already, refusing to overwrite", absOrig)
		}
	}

	tmpDir := fmt.Sprintf("%s.hollow-restore-%d", absOrig, time.Now().UnixNano())
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return 0, 0, err
	}
	defer func() {
		if err != nil {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	var walkRestore func(ino int64, dstDir string) error
	walkRestore = func(ino int64, dstDir string) error {
		entries, err := f.meta.ListDir(ino)
		if err != nil {
			return err
		}
		for _, e := range entries {
			dst := filepath.Join(dstDir, e.Name)
			switch e.Inode.Kind {
			case meta.KindDir:
				if err := os.MkdirAll(dst, os.FileMode(e.Inode.Mode&0o7777)); err != nil {
					return err
				}
				if err := walkRestore(e.Inode.Ino, dst); err != nil {
					return err
				}
			case meta.KindSymlink:
				if err := os.Symlink(e.Inode.Target, dst); err != nil {
					return err
				}
			case meta.KindFile:
				outF, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, os.FileMode(e.Inode.Mode&0o7777))
				if err != nil {
					return err
				}
				buf := make([]byte, 1<<20)
				var off int64
				for off < e.Inode.Size {
					want := min(int64(len(buf)), e.Inode.Size-off)
					n, rerr := f.ReadAt(ctx, e.Inode.Ino, buf[:want], off)
					if n > 0 {
						if _, werr := outF.Write(buf[:n]); werr != nil {
							_ = outF.Close()
							return werr
						}
						off += int64(n)
					}
					if errors.Is(rerr, io.EOF) {
						break
					}
					if rerr != nil {
						_ = outF.Close()
						return rerr
					}
				}
				if cerr := outF.Close(); cerr != nil {
					return cerr
				}
				mt := time.Unix(0, e.Inode.MtimeNS)
				_ = os.Chtimes(dst, mt, mt)
				fileCount++
				totalBytes += off
			}
		}
		return nil
	}

	if err = walkRestore(rec.RootIno, tmpDir); err != nil {
		return 0, 0, fmt.Errorf("hydrate restore %s: %w", absOrig, err)
	}

	// Swap symlink/junction -> real restored directory.
	if err = os.Remove(absOrig); err != nil {
		return 0, 0, fmt.Errorf("remove link %s: %w", absOrig, err)
	}
	if err = os.Rename(tmpDir, absOrig); err != nil {
		return 0, 0, fmt.Errorf("rename restored dir into %s: %w", absOrig, err)
	}
	_ = f.meta.RemoveOffload(absOrig)
	if refs, derr := f.meta.DeleteSubtreeWithRefs(rec.RootIno); derr == nil {
		for _, r := range refs {
			f.cache.RemoveStagingFile(r.Ino, r.LocalPath)
		}
		f.clearCanceledInos(refs, canceledInos...)
	} else {
		f.clearCanceledInos(nil, canceledInos...)
	}
	f.invalidateAllCaches()
	return fileCount, totalBytes, nil
}

// Virtual /.snapshots/<name>/... read-only lookup helpers called by vfs.go.
func (f *FS) snapGetAttr(ino int64) (*meta.Inode, error) {
	if ino == snapRootIno {
		now := time.Now().UnixNano()
		return &meta.Inode{Ino: snapRootIno, Kind: meta.KindDir, Mode: 0o555, MtimeNS: now, CtimeNS: now, State: meta.StateCloudOnly}, nil
	}
	sid, origIno := decodeSnapIno(ino)
	n, err := f.meta.SnapGetInode(sid, origIno)
	if err != nil {
		return nil, err
	}
	n.Ino = ino
	return n, nil
}

func (f *FS) snapLookup(parentIno int64, name string) (*meta.Inode, error) {
	if parentIno == snapRootIno {
		rec, err := f.meta.GetSnapshotByName(name)
		if err != nil {
			return nil, err
		}
		n, err := f.meta.SnapGetInode(rec.SnapID, 1)
		if err != nil {
			return nil, err
		}
		n.Ino = encodeSnapIno(rec.SnapID, 1)
		return n, nil
	}
	sid, origParent := decodeSnapIno(parentIno)
	n, err := f.meta.SnapLookup(sid, origParent, name)
	if err != nil {
		return nil, err
	}
	n.Ino = encodeSnapIno(sid, n.Ino)
	return n, nil
}

func (f *FS) snapReadDir(parentIno int64) ([]meta.DirEntry, error) {
	if parentIno == snapRootIno {
		snaps, err := f.meta.ListSnapshots()
		if err != nil {
			return nil, err
		}
		out := make([]meta.DirEntry, 0, len(snaps))
		for _, s := range snaps {
			out = append(out, meta.DirEntry{
				Name: s.Name,
				Inode: meta.Inode{
					Ino:     encodeSnapIno(s.SnapID, 1),
					Kind:    meta.KindDir,
					Mode:    0o555,
					MtimeNS: s.CreatedNS,
					CtimeNS: s.CreatedNS,
					State:   meta.StateCloudOnly,
				},
			})
		}
		return out, nil
	}
	sid, origParent := decodeSnapIno(parentIno)
	entries, err := f.meta.SnapListDir(sid, origParent)
	if err != nil {
		return nil, err
	}
	for i := range entries {
		entries[i].Inode.Ino = encodeSnapIno(sid, entries[i].Inode.Ino)
	}
	return entries, nil
}

func (f *FS) snapLookupPath(relPath string) (*meta.Inode, error) {
	clean := path.Clean("/" + relPath)
	trimmed := strings.TrimPrefix(clean, "/.snapshots")
	if trimmed == "" || trimmed == "/" {
		return f.snapGetAttr(snapRootIno)
	}
	parts := strings.Split(strings.TrimPrefix(trimmed, "/"), "/")
	cur := snapRootIno
	var node *meta.Inode
	var err error
	for _, p := range parts {
		if p == "" {
			continue
		}
		node, err = f.snapLookup(cur, p)
		if err != nil {
			return nil, err
		}
		cur = node.Ino
	}
	return node, nil
}

// Background maintenance: debounced auto-snapshot after uploads + safe Gear-1 Auto-GC (dead packs only).
func (f *FS) startMaintenance(ctx context.Context) {
	f.maintStop = make(chan struct{})
	f.maintWG.Add(1)
	go func() {
		defer f.maintWG.Done()
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		lastAutoGC := time.Now()
		lastIndexSave := time.Now()

		for {
			select {
			case <-ctx.Done():
				return
			case <-f.maintStop:
				return
			case <-ticker.C:
				// 1. Auto-snapshot: if new packs were committed >=30s ago and uploads are idle.
				if f.cfg.AutoSnapshot && f.packer.ActiveUploads() == 0 {
					f.snapDirtyMu.Lock()
					need := f.metaDirtyForSnap && time.Since(f.lastCommitAt) >= 30*time.Second
					if need {
						f.metaDirtyForSnap = false
					}
					f.snapDirtyMu.Unlock()
					if need {
						if name, _, _, encB, err := f.SnapshotMeta(ctx); err != nil {
							log.Printf("auto-snapshot warning: %v", err)
							f.snapDirtyMu.Lock()
							f.metaDirtyForSnap = true
							f.snapDirtyMu.Unlock()
						} else {
							log.Printf("auto-snapshot uploaded %s (%.1f KiB)", name, float64(encB)/1024)
						}
					}
				}
				// 1b. Periodically persist S3-GDSF cache index so hotness survives daemon restarts/crashes.
				if time.Since(lastIndexSave) >= 60*time.Second {
					lastIndexSave = time.Now()
					_ = f.cache.SaveIndex()
				}
				// 2. Gear-1 Safe Auto-GC: reclaim 0%-live dead packs only (0 bandwidth!) after GracePeriod.
				if f.cfg.AutoGCInterval > 0 && time.Since(lastAutoGC) >= f.cfg.AutoGCInterval && f.packer.ActiveUploads() == 0 {
					lastAutoGC = time.Now()
					rep, err := f.RunGC(ctx, GCOptions{
						DryRun:       false,
						AllowRepack:  f.cfg.AutoRepack,
						MinLiveRatio: 0.60,
						Permanent:    false, // always use Drive Trash 30-day safety net for automatic GC
						GracePeriod:  f.cfg.AutoGCGrace,
					})
					if err != nil {
						log.Printf("auto-gc warning: %v", err)
					} else if rep.DeadPacks > 0 || rep.NewPacks > 0 {
						log.Printf("auto-gc: reclaimed %.1f MiB (%d dead packs, %d repacked)",
							float64(rep.ReclaimedBytes)/(1<<20), rep.DeadPacks, rep.NewPacks)
					}
				}
			}
		}
	}()
}
