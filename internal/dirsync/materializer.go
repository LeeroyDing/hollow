package dirsync

import (
	"context"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

func diskMatchesBaseline(absPath string, b *BaselineEntry) (matches bool, exists bool, err error) {
	fi, lerr := os.Lstat(absPath)
	if lerr != nil {
		if os.IsNotExist(lerr) {
			return false, false, nil
		}
		return false, false, lerr
	}
	mode := fi.Mode()
	switch b.Kind {
	case meta.KindDir:
		return mode.IsDir(), true, nil
	case meta.KindSymlink:
		if mode&os.ModeSymlink == 0 {
			return false, true, nil
		}
		t, rerr := os.Readlink(absPath)
		if rerr != nil {
			return false, true, rerr
		}
		return t == b.Target, true, nil
	case meta.KindFile:
		if !mode.IsRegular() {
			return false, true, nil
		}
		if fi.Size() != b.Size || fi.ModTime().UnixNano() != b.MtimeNS {
			return false, true, nil
		}
		if b.InoID != 0 {
			dev, ino := getFileIdentity(absPath, fi)
			if ino != 0 && (dev != b.DevID || ino != b.InoID) {
				return false, true, nil
			}
		}
		return true, true, nil
	default:
		return false, true, nil
	}
}

func baselineMatchesRemoteObj(b *BaselineEntry, pe *hsync.ProjectedEntry) bool {
	if b == nil || pe == nil || b.IsConflict || pe.IsConflictCopy || b.Kind != pe.Kind {
		return false
	}
	if b.ObjID != "" && b.ObjID == pe.ObjID {
		return true
	}
	bSet := make(map[string]bool)
	for _, id := range b.AllObjIDs() {
		bSet[id] = true
	}
	for _, id := range allRemoteObjIDs(pe) {
		if bSet[id] {
			return true
		}
	}
	return false
}

// materializeBidirectional safely reconciles remoteProj (restricted to fc.RemotePrefix)
// into fc.LocalDir using 5 atomic, TOCTOU-guarded phases. It returns needRescan=true if
// any file was skipped because a concurrent local modification was detected mid-sync.
func materializeBidirectional(
	ctx context.Context,
	fc FolderConfig,
	eng *hsync.Engine,
	fetcher *blobFetcher,
	localSources map[string]localBlobLoc,
	baseline map[string]*BaselineEntry,
	remoteProj *hsync.Projection,
	rep *FolderReport,
) (needRescan bool, err error) {
	matcher := loadFolderIgnoreMatcher(fc)
	remoteByRel := extractRemoteSubtree(remoteProj, fc.RemotePrefix)

	// Filter ignored remote paths so we never materialize ignored patterns.
	for rel := range remoteByRel {
		if matcher.Match(path.Base(rel), rel) {
			delete(remoteByRel, rel)
		}
	}

	// Count conflicts within this folder's prefix.
	for _, pe := range remoteByRel {
		if pe.IsConflictCopy {
			rep.Conflicts++
		}
	}

	tmpDir := filepath.Join(fc.LocalDir, stagingDirName)
	tmpCreated := false
	ensureTmpDir := func() error {
		if tmpCreated {
			return nil
		}
		if err := os.MkdirAll(tmpDir, 0o700); err != nil {
			return err
		}
		hideTempDir(tmpDir)
		tmpCreated = true
		return nil
	}
	defer func() {
		if tmpCreated {
			_ = os.Remove(tmpDir) // removes only if empty
		}
	}()

	// Index non-conflict remote entries by ObjID (including MergedObjIDs) for move/rename matching.
	remoteByObj := make(map[string]*hsync.ProjectedEntry)
	remoteRelByObj := make(map[string]string)
	for rel, pe := range remoteByRel {
		if pe.IsConflictCopy {
			continue
		}
		for _, id := range allRemoteObjIDs(pe) {
			remoteByObj[id] = pe
			remoteRelByObj[id] = rel
		}
	}

	// --- Phase A: Extract Relocated Directories & Files into .hollow-sync-tmp ---
	type dirReloc struct {
		oldRel   string
		newRel   string
		tmpPath  string
		oldEntry *BaselineEntry
		newEntry *hsync.ProjectedEntry
		children map[string]*BaselineEntry // suffix (without oldRel+"/") -> baseline copy
	}
	type fileReloc struct {
		oldRel   string
		newRel   string
		tmpPath  string
		oldEntry *BaselineEntry
		newEntry *hsync.ProjectedEntry
	}

	// Discover moving directories.
	rawDirMoves := make(map[string]string) // oldRel -> newRel
	for oldRel, b := range baseline {
		if b.Kind != meta.KindDir || b.IsConflict {
			continue
		}
		for _, id := range b.AllObjIDs() {
			if newRel, ok := remoteRelByObj[id]; ok && newRel != oldRel {
				if remoteByRel[newRel].Kind == meta.KindDir {
					rawDirMoves[oldRel] = newRel
					break
				}
			}
		}
	}
	// Filter out subdirectories that automatically move with a moving ancestor to the exact same relative offset.
	var dirMoveOlds []string
	for oldRel, newRel := range rawDirMoves {
		carriedByAnc := false
		cur := path.Dir(oldRel)
		for cur != "." && cur != "" && cur != "/" {
			if ancNew, ok := rawDirMoves[cur]; ok {
				suffix := strings.TrimPrefix(oldRel, cur+"/")
				if ancNew+"/"+suffix == newRel {
					carriedByAnc = true
					break
				}
			}
			cur = path.Dir(cur)
		}
		if !carriedByAnc {
			dirMoveOlds = append(dirMoveOlds, oldRel)
		}
	}
	// Extract deepest moving directories first so nested independent moves cleanly detach.
	sortPathsDeepFirst(dirMoveOlds)

	var dirRelocs []*dirReloc
	for _, oldRel := range dirMoveOlds {
		b, ok := baseline[oldRel]
		if !ok {
			continue
		}
		newRel := rawDirMoves[oldRel]
		oldAbs := filepath.Join(fc.LocalDir, filepath.FromSlash(oldRel))
		matches, exists, derr := diskMatchesBaseline(oldAbs, b)
		if derr != nil || !exists || !matches {
			if exists && !matches {
				needRescan = true
			}
			continue
		}
		if err := ensureTmpDir(); err != nil {
			return needRescan, err
		}
		tmpPath := filepath.Join(tmpDir, "dir_"+randomHex(6))
		if err := os.Rename(oldAbs, tmpPath); err != nil {
			if isLockedFileErr(err) {
				rep.DeferredLocked = append(rep.DeferredLocked, oldRel)
				continue
			}
			needRescan = true
			continue
		}
		dr := &dirReloc{
			oldRel:   oldRel,
			newRel:   newRel,
			tmpPath:  tmpPath,
			oldEntry: b.Clone(),
			newEntry: remoteByRel[newRel],
			children: make(map[string]*BaselineEntry),
		}
		oldPfx := oldRel + "/"
		for rel, cb := range baseline {
			if strings.HasPrefix(rel, oldPfx) {
				dr.children[strings.TrimPrefix(rel, oldPfx)] = cb.Clone()
				delete(baseline, rel)
			}
		}
		delete(baseline, oldRel)
		dirRelocs = append(dirRelocs, dr)
	}

	// Discover & extract moving files/symlinks (including case-only renames & swaps).
	var fileMoveOlds []string
	fileMoveTarget := make(map[string]string)
	for oldRel, b := range baseline {
		if b.Kind == meta.KindDir || b.IsConflict {
			continue
		}
		if newRel, ok := remoteRelByObj[b.ObjID]; ok && newRel != oldRel {
			if pe := remoteByRel[newRel]; pe != nil && pe.Kind == b.Kind {
				fileMoveOlds = append(fileMoveOlds, oldRel)
				fileMoveTarget[oldRel] = newRel
			}
		}
	}
	sort.Strings(fileMoveOlds)

	var fileRelocs []*fileReloc
	for _, oldRel := range fileMoveOlds {
		b, ok := baseline[oldRel]
		if !ok {
			continue
		}
		newRel := fileMoveTarget[oldRel]
		oldAbs := filepath.Join(fc.LocalDir, filepath.FromSlash(oldRel))
		matches, exists, derr := diskMatchesBaseline(oldAbs, b)
		if derr != nil || !exists || !matches {
			if exists && !matches {
				needRescan = true
			}
			continue
		}
		if err := ensureTmpDir(); err != nil {
			return needRescan, err
		}
		tmpPath := filepath.Join(tmpDir, "file_"+randomHex(6))
		clearReadOnly(oldAbs)
		if err := os.Rename(oldAbs, tmpPath); err != nil {
			if isLockedFileErr(err) {
				rep.DeferredLocked = append(rep.DeferredLocked, oldRel)
				continue
			}
			needRescan = true
			continue
		}
		fileRelocs = append(fileRelocs, &fileReloc{
			oldRel:   oldRel,
			newRel:   newRel,
			tmpPath:  tmpPath,
			oldEntry: b.Clone(),
			newEntry: remoteByRel[newRel],
		})
		delete(baseline, oldRel)
	}

	// --- Phase B: Guarded Removals (Files/Symlinks first, then Directories bottom-up) ---
	var obsoleteLeaves []string
	var obsoleteDirs []string
	for rel, b := range baseline {
		pe, existsRem := remoteByRel[rel]
		if !existsRem || pe.Kind != b.Kind {
			if b.Kind == meta.KindDir {
				obsoleteDirs = append(obsoleteDirs, rel)
			} else {
				obsoleteLeaves = append(obsoleteLeaves, rel)
			}
		}
	}
	sort.Strings(obsoleteLeaves)
	sortPathsDeepFirst(obsoleteDirs)

	for _, rel := range obsoleteLeaves {
		b := baseline[rel]
		abs := filepath.Join(fc.LocalDir, filepath.FromSlash(rel))
		matches, exists, derr := diskMatchesBaseline(abs, b)
		if derr != nil {
			if isLockedFileErr(derr) {
				rep.DeferredLocked = append(rep.DeferredLocked, rel)
				continue
			}
			return needRescan, derr
		}
		if !exists {
			delete(baseline, rel)
			continue
		}
		if !matches {
			// User modified this file mid-sync while remote deleted it: preserve local edit & re-scan for Edit-Wins!
			needRescan = true
			continue
		}
		clearReadOnly(abs)
		if err := os.Remove(abs); err != nil && !os.IsNotExist(err) {
			if isLockedFileErr(err) {
				rep.DeferredLocked = append(rep.DeferredLocked, rel)
				continue
			}
			return needRescan, fmt.Errorf("remove obsolete file %s: %w", rel, err)
		}
		delete(baseline, rel)
		rep.RemoteDeleted++
	}

	for _, rel := range obsoleteDirs {
		abs := filepath.Join(fc.LocalDir, filepath.FromSlash(rel))
		// NEVER use RemoveAll: os.Remove only removes empty dirs, keeping any mid-sync untracked local files safe!
		err := os.Remove(abs)
		if err == nil || os.IsNotExist(err) {
			delete(baseline, rel)
			if err == nil {
				rep.RemoteDeleted++
			}
		} else if isLockedFileErr(err) {
			rep.DeferredLocked = append(rep.DeferredLocked, rel)
		} else {
			// Likely non-empty because user created a new file inside mid-sync; preserve & rescan.
			needRescan = true
		}
	}

	// --- Phase C: Place Relocated Directories (Shallowest-First) & Create Missing Directories ---
	sort.Slice(dirRelocs, func(i, j int) bool {
		di, dj := pathDepth(dirRelocs[i].newRel), pathDepth(dirRelocs[j].newRel)
		if di != dj {
			return di < dj
		}
		return dirRelocs[i].newRel < dirRelocs[j].newRel
	})
	for _, dr := range dirRelocs {
		dstAbs := filepath.Join(fc.LocalDir, filepath.FromSlash(dr.newRel))
		rollbackDir := func() {
			oldAbs := filepath.Join(fc.LocalDir, filepath.FromSlash(dr.oldRel))
			_ = os.MkdirAll(filepath.Dir(oldAbs), 0o755)
			_ = os.Rename(dr.tmpPath, oldAbs)
			baseline[dr.oldRel] = dr.oldEntry
			for sub, cb := range dr.children {
				baseline[dr.oldRel+"/"+sub] = cb
			}
			needRescan = true
		}
		if _, stErr := os.Lstat(dstAbs); stErr == nil {
			// Destination occupied (e.g. mid-sync local creation): rollback safely & rescan.
			rollbackDir()
			continue
		}
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			rollbackDir()
			continue
		}
		if err := os.Rename(dr.tmpPath, dstAbs); err != nil {
			rollbackDir()
			continue
		}
		fi, _ := os.Lstat(dstAbs)
		dev, ino := getFileIdentity(dstAbs, fi)
		mtime := int64(0)
		mode := uint32(0o755)
		if fi != nil {
			mtime = fi.ModTime().UnixNano()
			mode = uint32(fi.Mode().Perm())
		}
		baseline[dr.newRel] = &BaselineEntry{
			RelPath:    dr.newRel,
			Kind:       meta.KindDir,
			ObjID:      dr.newEntry.ObjID,
			MergedObjs: strings.Join(dr.newEntry.MergedObjIDs, ","),
			Mode:       mode,
			MtimeNS:    mtime,
			DevID:      dev,
			InoID:      ino,
		}
		for sub, cb := range dr.children {
			newChildRel := dr.newRel + "/" + sub
			cp := cb.Clone()
			cp.RelPath = newChildRel
			baseline[newChildRel] = cp
		}
		rep.RemoteMoved++
	}

	// After placing relocated dirs, check if any newly-remapped children inside relocated dirs are now obsolete.
	var postRelocObsoleteLeaves []string
	var postRelocObsoleteDirs []string
	if len(dirRelocs) > 0 {
		for rel, b := range baseline {
			pe, existsRem := remoteByRel[rel]
			if !existsRem || pe.Kind != b.Kind {
				if b.Kind == meta.KindDir {
					postRelocObsoleteDirs = append(postRelocObsoleteDirs, rel)
				} else {
					postRelocObsoleteLeaves = append(postRelocObsoleteLeaves, rel)
				}
			}
		}
		sort.Strings(postRelocObsoleteLeaves)
		sortPathsDeepFirst(postRelocObsoleteDirs)
		for _, rel := range postRelocObsoleteLeaves {
			b := baseline[rel]
			abs := filepath.Join(fc.LocalDir, filepath.FromSlash(rel))
			matches, exists, _ := diskMatchesBaseline(abs, b)
			if !exists {
				delete(baseline, rel)
				continue
			}
			if !matches {
				needRescan = true
				continue
			}
			clearReadOnly(abs)
			if os.Remove(abs) == nil {
				delete(baseline, rel)
				rep.RemoteDeleted++
			}
		}
		for _, rel := range postRelocObsoleteDirs {
			abs := filepath.Join(fc.LocalDir, filepath.FromSlash(rel))
			if err := os.Remove(abs); err == nil || os.IsNotExist(err) {
				delete(baseline, rel)
				if err == nil {
					rep.RemoteDeleted++
				}
			} else {
				needRescan = true
			}
		}
	}

	// Create missing remote directories (top-down).
	var remoteDirs []string
	for rel, pe := range remoteByRel {
		if pe.Kind == meta.KindDir {
			remoteDirs = append(remoteDirs, rel)
		}
	}
	sortPathsShallowFirst(remoteDirs)

	for _, rel := range remoteDirs {
		pe := remoteByRel[rel]
		abs := filepath.Join(fc.LocalDir, filepath.FromSlash(rel))
		fi, lerr := os.Lstat(abs)
		if lerr == nil {
			if !fi.IsDir() {
				// Untracked local file occupies this path mid-sync; preserve & rescan.
				needRescan = true
				continue
			}
			dev, ino := getFileIdentity(abs, fi)
			baseline[rel] = &BaselineEntry{
				RelPath:    rel,
				Kind:       meta.KindDir,
				ObjID:      pe.ObjID,
				MergedObjs: strings.Join(pe.MergedObjIDs, ","),
				Mode:       uint32(fi.Mode().Perm()),
				MtimeNS:    fi.ModTime().UnixNano(),
				DevID:      dev,
				InoID:      ino,
			}
			continue
		}
		perm := os.FileMode(pe.Mode) & os.ModePerm
		if perm == 0 {
			perm = 0o755
		}
		if err := os.MkdirAll(abs, perm|0o700); err != nil {
			return needRescan, fmt.Errorf("mkdir %s: %w", rel, err)
		}
		fi, _ = os.Lstat(abs)
		dev, ino := getFileIdentity(abs, fi)
		mtime := int64(0)
		mode := uint32(perm)
		if fi != nil {
			mtime = fi.ModTime().UnixNano()
			mode = uint32(fi.Mode().Perm())
		}
		baseline[rel] = &BaselineEntry{
			RelPath:    rel,
			Kind:       meta.KindDir,
			ObjID:      pe.ObjID,
			MergedObjs: strings.Join(pe.MergedObjIDs, ","),
			Mode:       mode,
			MtimeNS:    mtime,
			DevID:      dev,
			InoID:      ino,
		}
		rep.RemoteApplied++
	}

	// --- Phase D1: Place Relocated Files/Symlinks ---
	for _, fr := range fileRelocs {
		dstAbs := filepath.Join(fc.LocalDir, filepath.FromSlash(fr.newRel))
		rollbackFile := func() {
			oldAbs := filepath.Join(fc.LocalDir, filepath.FromSlash(fr.oldRel))
			_ = os.MkdirAll(filepath.Dir(oldAbs), 0o755)
			_ = replaceFileAtomic(fr.tmpPath, oldAbs)
			baseline[fr.oldRel] = fr.oldEntry
			needRescan = true
		}
		if _, stErr := os.Lstat(dstAbs); stErr == nil {
			// Check if dstAbs is a tracked file being overwritten or an untracked mid-sync file.
			if dstB, hadDst := baseline[fr.newRel]; hadDst {
				okMatch, _, _ := diskMatchesBaseline(dstAbs, dstB)
				if !okMatch {
					rollbackFile()
					continue
				}
			} else {
				rollbackFile()
				continue
			}
		}
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			rollbackFile()
			continue
		}
		if err := replaceFileAtomic(fr.tmpPath, dstAbs); err != nil {
			if isLockedFileErr(err) {
				rep.DeferredLocked = append(rep.DeferredLocked, fr.newRel)
			}
			rollbackFile()
			continue
		}
		fi, _ := os.Lstat(dstAbs)
		dev, ino := getFileIdentity(dstAbs, fi)
		cp := fr.oldEntry.Clone()
		cp.RelPath = fr.newRel
		cp.DevID = dev
		cp.InoID = ino
		if fi != nil {
			cp.MtimeNS = fi.ModTime().UnixNano()
			cp.Size = fi.Size()
			cp.Mode = uint32(fi.Mode().Perm())
		}
		baseline[fr.newRel] = cp
		rep.RemoteMoved++
	}

	// --- Phase D2: Determine Files & Symlinks Requiring Materialization ---
	type writeTask struct {
		rel string
		pe  *hsync.ProjectedEntry
	}
	var tasks []writeTask
	var neededBlobs []hsync.BlobRecord

	for rel, pe := range remoteByRel {
		if pe.Kind == meta.KindDir {
			continue
		}
		b := baseline[rel]
		abs := filepath.Join(fc.LocalDir, filepath.FromSlash(rel))

		// Check if baseline + disk already satisfy pe with exact content.
		if b != nil && b.Kind == pe.Kind && b.IsConflict == pe.IsConflictCopy && b.ConflictRev == conflictRevString(pe) {
			contentSame := false
			switch pe.Kind {
			case meta.KindFile:
				contentSame = b.ContentHash == pe.ContentHash && b.Size == pe.Size
			case meta.KindSymlink:
				contentSame = b.Target == pe.Target
			}
			if contentSame {
				if _, stErr := os.Lstat(abs); stErr == nil {
					// Already exact on disk; just refresh CRDT metadata pointers in baseline.
					b.ObjID = pe.ObjID
					b.HeadRev = pe.HeadOpID.String()
					b.IsConflict = pe.IsConflictCopy
					b.ConflictKind = pe.ConflictKind
					b.ConflictRev = conflictRevString(pe)
					b.Extents = cloneExtents(pe.Extents)
					if runtime.GOOS != "windows" && pe.Kind == meta.KindFile && pe.Mode != 0 && pe.Mode != b.Mode {
						if matches, _, _ := diskMatchesBaseline(abs, b); matches {
							_ = os.Chmod(abs, os.FileMode(pe.Mode)&os.ModePerm)
							if fi, err := os.Lstat(abs); err == nil {
								b.Mode = uint32(fi.Mode().Perm())
								b.MtimeNS = fi.ModTime().UnixNano()
							}
						}
					}
					continue
				}
			}
		}

		tasks = append(tasks, writeTask{rel: rel, pe: pe})
		if pe.Kind == meta.KindFile {
			for _, ex := range pe.Extents {
				if br, ok := eng.LookupLiveBlob(ex.BlobHash); ok {
					neededBlobs = append(neededBlobs, br)
				} else {
					return needRescan, fmt.Errorf("missing blob record %s for %s", ex.BlobHash, rel)
				}
			}
		}
	}

	// Write conflict copies FIRST before replacing primary files (crash-safety invariant!).
	sort.Slice(tasks, func(i, j int) bool {
		if tasks[i].pe.IsConflictCopy != tasks[j].pe.IsConflictCopy {
			return tasks[i].pe.IsConflictCopy
		}
		return tasks[i].rel < tasks[j].rel
	})

	// Coalesced batch prefetch for all small/medium blobs up to 64 MiB.
	if len(neededBlobs) > 0 {
		var prefetchRecs []hsync.BlobRecord
		var prefBytes int64
		for _, br := range neededBlobs {
			if prefBytes+br.EncLen > 64*1024*1024 {
				break
			}
			prefetchRecs = append(prefetchRecs, br)
			prefBytes += br.EncLen
		}
		if err := fetcher.Prefetch(ctx, prefetchRecs, localSources); err != nil {
			return needRescan, err
		}
	}

	for _, t := range tasks {
		if err := ctx.Err(); err != nil {
			return needRescan, err
		}
		dstAbs := filepath.Join(fc.LocalDir, filepath.FromSlash(t.rel))
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			return needRescan, err
		}

		// TOCTOU Pre-Write Guard: never overwrite an untracked or mid-sync-edited local file!
		if b, hadBase := baseline[t.rel]; hadBase {
			matches, exists, derr := diskMatchesBaseline(dstAbs, b)
			if derr != nil {
				if isLockedFileErr(derr) {
					rep.DeferredLocked = append(rep.DeferredLocked, t.rel)
					continue
				}
				return needRescan, derr
			}
			if exists && !matches {
				// User modified dstAbs mid-sync! Skip overwrite, keep old baseline, trigger immediate rescan!
				needRescan = true
				continue
			}
		} else {
			if _, stErr := os.Lstat(dstAbs); stErr == nil {
				// Untracked local file appeared at dstAbs mid-sync! Preserve it & rescan!
				needRescan = true
				continue
			}
		}

		switch t.pe.Kind {
		case meta.KindSymlink:
			if err := ensureTmpDir(); err != nil {
				return needRescan, err
			}
			tmpLink := filepath.Join(tmpDir, "sym_"+randomHex(6))
			if err := os.Symlink(t.pe.Target, tmpLink); err != nil {
				if isSymlinkPrivilegeErr(err) {
					rep.DeferredLocked = append(rep.DeferredLocked, t.rel)
					continue
				}
				return needRescan, fmt.Errorf("create symlink %s: %w", t.rel, err)
			}
			if err := replaceFileAtomic(tmpLink, dstAbs); err != nil {
				_ = os.Remove(tmpLink)
				if isLockedFileErr(err) {
					rep.DeferredLocked = append(rep.DeferredLocked, t.rel)
					continue
				}
				return needRescan, fmt.Errorf("replace symlink %s: %w", t.rel, err)
			}
			fi, _ := os.Lstat(dstAbs)
			dev, ino := getFileIdentity(dstAbs, fi)
			mt := t.pe.MtimeNS
			mode := t.pe.Mode
			if fi != nil {
				mt = fi.ModTime().UnixNano()
				mode = uint32(fi.Mode().Perm())
			}
			baseline[t.rel] = &BaselineEntry{
				RelPath:      t.rel,
				Kind:         meta.KindSymlink,
				ObjID:        t.pe.ObjID,
				HeadRev:      t.pe.HeadOpID.String(),
				IsConflict:   t.pe.IsConflictCopy,
				ConflictKind: t.pe.ConflictKind,
				ConflictRev:  conflictRevString(t.pe),
				Mode:         mode,
				MtimeNS:      mt,
				DevID:        dev,
				InoID:        ino,
				Target:       t.pe.Target,
				ContentHash:  t.pe.ContentHash,
			}
			rep.RemoteApplied++

		case meta.KindFile:
			if err := ensureTmpDir(); err != nil {
				return needRescan, err
			}
			tmpFile := filepath.Join(tmpDir, "put_"+randomHex(6))
			if err := writeExtentsToTempFile(ctx, tmpFile, t.pe.Extents, t.pe.Size, t.pe.Mode, t.pe.MtimeNS, func(h string) (hsync.BlobRecord, bool) {
				return eng.LookupLiveBlob(h)
			}, fetcher, localSources); err != nil {
				_ = os.Remove(tmpFile)
				return needRescan, fmt.Errorf("materialize %s: %w", t.rel, err)
			}

			// Re-verify TOCTOU guard right before atomic rename (after network I/O completed!).
			if b, hadBase := baseline[t.rel]; hadBase {
				matches, exists, _ := diskMatchesBaseline(dstAbs, b)
				if exists && !matches {
					_ = os.Remove(tmpFile)
					needRescan = true
					continue
				}
			} else if _, stErr := os.Lstat(dstAbs); stErr == nil {
				_ = os.Remove(tmpFile)
				needRescan = true
				continue
			}

			if err := replaceFileAtomic(tmpFile, dstAbs); err != nil {
				_ = os.Remove(tmpFile)
				if isLockedFileErr(err) {
					rep.DeferredLocked = append(rep.DeferredLocked, t.rel)
					continue
				}
				return needRescan, fmt.Errorf("atomic replace %s: %w", t.rel, err)
			}

			// Re-apply read-only mode if requested on Unix after atomic rename.
			if runtime.GOOS != "windows" && t.pe.Mode != 0 {
				_ = os.Chmod(dstAbs, os.FileMode(t.pe.Mode)&os.ModePerm)
			}

			fi, err := os.Lstat(dstAbs)
			if err != nil {
				return needRescan, err
			}
			dev, ino := getFileIdentity(dstAbs, fi)
			baseline[t.rel] = &BaselineEntry{
				RelPath:      t.rel,
				Kind:         meta.KindFile,
				ObjID:        t.pe.ObjID,
				HeadRev:      t.pe.HeadOpID.String(),
				IsConflict:   t.pe.IsConflictCopy,
				ConflictKind: t.pe.ConflictKind,
				ConflictRev:  conflictRevString(t.pe),
				Size:         fi.Size(),
				MtimeNS:      fi.ModTime().UnixNano(),
				Mode:         uint32(fi.Mode().Perm()),
				DevID:        dev,
				InoID:        ino,
				ContentHash:  t.pe.ContentHash,
				Extents:      cloneExtents(t.pe.Extents),
			}
			rep.RemoteApplied++
		}
	}

	return needRescan, nil
}

func cloneExtents(in []hsync.ExtentRef) []hsync.ExtentRef {
	if len(in) == 0 {
		return nil
	}
	out := make([]hsync.ExtentRef, len(in))
	copy(out, in)
	return out
}

func writeExtentsToTempFile(
	ctx context.Context,
	tmpPath string,
	extents []hsync.ExtentRef,
	expectedSize int64,
	mode uint32,
	mtimeNS int64,
	lookupBlob func(hash string) (hsync.BlobRecord, bool),
	fetcher *blobFetcher,
	localSources map[string]localBlobLoc,
) error {
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	ok := false
	defer func() {
		if !ok {
			_ = f.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	var written int64
	sorted := cloneExtents(extents)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].FileOffset < sorted[j].FileOffset })

	spans := make([]struct{ Off, Len int64 }, len(sorted))
	for i, ex := range sorted {
		spans[i] = struct{ Off, Len int64 }{Off: ex.FileOffset, Len: ex.Length}
	}
	markSparseIfNeeded(f, expectedSize > 0 && hasSparseGaps(spans, expectedSize))

	for _, ex := range sorted {
		if err := ctx.Err(); err != nil {
			return err
		}
		br, found := lookupBlob(ex.BlobHash)
		if !found {
			return fmt.Errorf("blob %s not found in catalog", ex.BlobHash)
		}
		raw, ferr := fetcher.FetchOne(ctx, br, localSources)
		if ferr != nil {
			return ferr
		}
		if int64(len(raw)) != ex.Length {
			return fmt.Errorf("blob %s length mismatch: got %d want %d", ex.BlobHash, len(raw), ex.Length)
		}
		if _, werr := f.WriteAt(raw, ex.FileOffset); werr != nil {
			return werr
		}
		if ex.FileOffset+ex.Length > written {
			written = ex.FileOffset + ex.Length
		}
	}
	if expectedSize > written {
		if err := f.Truncate(expectedSize); err != nil {
			return err
		}
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	ok = true

	perm := os.FileMode(mode) & os.ModePerm
	if perm == 0 {
		perm = 0o644
	}
	// Ensure owner-writable before rename (final mode applied after replace if needed).
	_ = os.Chmod(tmpPath, perm|0o600)
	if mtimeNS > 0 {
		mt := time.Unix(0, mtimeNS)
		_ = os.Chtimes(tmpPath, mt, mt)
	}
	return nil
}
