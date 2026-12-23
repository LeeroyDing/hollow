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

// materializeEnv is what materializeBidirectional needs from the Manager.
type materializeEnv struct {
	fetcher *blobFetcher
	// localSources finds wanted blobs in files already on this machine.
	localSources func(wanted map[string]bool) map[string]localBlobLoc
	// onDisk is the folder as the scan of this pass saw it; nil asks the filesystem instead.
	onDisk map[string]*diskEntry
	// touched reports every path this function changes on disk, with recursive set for whole trees.
	touched func(rel string, recursive bool)
	// placed runs after the given paths are durably in place and recorded in the baseline.
	placed func(rels []string) error
}

func (env *materializeEnv) fillDefaults() {
	if env.localSources == nil {
		env.localSources = func(map[string]bool) map[string]localBlobLoc { return nil }
	}
	if env.touched == nil {
		env.touched = func(string, bool) {}
	}
	if env.placed == nil {
		env.placed = func([]string) error { return nil }
	}
}

// materializeBidirectional safely reconciles remoteProj (restricted to fc.RemotePrefix)
// into fc.LocalDir using 5 atomic, TOCTOU-guarded phases. It returns needRescan=true if
// any file was skipped because a concurrent local modification was detected mid-sync.
func materializeBidirectional(
	ctx context.Context,
	fc FolderConfig,
	eng *hsync.Engine,
	env materializeEnv,
	baseline map[string]*BaselineEntry,
	remoteProj *hsync.Projection,
	rep *FolderReport,
) (needRescan bool, err error) {
	env.fillDefaults()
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
		env.touched(oldRel, true)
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
		env.touched(oldRel, false)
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
		env.touched(rel, false)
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
		env.touched(rel, false)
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
		env.touched(dr.newRel, true)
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
			env.touched(rel, false)
			if os.Remove(abs) == nil {
				delete(baseline, rel)
				rep.RemoteDeleted++
			}
		}
		for _, rel := range postRelocObsoleteDirs {
			abs := filepath.Join(fc.LocalDir, filepath.FromSlash(rel))
			env.touched(rel, false)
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
		if _, seen := env.onDisk[rel]; seen && baseline[rel] != nil {
			// Deleted since the scan. Bringing it back would undo half of a recursive delete that is
			// still running; the next scan records it as the deletion it is.
			env.touched(rel, false)
			continue
		}
		perm := os.FileMode(pe.Mode) & os.ModePerm
		if perm == 0 {
			perm = 0o755
		}
		env.touched(rel, false)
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
		env.touched(fr.newRel, false)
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
	var tasks []placeTask
	exists := func(rel, abs string) bool {
		if env.onDisk != nil {
			// A file that disappeared after the scan is a local deletion for the next pass, not a
			// reason to bring it back now.
			if _, ok := env.onDisk[rel]; ok {
				return true
			}
		}
		_, err := os.Lstat(abs)
		return err == nil
	}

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
				if exists(rel, abs) {
					// Already exact on disk; just refresh CRDT metadata pointers in baseline.
					b.ObjID = pe.ObjID
					b.HeadRev = pe.HeadOpID.String()
					b.IsConflict = pe.IsConflictCopy
					b.ConflictKind = pe.ConflictKind
					b.ConflictRev = conflictRevString(pe)
					b.Extents = cloneExtents(pe.Extents)
					if runtime.GOOS != "windows" && pe.Kind == meta.KindFile && pe.Mode != 0 && pe.Mode != b.Mode {
						if matches, _, _ := diskMatchesBaseline(abs, b); matches {
							env.touched(rel, false)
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

		tasks = append(tasks, placeTask{rel: rel, pe: pe})
	}
	if len(tasks) == 0 {
		return needRescan, nil
	}

	// Write conflict copies FIRST before replacing primary files (crash-safety invariant!).
	sort.Slice(tasks, func(i, j int) bool {
		if tasks[i].pe.IsConflictCopy != tasks[j].pe.IsConflictCopy {
			return tasks[i].pe.IsConflictCopy
		}
		return tasks[i].rel < tasks[j].rel
	})
	primaries := sort.Search(len(tasks), func(i int) bool { return !tasks[i].pe.IsConflictCopy })

	if err := ensureTmpDir(); err != nil {
		return needRescan, err
	}
	pl := newPlacer(fc, eng, env, baseline, tmpDir, rep, tasks)
	defer func() { needRescan = needRescan || pl.needRescan }()
	// A stage ends only when all of its files are durable, so no primary is replaced while the
	// version it displaces exists nowhere else.
	for _, stage := range [][]placeTask{tasks[:primaries], tasks[primaries:]} {
		for _, r := range batchPuts(len(stage), func(i int) int64 { return stage[i].pe.Size }) {
			if err := pl.placeBatch(ctx, stage[r[0]:r[1]]); err != nil {
				return needRescan, err
			}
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
