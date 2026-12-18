package dirsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/store"
	hsync "github.com/wspl/hollow/internal/sync"
)

// Manager orchestrates native local directory bidirectional sync and one-way backup
// folders over a shared Hollow cloud vault using the Stage-3 CRDT Sync Engine.
// No FUSE or WinFsp driver is required.
type Manager struct {
	mu        sync.Mutex
	cfg       Config
	backend   store.Backend
	syncStore *hsync.BackendObjectStore
	eng       *hsync.Engine
	state     *stateDB
	blobCache *localBlobCache
	lock      *procLock

	folders    []FolderConfig
	foldersMap map[string]FolderConfig
	lastHBTime time.Time
}

// NewManager initializes a standalone dirsync Manager backed by <cfg.DataDir>/dirsync/.
// Acquires an exclusive process lock so two dirsync daemons cannot collide on the same DeviceID.
func NewManager(cfg Config, backend store.Backend, folders []FolderConfig) (*Manager, error) {
	cfg.fillDefaults()
	if cfg.DataDir == "" {
		return nil, errors.New("dirsync: DataDir is required")
	}
	syncStore, err := hsync.NewBackendObjectStore(backend)
	if err != nil {
		return nil, fmt.Errorf("dirsync: backend does not support serverless sync: %w", err)
	}

	dirsyncRoot := filepath.Join(cfg.DataDir, "dirsync")
	if err := os.MkdirAll(dirsyncRoot, 0o700); err != nil {
		return nil, err
	}
	cleanStaleSQLiteTemps(filepath.Join(dirsyncRoot, "tmp"))

	var plock *procLock
	if !cfg.DisableLock {
		plock, err = acquireProcLock(filepath.Join(dirsyncRoot, "dirsync.lock"))
		if err != nil {
			return nil, err
		}
	}

	sdb, err := openStateDB(filepath.Join(dirsyncRoot, "dirsync.db"))
	if err != nil {
		if plock != nil {
			_ = plock.Close()
		}
		return nil, err
	}

	bcache, err := newLocalBlobCache(filepath.Join(dirsyncRoot, "blobs"), cfg.CacheMaxBytes)
	if err != nil {
		_ = sdb.Close()
		if plock != nil {
			_ = plock.Close()
		}
		return nil, err
	}

	// Resolve persistent DeviceID strictly isolated from any VFS mount on the same machine.
	devID := strings.TrimSpace(cfg.DeviceID)
	if devID == "" {
		if saved, _ := sdb.LoadKV(kvDeviceID); len(saved) > 0 {
			devID = string(saved)
		} else {
			host, _ := os.Hostname()
			slug := sanitizeSnapSlug(host)
			if len(slug) > 16 {
				slug = slug[:16]
			}
			devID = fmt.Sprintf("dir-%s-%s", slug, randomHex(4))
			_ = sdb.SaveKV(kvDeviceID, []byte(devID))
		}
	} else {
		_ = sdb.SaveKV(kvDeviceID, []byte(devID))
	}

	projOpts := cfg.ProjOpts
	if !cfg.ProjOptsExplicit {
		projOpts = hsync.ProjectionOptions{
			CaseInsensitive: runtime.GOOS == "darwin" || runtime.GOOS == "windows",
			WindowsNames:    runtime.GOOS == "windows",
		}
	}
	host, _ := os.Hostname()
	eng := hsync.NewEngine(hsync.EngineConfig{
		DeviceID:        devID,
		Hostname:        host,
		OS:              runtime.GOOS,
		MasterKey:       cfg.MasterKey,
		NowFn:           cfg.NowFn,
		DeviceActiveTTL: cfg.DeviceActiveTTL,
		PackGrace:       cfg.PackGrace,
		TombstoneGrace:  cfg.TombstoneGrace,
		DedupLeaseTTL:   cfg.DedupLeaseTTL,
		ProjOptions:     projOpts,
	}, syncStore)

	if raw, err := sdb.LoadEngineState(); err == nil && len(raw) > 0 {
		if uerr := eng.UnmarshalSnapshot(raw); uerr != nil {
			_ = sdb.Close()
			if plock != nil {
				_ = plock.Close()
			}
			return nil, fmt.Errorf("dirsync: load persisted engine state: %w", uerr)
		}
	}

	m := &Manager{
		cfg:        cfg,
		backend:    backend,
		syncStore:  syncStore,
		eng:        eng,
		state:      sdb,
		blobCache:  bcache,
		lock:       plock,
		foldersMap: make(map[string]FolderConfig),
	}
	if err := m.SetFolders(folders); err != nil {
		_ = m.Close()
		return nil, err
	}
	return m, nil
}

// Close releases SQLite and process lock cleanly.
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var firstErr error
	if m.state != nil {
		if err := m.state.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		m.state = nil
	}
	if m.lock != nil {
		if err := m.lock.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		m.lock = nil
	}
	return firstErr
}

func (m *Manager) DeviceID() string     { return m.eng.DeviceID() }
func (m *Manager) Engine() *hsync.Engine { return m.eng }

// SetFolders validates and configures the active folder list (rejecting overlapping local dirs or vault prefixes).
func (m *Manager) SetFolders(folders []FolderConfig) error {
	norm := make([]FolderConfig, 0, len(folders))
	byID := make(map[string]FolderConfig, len(folders))
	for _, f := range folders {
		fc := f
		if err := fc.Normalize(); err != nil {
			return err
		}
		if _, dup := byID[fc.ID]; dup {
			return fmt.Errorf("duplicate folder id %q", fc.ID)
		}
		for _, prev := range norm {
			if localDirsOverlap(prev.LocalDir, fc.LocalDir) {
				return fmt.Errorf("overlapping local directories: %q and %q", prev.LocalDir, fc.LocalDir)
			}
			if PathsOverlap(prev.RemotePrefix, fc.RemotePrefix) {
				return fmt.Errorf("overlapping vault prefixes: %q and %q", prev.RemotePrefix, fc.RemotePrefix)
			}
		}
		norm = append(norm, fc)
		byID[fc.ID] = fc
	}
	m.mu.Lock()
	m.folders = norm
	m.foldersMap = byID
	m.mu.Unlock()
	return nil
}

func (m *Manager) Folders() []FolderConfig {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]FolderConfig, len(m.folders))
	copy(out, m.folders)
	return out
}

func (m *Manager) selectFoldersLocked(opts SyncOptions) ([]FolderConfig, error) {
	if len(opts.FolderIDs) > 0 {
		out := make([]FolderConfig, 0, len(opts.FolderIDs))
		for _, id := range opts.FolderIDs {
			fc, ok := m.foldersMap[id]
			if !ok {
				return nil, fmt.Errorf("unknown folder %q", id)
			}
			if opts.OnlyMode != "" && fc.Mode != opts.OnlyMode {
				continue
			}
			out = append(out, fc)
		}
		return out, nil
	}
	out := make([]FolderConfig, 0, len(m.folders))
	for _, fc := range m.folders {
		if opts.OnlyMode != "" && fc.Mode != opts.OnlyMode {
			continue
		}
		out = append(out, fc)
	}
	return out, nil
}

func (m *Manager) findLocalBlobSources(wanted map[string]bool) map[string]localBlobLoc {
	dirs := make(map[string]string, len(m.folders))
	for _, fc := range m.folders {
		dirs[fc.ID] = fc.LocalDir
	}
	return m.state.FindLocalBlobSources(dirs, wanted)
}

// repackMissingBlobs recovers blobs whose cloud packs were remotely GC'd while offline
// using (1) local blob cache or (2) live local files on disk (verifying BLAKE3 hash!).
func (m *Manager) repackMissingBlobs(ctx context.Context, missingHashes []string) (*hsync.PackRecord, error) {
	wanted := make(map[string]bool, len(missingHashes))
	for _, h := range missingHashes {
		wanted[h] = true
	}
	localSources := m.findLocalBlobSources(wanted)

	packID := newPackID()
	var packBuf []byte
	var recs []hsync.BlobRecord

	for _, hHex := range missingHashes {
		raw, ok := m.blobCache.Get(hHex)
		if !ok {
			if loc, hasLoc := localSources[hHex]; hasLoc {
				raw, ok = readVerifiedLocalBlob(loc, hHex)
			}
		}
		if !ok {
			return nil, fmt.Errorf("pre-push audit repack: blob %s not available in cache or local folders", hHex)
		}
		h, err := crypto.ParseHashHex(hHex)
		if err != nil {
			return nil, err
		}
		enc, flags, err := crypto.EncryptBlobWithMode(m.cfg.MasterKey, h, raw, m.cfg.Compression)
		if err != nil {
			return nil, err
		}
		off := int64(len(packBuf))
		packBuf = append(packBuf, enc...)
		recs = append(recs, hsync.BlobRecord{
			Hash:       hHex,
			PackID:     packID,
			PackOffset: off,
			EncLen:     int64(len(enc)),
			RawLen:     int64(len(raw)),
			Flags:      flags,
		})
	}
	rid, err := m.backend.PutPack(ctx, packID, packBuf)
	if err != nil {
		return nil, err
	}
	for i := range recs {
		recs[i].RemoteID = rid
	}
	return &hsync.PackRecord{
		PackID:       packID,
		RemoteID:     rid,
		Size:         int64(len(packBuf)),
		BlobCount:    len(recs),
		CreatedNS:    m.cfg.NowFn().UnixNano(),
		OriginDevice: m.eng.DeviceID(),
		Blobs:        recs,
	}, nil
}

// SyncOnce executes a full deterministic sync/backup pass across selected folders.
// If any file was skipped due to mid-sync local modification (TOCTOU guard), it runs
// one bounded follow-up convergence pass automatically.
func (m *Manager) SyncOnce(ctx context.Context, opts SyncOptions) (*SyncReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	rep, needRescan, err := m.syncPassLocked(ctx, opts)
	if err != nil {
		return nil, err
	}
	if needRescan {
		// One immediate bounded follow-up pass to converge mid-sync local edits.
		opts2 := opts
		opts2.ForceSnapshot = false
		rep2, _, err2 := m.syncPassLocked(ctx, opts2)
		if err2 != nil {
			return rep, err2
		}
		rep = mergeSyncReports(rep, rep2)
	}
	return rep, nil
}

func mergeSyncReports(a, b *SyncReport) *SyncReport {
	out := &SyncReport{
		DeviceID:   b.DeviceID,
		PulledOps:  a.PulledOps + b.PulledOps,
		PushedOps:  a.PushedOps + b.PushedOps,
		Conflicts:  b.Conflicts,
		ActiveDevs: b.ActiveDevs,
	}
	byID := make(map[string]int, len(a.Folders))
	for i, f := range a.Folders {
		out.Folders = append(out.Folders, f)
		byID[f.FolderID] = i
	}
	for _, fb := range b.Folders {
		if idx, ok := byID[fb.FolderID]; ok {
			fa := &out.Folders[idx]
			fa.LocalCreated += fb.LocalCreated
			fa.LocalModified += fb.LocalModified
			fa.LocalDeleted += fb.LocalDeleted
			fa.LocalMoved += fb.LocalMoved
			fa.LocalResolved += fb.LocalResolved
			fa.RemoteApplied += fb.RemoteApplied
			fa.RemoteDeleted += fb.RemoteDeleted
			fa.RemoteMoved += fb.RemoteMoved
			fa.Conflicts = fb.Conflicts
			fa.DeferredLocked = fb.DeferredLocked
			if fb.SnapshotID != "" {
				fa.SnapshotID = fb.SnapshotID
			}
			fa.UploadedPacks += fb.UploadedPacks
			fa.UploadedBytes += fb.UploadedBytes
			fa.DedupSavedBytes += fb.DedupSavedBytes
			fa.DownloadedBytes += fb.DownloadedBytes
		} else {
			out.Folders = append(out.Folders, fb)
		}
	}
	return out
}

func (m *Manager) syncPassLocked(ctx context.Context, opts SyncOptions) (*SyncReport, bool, error) {
	allSelected, err := m.selectFoldersLocked(opts)
	if err != nil {
		return nil, false, err
	}

	// Partition snapshot-only folders (low-RAM SQLite + V2 Merkle path) from CRDT folders.
	var selected []FolderConfig
	var snapOnly []FolderConfig
	for _, fc := range allSelected {
		if fc.Mode == ModeBackup && fc.SnapshotOnly {
			snapOnly = append(snapOnly, fc)
		} else {
			selected = append(selected, fc)
		}
	}

	snapReports := make(map[string]FolderReport, len(snapOnly))
	for _, fc := range snapOnly {
		srep, serr := m.syncSnapshotOnlyFolder(ctx, fc, opts)
		if serr != nil {
			return nil, false, serr
		}
		snapReports[fc.ID] = srep
	}

	// Fast path: when all selected folders are snapshot-only, skip CRDT Pull/Push/Project/Marshal entirely!
	if len(selected) == 0 {
		outFolders := make([]FolderReport, 0, len(allSelected))
		for _, fc := range allSelected {
			outFolders = append(outFolders, snapReports[fc.ID])
		}
		return &SyncReport{
			DeviceID: m.eng.DeviceID(),
			Folders:  outFolders,
		}, false, nil
	}

	prevBaselines := make(map[string]map[string]*BaselineEntry, len(selected))
	nextBaselines := make(map[string]map[string]*BaselineEntry, len(selected))
	lastScans := make(map[string]int64, len(selected))
	needPrePull := false

	for _, fc := range selected {
		bl, err := m.state.LoadBaseline(fc.ID)
		if err != nil {
			return nil, false, fmt.Errorf("load baseline %s: %w", fc.ID, err)
		}
		prevCopy := make(map[string]*BaselineEntry, len(bl))
		for k, v := range bl {
			prevCopy[k] = v.Clone()
		}
		prevBaselines[fc.ID] = prevCopy
		nextBaselines[fc.ID] = bl

		if rawTS, _ := m.state.LoadKV(kvLastScanPfx + fc.ID); len(rawTS) > 0 {
			if v, perr := strconv.ParseInt(string(rawTS), 10, 64); perr == nil {
				lastScans[fc.ID] = v
			}
		}
		// Always pull before scanning on first-time folder join (empty baseline) OR one-way backup!
		if len(bl) == 0 || fc.Mode == ModeBackup {
			needPrePull = true
		}
	}

	allBackup := len(selected) > 0
	for _, fc := range selected {
		if fc.Mode != ModeBackup {
			allBackup = false
			break
		}
	}

	totalPulled := 0
	didPrePull := false
	if needPrePull && !opts.SkipCloudPull {
		n, perr := m.eng.Pull(ctx)
		if perr != nil {
			return nil, false, fmt.Errorf("pre-scan cloud pull: %w", perr)
		}
		totalPulled += n
		didPrePull = true
	}

	preProj := m.eng.Project()
	scanStartNS := m.cfg.NowFn().UnixNano()
	extraKV := make(map[string][]byte)
	folderReports := make([]FolderReport, len(selected))

	// 1. Scan all selected local folders, streaming encrypted packs BEFORE recording journal ops.
	for i, fc := range selected {
		if fc.Mode == ModeBidirectional {
			if err := os.MkdirAll(fc.LocalDir, 0o755); err != nil {
				return nil, false, fmt.Errorf("ensure local dir %s: %w", fc.LocalDir, err)
			}
		}
		rep := FolderReport{
			FolderID:     fc.ID,
			LocalDir:     fc.LocalDir,
			RemotePrefix: fc.RemotePrefix,
			Mode:         fc.Mode,
			BackupPolicy: fc.BackupPolicy,
		}
		if fc.PreHook != "" {
			if herr := runFolderHook(ctx, fc, "pre", fc.PreHook, m.cfg.HookTimeout); herr != nil {
				return nil, false, fmt.Errorf("folder %s: %w", fc.ID, herr)
			}
		}

		var sqliteStamps map[string]string
		var hadSQLiteStamps bool
		if fc.Mode == ModeBackup && fc.UseSQLiteConsistent() {
			sqliteStamps = make(map[string]string)
			if rawSt, _ := m.state.LoadKV(kvSQLiteStampsPfx + fc.ID); len(rawSt) > 0 {
				hadSQLiteStamps = true
				_ = json.Unmarshal(rawSt, &sqliteStamps)
			}
		}

		batcher := newPackBatcher(m.cfg, m.eng, m.backend, m.blobCache)
		var serr error
		if fc.Mode == ModeBackup {
			serr = scanBackupOneWay(ctx, m.cfg, fc, m.eng, batcher, nextBaselines[fc.ID], sqliteStamps, preProj, lastScans[fc.ID], opts, &rep)
		} else {
			serr = scanBidirectional(ctx, m.cfg, fc, m.eng, batcher, nextBaselines[fc.ID], preProj, lastScans[fc.ID], opts, &rep)
		}
		var flushErr error
		if serr == nil {
			flushErr = batcher.Flush(ctx)
		} else {
			batcher.Abort()
		}
		var postErr error
		if fc.PostHook != "" {
			postErr = runFolderHook(ctx, fc, "post", fc.PostHook, m.cfg.HookTimeout)
		}
		if serr != nil {
			return nil, false, fmt.Errorf("scan %s (%s): %w", fc.ID, fc.LocalDir, serr)
		}
		if flushErr != nil {
			return nil, false, fmt.Errorf("flush packs for %s: %w", fc.ID, flushErr)
		}
		if postErr != nil {
			return nil, false, fmt.Errorf("folder %s: %w", fc.ID, postErr)
		}
		if len(sqliteStamps) > 0 || hadSQLiteStamps {
			if rawSt, merr := json.Marshal(sqliteStamps); merr == nil {
				extraKV[kvSQLiteStampsPfx+fc.ID] = rawSt
			}
		}
		rep.UploadedPacks = batcher.uploadedPacks
		rep.UploadedBytes = batcher.uploadedBytes
		rep.DedupSavedBytes = batcher.dedupSavedBytes
		folderReports[i] = rep
		extraKV[kvLastScanPfx+fc.ID] = []byte(strconv.FormatInt(scanStartNS, 10))
	}

	// 2. Cloud Pull & Push (with Pre-Push Audit blob repack callback) + Heartbeat.
	// Skip redundant second Pull on backup-only passes that just pulled before scanning.
	if !opts.SkipCloudPull && !(didPrePull && allBackup) {
		n, perr := m.eng.Pull(ctx)
		if perr != nil {
			return nil, false, fmt.Errorf("cloud pull: %w", perr)
		}
		totalPulled += n
	}
	pushed, err := m.eng.Push(ctx, m.repackMissingBlobs)
	if err != nil {
		return nil, false, fmt.Errorf("cloud push: %w", err)
	}
	now := m.cfg.NowFn()
	if opts.PublishHeartbt || m.lastHBTime.IsZero() || now.Sub(m.lastHBTime) >= 30*time.Second {
		if herr := m.eng.PublishHeartbeat(ctx); herr == nil {
			m.lastHBTime = now
		}
	}

	// 3. Recompute final deterministic CRDT projection.
	postProj := m.eng.Project()
	anyNeedRescan := false

	// Build local blob sources index once for zero-bandwidth local copy during Materialize.
	allLiveBlobs := postProj.LiveBlobs
	localSources := m.findLocalBlobSources(allLiveBlobs)

	// 4. Materialize bidirectional folders; create encrypted backup snapshots for backup folders.
	for i, fc := range selected {
		rep := &folderReports[i]
		if fc.Mode == ModeBidirectional {
			fetcher := newBlobFetcher(m.cfg.MasterKey, m.backend, m.blobCache, m.cfg.MaxDownloads)
			needRescan, merr := materializeBidirectional(ctx, fc, m.eng, fetcher, localSources, nextBaselines[fc.ID], postProj, rep)
			rep.DownloadedBytes = fetcher.DownloadedBytes()
			if merr != nil {
				return nil, false, fmt.Errorf("materialize %s (%s): %w", fc.ID, fc.LocalDir, merr)
			}
			if needRescan {
				anyNeedRescan = true
			}
		} else if fc.Mode == ModeBackup {
			if fc.AutoSnapshot || opts.ForceSnapshot {
				snap, berr := buildBackupSnapshot(fc, m.eng.DeviceID(), opts.SnapshotNote, m.cfg.NowFn(), postProj, m.eng)
				if berr != nil {
					return nil, false, fmt.Errorf("build backup snapshot for %s: %w", fc.ID, berr)
				}
				prevTreeHashRaw, _ := m.state.LoadKV(kvLastTreePfx + fc.ID)
				prevTreeHash := string(prevTreeHashRaw)
				if opts.ForceSnapshot || prevTreeHash == "" || snap.TreeHash != prevTreeHash {
					if _, perr := hsync.PutBackupSnapshot(ctx, m.syncStore, m.cfg.MasterKey, snap); perr != nil {
						return nil, false, fmt.Errorf("upload backup snapshot for %s: %w", fc.ID, perr)
					}
					rep.SnapshotID = snap.ID
					extraKV[kvLastTreePfx+fc.ID] = []byte(snap.TreeHash)
				}
			}
		}
	}

	// 5. Atomically persist updated baselines + engine snapshot in one SQLite transaction.
	// Skip expensive re-marshaling on completely idle passes where nothing changed locally or remotely.
	engDirty := totalPulled > 0 || pushed > 0 || !opts.SkipCloudPull
	if !engDirty {
		for _, r := range folderReports {
			if r.LocalCreated+r.LocalModified+r.LocalDeleted+r.LocalMoved+r.LocalResolved+
				r.RemoteApplied+r.RemoteDeleted+r.RemoteMoved > 0 || r.SnapshotID != "" {
				engDirty = true
				break
			}
		}
	}
	var engSnap []byte
	if engDirty {
		var merr error
		engSnap, merr = m.eng.MarshalSnapshot()
		if merr != nil {
			return nil, false, fmt.Errorf("marshal sync engine snapshot: %w", merr)
		}
	}
	if err := m.state.CommitState(prevBaselines, nextBaselines, engSnap, extraKV); err != nil {
		return nil, false, fmt.Errorf("commit dirsync state: %w", err)
	}

	finalReports := folderReports
	if len(snapReports) > 0 {
		byCRDT := make(map[string]FolderReport, len(folderReports))
		for _, r := range folderReports {
			byCRDT[r.FolderID] = r
		}
		finalReports = make([]FolderReport, 0, len(allSelected))
		for _, fc := range allSelected {
			if sr, ok := snapReports[fc.ID]; ok {
				finalReports = append(finalReports, sr)
			} else {
				finalReports = append(finalReports, byCRDT[fc.ID])
			}
		}
	}

	st := m.eng.Stats()
	return &SyncReport{
		DeviceID:   st.DeviceID,
		PulledOps:  totalPulled,
		PushedOps:  pushed,
		Conflicts:  st.Conflicts,
		ActiveDevs: len(st.ActiveDevices),
		Folders:    finalReports,
	}, anyNeedRescan, nil
}

// Run runs the continuous local-directory sync loop until ctx is canceled.
func (m *Manager) Run(ctx context.Context, opts SyncOptions, onSync func(*SyncReport)) error {
	runOpts := opts
	runOpts.UseQuiescence = true
	runOpts.PublishHeartbt = true

	// Initial full pass immediately on startup.
	if rep, err := m.SyncOnce(ctx, runOpts); err != nil {
		log.Printf("dirsync: initial sync warning: %v", err)
	} else if onSync != nil {
		onSync(rep)
	}

	scanInterval := m.cfg.ScanInterval
	syncInterval := m.cfg.SyncInterval
	if scanInterval > syncInterval {
		scanInterval = syncInterval
	}

	scanTicker := time.NewTicker(scanInterval)
	defer scanTicker.Stop()

	lastCloudPull := m.cfg.NowFn()
	lastCheckpoint := m.cfg.NowFn()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-scanTicker.C:
			now := m.cfg.NowFn()
			doCloudPull := now.Sub(lastCloudPull) >= syncInterval
			passOpts := runOpts
			passOpts.SkipCloudPull = !doCloudPull
			passOpts.PublishHeartbt = false

			rep, err := m.SyncOnce(ctx, passOpts)
			if err != nil {
				log.Printf("dirsync: sync pass warning: %v", err)
				continue
			}
			if doCloudPull {
				lastCloudPull = now
			}
			if onSync != nil && reportHasActivity(rep) {
				onSync(rep)
			}
			// Periodically write a compacted checkpoint so newly joining devices bootstrap fast.
			if now.Sub(lastCheckpoint) >= 15*time.Minute && m.eng.Stats().OpSeq > 0 {
				m.mu.Lock()
				if _, cerr := m.eng.WriteCheckpoint(ctx); cerr == nil {
					if raw, merr := m.eng.MarshalSnapshot(); merr == nil {
						_ = m.state.SaveKV(kvEngineState, raw)
					}
					lastCheckpoint = now
				}
				m.mu.Unlock()
			}
		}
	}
}

func reportHasActivity(rep *SyncReport) bool {
	if rep == nil {
		return false
	}
	if rep.PulledOps > 0 || rep.PushedOps > 0 {
		return true
	}
	for _, f := range rep.Folders {
		if f.LocalCreated+f.LocalModified+f.LocalDeleted+f.LocalMoved+f.LocalResolved+
			f.RemoteApplied+f.RemoteDeleted+f.RemoteMoved > 0 || f.SnapshotID != "" {
			return true
		}
	}
	return false
}

// Status returns current EngineStats (pulling optionally if requested).
func (m *Manager) Status(ctx context.Context, pullFirst bool) (*hsync.EngineStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if pullFirst {
		if _, err := m.eng.Pull(ctx); err != nil {
			return nil, err
		}
		if raw, err := m.eng.MarshalSnapshot(); err == nil {
			_ = m.state.SaveKV(kvEngineState, raw)
		}
	}
	st := m.eng.Stats()
	return &st, nil
}

// Conflicts returns all currently projected conflict entries across the vault (optionally filtered by prefix).
func (m *Manager) Conflicts(prefixFilter string) ([]ConflictEntry, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var normPfx string
	if prefixFilter != "" {
		var err error
		normPfx, err = NormalizeRemotePrefix(prefixFilter)
		if err != nil {
			return nil, err
		}
	}
	proj := m.eng.Project()
	out := make([]ConflictEntry, 0, len(proj.Conflicts))
	for _, c := range proj.Conflicts {
		if normPfx != "" {
			if _, inside := StripVaultPrefix(normPfx, c.Path); !inside {
				continue
			}
		}
		out = append(out, ConflictEntry{
			Path:        c.Path,
			PrimaryPath: c.PrimaryPath,
			Kind:        c.ConflictKind,
			ObjID:       c.ObjID,
			RevID:       c.HeadOpID.String(),
			Size:        c.Size,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// ResolveConflict resolves a projected conflict by canonical vault path, pushes the op,
// and materializes the removal on any matching bidirectional folder.
func (m *Manager) ResolveConflict(ctx context.Context, vaultPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !strings.HasPrefix(vaultPath, "/") {
		vaultPath = "/" + vaultPath
	}
	proj := m.eng.Project()
	pe, ok := proj.ByPath[vaultPath]
	if !ok || !pe.IsConflictCopy {
		return fmt.Errorf("no unresolved conflict at %q", vaultPath)
	}
	if pe.ConflictKind == "content" {
		m.eng.LocalResolveConflict(pe.ObjID, pe.HeadOpID)
	} else {
		m.eng.LocalDelete(allRemoteObjIDs(pe)...)
	}
	if _, err := m.eng.Push(ctx, m.repackMissingBlobs); err != nil {
		return err
	}
	raw, err := m.eng.MarshalSnapshot()
	if err != nil {
		return err
	}
	return m.state.SaveKV(kvEngineState, raw)
}

// WriteCheckpoint writes an encrypted compacted CRDT checkpoint to cloud.
func (m *Manager) WriteCheckpoint(ctx context.Context) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, err := m.eng.WriteCheckpoint(ctx)
	if err != nil {
		return "", err
	}
	if raw, merr := m.eng.MarshalSnapshot(); merr == nil {
		_ = m.state.SaveKV(kvEngineState, raw)
	}
	return p, nil
}

// RunGC executes multi-device safe Gear-1 dead-pack GC (0 bytes transferred), respecting
// active device heartbeats and pinning every blob referenced by live BackupSnapshots.
func (m *Manager) RunGC(ctx context.Context, dryRun bool) (*GCReport, error) {
	return m.RunGCWithOptions(ctx, GCOptions{DryRun: dryRun, AllowRepack: false})
}

// RunGCWithOptions executes Gear-1 dead-pack GC plus optional Gear-2 zero-decrypt repack
// (compacting sparse & tiny packs and atomically rewriting affected BackupSnapshots),
// followed by orphan Merkle shard cleanup, obsolete CRDT journal pruning, and local SQLite compaction.
func (m *Manager) RunGCWithOptions(ctx context.Context, opt GCOptions) (*GCReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	dryRun := opt.DryRun
	grace := m.cfg.PackGrace
	if opt.GracePeriod != nil {
		grace = *opt.GracePeriod
	}
	if grace < 0 {
		grace = 0
	}

	if !dryRun {
		if _, err := m.eng.Pull(ctx); err != nil {
			return nil, fmt.Errorf("gc pull: %w", err)
		}
	}
	backupPinned, err := hsync.CollectBackupSnapshotBlobs(ctx, m.syncStore, m.cfg.MasterKey)
	if err != nil {
		return nil, fmt.Errorf("gc collect backup snapshot blobs: %w", err)
	}

	rep := &GCReport{
		DryRun:         dryRun,
		PinnedByBackup: len(backupPinned),
	}

	// Gear-1: Dead (0%-live) pack removal with 0 bytes downloaded/uploaded.
	packs := m.eng.KnownPacks()
	tombstonedAny := false
	stateChanged := false
	type crdtDelTask struct {
		pk      hsync.PackRecord
		canTomb bool
		canHard bool
	}
	var crdtDelTasks []crdtDelTask
	for _, pk := range packs {
		canTomb, canHard, _ := m.eng.GCPackSafety(pk.PackID, backupPinned)
		if canHard {
			rep.HardDeleted++
			rep.ReclaimedBytes += pk.Size
			if !dryRun {
				if canTomb {
					m.eng.TombstonePack(pk.PackID)
					tombstonedAny = true
					stateChanged = true
				}
				crdtDelTasks = append(crdtDelTasks, crdtDelTask{pk: pk, canTomb: canTomb, canHard: true})
			}
			continue
		}
		if canTomb {
			rep.TombstonedPacks++
			if !dryRun {
				m.eng.TombstonePack(pk.PackID)
				tombstonedAny = true
				stateChanged = true
				crdtDelTasks = append(crdtDelTasks, crdtDelTask{pk: pk, canTomb: true, canHard: false})
			}
			continue
		}
		rep.SkippedUnsafe++
	}
	if len(crdtDelTasks) > 0 {
		dctx, dcancel := context.WithCancel(ctx)
		defer dcancel()
		ch := make(chan crdtDelTask, len(crdtDelTasks))
		for _, t := range crdtDelTasks {
			ch <- t
		}
		close(ch)
		var delMu sync.Mutex
		var delErr error
		var hardDone []string
		workers := min(16, len(crdtDelTasks))
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for t := range ch {
					if dctx.Err() != nil {
						return
					}
					if t.canHard {
						if err := m.backend.Delete(dctx, t.pk.RemoteID); err != nil && !os.IsNotExist(err) {
							delMu.Lock()
							if delErr == nil {
								delErr = fmt.Errorf("gc delete pack %s: %w", t.pk.PackID, err)
								dcancel()
							}
							delMu.Unlock()
							return
						}
						delMu.Lock()
						hardDone = append(hardDone, t.pk.PackID)
						delMu.Unlock()
					} else {
						_ = m.backend.Trash(dctx, t.pk.RemoteID)
					}
				}
			}()
		}
		wg.Wait()
		for _, pid := range hardDone {
			m.eng.MarkPackHardDeleted(pid)
			stateChanged = true
		}
		if delErr != nil {
			return rep, delErr
		}
	}

	// Gear-1 for --snapshot-only packs.
	if snapPacks, serr := m.state.ListSnapshotPacks(); serr == nil && len(snapPacks) > 0 {
		knownCRDT := make(map[string]bool, len(packs))
		for _, pk := range packs {
			knownCRDT[pk.PackID] = true
		}
		crdtLive := m.eng.Project().LiveBlobs
		nowNS := m.cfg.NowFn().UnixNano()
		var deadSnapPacks []snapshotPackRow
		for _, sp := range snapPacks {
			if knownCRDT[sp.PackID] {
				continue
			}
			hashes, herr := m.state.SnapshotPackBlobHashes(sp.PackID)
			if herr != nil {
				rep.SkippedUnsafe++
				continue
			}
			pinned := false
			for _, h := range hashes {
				if backupPinned[h] || crdtLive[h] {
					pinned = true
					break
				}
			}
			if pinned || (grace > 0 && nowNS-sp.CreatedNS < grace.Nanoseconds()) {
				rep.SkippedUnsafe++
				continue
			}
			rep.HardDeleted++
			rep.ReclaimedBytes += sp.Size
			if !dryRun {
				deadSnapPacks = append(deadSnapPacks, sp)
			}
		}
		if len(deadSnapPacks) > 0 {
			dctx, dcancel := context.WithCancel(ctx)
			defer dcancel()
			ch := make(chan snapshotPackRow, len(deadSnapPacks))
			for _, sp := range deadSnapPacks {
				ch <- sp
			}
			close(ch)
			var delMu sync.Mutex
			var delErr error
			var deletedIDs []string
			workers := min(16, len(deadSnapPacks))
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for sp := range ch {
						if dctx.Err() != nil {
							return
						}
						if err := m.backend.Delete(dctx, sp.RemoteID); err != nil && !os.IsNotExist(err) {
							delMu.Lock()
							if delErr == nil {
								delErr = fmt.Errorf("gc delete snapshot pack %s: %w", sp.PackID, err)
								dcancel()
							}
							delMu.Unlock()
							return
						}
						delMu.Lock()
						deletedIDs = append(deletedIDs, sp.PackID)
						delMu.Unlock()
					}
				}()
			}
			wg.Wait()
			for _, pid := range deletedIDs {
				if err := m.state.DeleteSnapshotPack(pid); err != nil {
					return rep, fmt.Errorf("gc clean snapshot pack %s: %w", pid, err)
				}
			}
			if delErr != nil {
				return rep, delErr
			}
		}
	}

	// Gear-2: Zero-decrypt defragmentation of sparse & tiny packs + atomic snapshot rewrite.
	if opt.AllowRepack {
		dChanged, dTomb, derr := m.runGear2DefragLocked(ctx, opt, grace, rep)
		if derr != nil {
			return rep, derr
		}
		if dChanged {
			stateChanged = true
		}
		if dTomb {
			tombstonedAny = true
		}
	}

	if !dryRun {
		if prunedTrees, perr := hsync.PruneUnreferencedBackupTrees(ctx, m.syncStore, m.cfg.MasterKey, grace); perr == nil {
			rep.PrunedTreeShards = prunedTrees
		}
		if !opt.SkipJournalPrune {
			if dj, dc, jerr := m.eng.PruneObsoleteJournals(ctx, grace); jerr == nil {
				rep.PrunedJournals = dj
				rep.PrunedCheckpoints = dc
			}
		}
	}

	if !dryRun && stateChanged {
		if tombstonedAny || opt.AllowRepack {
			if _, err := m.eng.Push(ctx, m.repackMissingBlobs); err != nil {
				return rep, fmt.Errorf("gc push updates: %w", err)
			}
		}
		if raw, merr := m.eng.MarshalSnapshot(); merr == nil {
			_ = m.state.SaveKV(kvEngineState, raw)
		}
	}

	if !dryRun {
		m.state.CompactDB()
	}
	return rep, nil
}

// DeleteFolderBaseline removes persisted local baseline state for a folder ID (never touches LocalDir).
func DeleteFolderBaseline(dataDir, folderID string) error {
	dbPath := filepath.Join(dataDir, "dirsync", "dirsync.db")
	if _, err := os.Stat(dbPath); os.IsNotExist(err) {
		return nil
	}
	sdb, err := openStateDB(dbPath)
	if err != nil {
		return err
	}
	defer sdb.Close()
	return sdb.DeleteFolderBaseline(folderID)
}

// Registry helpers for persisting registered sync-dir & backup folders in <dataDir>/folders.json.
func FoldersConfigPath(dataDir string) string {
	return filepath.Join(dataDir, "folders.json")
}

func LoadFolderRegistry(dataDir string) ([]FolderConfig, error) {
	b, err := os.ReadFile(FoldersConfigPath(dataDir))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var list []FolderConfig
	if err := json.Unmarshal(b, &list); err != nil {
		return nil, err
	}
	return list, nil
}

func SaveFolderRegistry(dataDir string, list []FolderConfig) error {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return err
	}
	b, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	tmp := FoldersConfigPath(dataDir) + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return replaceFileAtomic(tmp, FoldersConfigPath(dataDir))
}
