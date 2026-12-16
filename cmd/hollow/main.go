package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/control"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	fusemount "github.com/wspl/hollow/internal/mount/fuse"
	nfsmount "github.com/wspl/hollow/internal/mount/nfs"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/vfs"
)

type VaultConfig struct {
	Backend     string `json:"backend"` // "localdir" or "gdrive"
	LocalDir    string `json:"local_dir,omitempty"`
	RcloneConf  string `json:"rclone_conf,omitempty"`
	RcloneSec   string `json:"rclone_section,omitempty"`
	VaultFolder string `json:"vault_folder,omitempty"`
	ProxyURL    string `json:"proxy_url,omitempty"`
	MasterKey   string `json:"master_key_hex"` // 32-byte hex key (0600 file)
}

func defaultDataDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".hollow")
}

func configPath(dataDir string) string { return filepath.Join(dataDir, "config.json") }
func defaultRcloneConf() string {
	home, _ := os.UserHomeDir()
	candidates := []string{
		filepath.Join(home, ".config", "rclone", "rclone.conf"),
	}
	if runtime.GOOS == "windows" {
		candidates = append(candidates,
			filepath.Join(home, "scoop", "apps", "rclone", "current", "rclone.conf"),
			filepath.Join(os.Getenv("APPDATA"), "rclone", "rclone.conf"),
		)
	}
	for _, p := range candidates {
		if _, err := os.Stat(p); err == nil {
			return p
		}
	}
	return candidates[0]
}

func sockPath(dataDir string) string {
	abs, err := filepath.Abs(dataDir)
	if err == nil {
		dataDir = abs
	}
	p := filepath.Join(dataDir, "hollow.sock")
	if len(p) <= 95 {
		return p
	}
	h := crypto.HashBytes([]byte(dataDir))
	return filepath.Join(os.TempDir(), "hollow-"+crypto.HashHex(h)[:16]+".sock")
}

func loadConfig(dataDir string) (*VaultConfig, [32]byte, error) {
	var key [32]byte
	b, err := os.ReadFile(configPath(dataDir))
	if err != nil {
		return nil, key, fmt.Errorf("read config %s (run 'hollow init' first): %w", configPath(dataDir), err)
	}
	var cfg VaultConfig
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, key, err
	}
	kb, err := hex.DecodeString(cfg.MasterKey)
	if err != nil || len(kb) != 32 {
		return nil, key, errors.New("invalid master_key_hex in config")
	}
	copy(key[:], kb)
	return &cfg, key, nil
}

func main() {
	log.SetFlags(log.Ltime | log.Lmicroseconds)
	if len(os.Args) < 2 {
		usage()
		os.Exit(1)
	}
	cmd := os.Args[1]
	args := os.Args[2:]
	var err error
	switch cmd {
	case "init":
		err = runInit(args)
	case "mount":
		err = runMount(args)
	case "status":
		err = runStatus(args)
	case "flush":
		err = runFlush(args)
	case "evict":
		err = runEvict(args)
	case "pin":
		err = runPin(args, true)
	case "unpin":
		err = runPin(args, false)
	case "offload":
		err = runOffload(args)
	case "list":
		err = runList(args)
	case "jobs":
		err = runJobs(args)
	case "job":
		err = runJob(args)
	case "restore":
		err = runRestore(args)
	case "gc":
		err = runGC(args)
	case "rm":
		err = runRemove(args)
	case "purge":
		err = runPurge(args)
	case "snap":
		err = runSnap(args)
	case "sync":
		err = runSync(args)
	case "devices":
		err = runDevices(args)
	case "conflicts":
		err = runConflicts(args)
	case "resolve":
		err = runResolve(args)
	case "sync-dir":
		err = runSyncDir(args)
	case "backup":
		err = runBackup(args)
	case "snapshot":
		err = runSnapshot(args)
	case "recover":
		err = runRecover(args)
	case "service":
		err = runService(args)
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		os.Exit(1)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "hollow %s: %v\n", cmd, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Println(`Hollow - local-first cloud virtual filesystem

Commands:
  init     Initialize a vault in --data-dir (default ~/.hollow)
  mount    Mount the vault at a user-specified directory
  status   Show cache, dirty queue, pack, and cloud transfer stats
  flush    Pack & upload all pending dirty files now and wait
  evict    Free local clean cache for a path (default /)
  pin      Pin a file or directory to local cache (never evict)
  unpin    Unpin a file or directory
  offload  Zero-copy takeover of an existing local folder into Hollow (default: faithful upload + evict)
  list     List all offloaded folders with local/cloud usage and sync state
  jobs     Show background offload upload jobs, dedup savings, and live progress
  job      Manage upload jobs (cancel [--restore] <job_id>)
  restore  Hydrate an offloaded folder back into a real local directory
  snap     Manage point-in-time filesystem snapshots (create | list | delete)
  sync     Run serverless multi-device CRDT sync on a mounted VFS (now | status | checkpoint)
  sync-dir Native local-folder bidirectional CRDT sync (no FUSE/WinFsp: add|list|remove|once|run|status|conflicts|resolve|devices|gc)
  backup   One-way encrypted backup & point-in-time snapshots (add|list|remove|run|snapshots|restore|delete-snapshot)
  devices  List active devices participating in multi-device sync
  conflicts List projected conflict copies across the vault
  resolve  Resolve a projected conflict copy by path
  gc       Reclaim dead packs, compact sparse packs & merge tiny packs (zero-decrypt)
  rm       Fast atomic delete of a file or subtree (bypasses FUSE IPC; use -r for dirs)
  purge    Delete a path from active tree AND all snapshots, then scrub cloud packs
  snapshot Upload an encrypted SQLite metadata backup to the cloud backend
  recover  Restore a vault's metadata DB from the cloud onto a blank machine
  service  Manage headless macOS LaunchAgent daemon (install | uninstall | status)`)
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func runInit(args []string) error {
	fs := flag.NewFlagSet("init", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault metadata & local staging directory")
	backend := fs.String("backend", "localdir", "storage backend: localdir | gdrive")
	localDir := fs.String("local-dir", "", "backend directory when --backend=localdir")
	rcloneConf := fs.String("rclone-conf", defaultRcloneConf(), "path to rclone.conf for gdrive OAuth")
	rcloneSec := fs.String("rclone-section", "gdrive", "section name in rclone.conf")
	vaultFolder := fs.String("vault-folder", "hollow-vault", "folder path on Google Drive")
	proxyURL := fs.String("proxy", "", "optional HTTP/HTTPS proxy URL (else uses HTTPS_PROXY)")
	masterKeyHex := fs.String("master-key", "", "optional 64-hex master key to join an existing multi-device vault")
	_ = fs.Parse(args)

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		return err
	}
	mkHex := strings.TrimSpace(*masterKeyHex)
	if mkHex != "" {
		kb, err := hex.DecodeString(mkHex)
		if err != nil || len(kb) != 32 {
			return errors.New("--master-key must be 64 hex characters (32 bytes)")
		}
	} else {
		keyBytes, err := crypto.RandomBytes(32)
		if err != nil {
			return err
		}
		mkHex = hex.EncodeToString(keyBytes)
	}
	cfg := VaultConfig{
		Backend:     *backend,
		LocalDir:    *localDir,
		RcloneConf:  *rcloneConf,
		RcloneSec:   *rcloneSec,
		VaultFolder: *vaultFolder,
		ProxyURL:    *proxyURL,
		MasterKey:   mkHex,
	}
	if cfg.Backend == "localdir" && cfg.LocalDir == "" {
		cfg.LocalDir = filepath.Join(*dataDir, "cloud-local")
	}
	b, _ := json.MarshalIndent(cfg, "", "  ")
	if err := os.WriteFile(configPath(*dataDir), b, 0o600); err != nil {
		return err
	}
	// Initialize SQLite schema immediately.
	m, err := meta.Open(filepath.Join(*dataDir, "meta.db"))
	if err != nil {
		return err
	}
	_ = m.Close()
	fmt.Printf("initialized hollow vault in %s (backend=%s)\n", *dataDir, cfg.Backend)
	return nil
}

func openBackend(ctx context.Context, cfg *VaultConfig) (store.Backend, error) {
	switch cfg.Backend {
	case "localdir":
		return store.NewLocalDir(cfg.LocalDir, 0)
	case "gdrive":
		gcfg, err := store.LoadRcloneGDriveConfig(cfg.RcloneConf, cfg.RcloneSec, cfg.VaultFolder)
		if err != nil {
			return nil, err
		}
		if cfg.ProxyURL != "" {
			gcfg.ProxyURL = cfg.ProxyURL
		}
		return store.NewGDrive(ctx, *gcfg)
	default:
		return nil, fmt.Errorf("unknown backend %q", cfg.Backend)
	}
}

func runMount(args []string) error {
	fs := flag.NewFlagSet("mount", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault metadata & staging directory")
	cacheDir := fs.String("cache-dir", "", "custom fast cache directory (defaults to <data-dir>/cache)")
	cacheMaxMB := fs.Int64("cache-max-mb", 20480, "max clean read cache size in MiB (SSD S3-GDSF tier)")
	ramCacheMB := fs.Int64("ram-cache-mb", -1, "in-memory hot/sequential ring buffer in MiB (-1 = auto up to 192 MiB; 0 = disabled)")
	stagingMaxMB := fs.Int64("staging-max-mb", -1, "soft backpressure quota for dirty write staging in MiB (-1 = auto max(2*cache, 512 MiB); 0 = unlimited)")
	minFreeMB := fs.Int64("min-free-mb", 10240, "minimum free disk space floor in MiB before aggressively trimming clean cache")
	mode := fs.String("mode", "auto", "mount driver: auto | fuse | nfs")
	volName := fs.String("volname", "Hollow", "volume label in Finder / Explorer")
	fuseBackend := fs.String("fuse-backend", "auto", "macOS FUSE backend: auto | fskit | kernel | smb | nfs")
	allowOther := fs.Bool("allow-other", false, "FUSE allow_other option")
	maxUploads := fs.Int("max-uploads", 4, "concurrent pack uploads")
	packSizeMB := fs.Int64("pack-size-mb", 32, "target pack size in MiB")
	chunkSizeMB := fs.Int64("chunk-size-mb", 4, "large-file chunk size in MiB")
	quiescence := fs.Duration("quiescence", 10*time.Second, "wait after file/dir quiet before packing partial tail")
	tinyQuiescence := fs.Duration("tiny-quiescence", 60*time.Second, "longer wait for tiny (<1 MiB) tail batches to prevent 1 KB pack fragmentation")
	tinyBatchKB := fs.Int64("tiny-batch-kb", 1024, "tail batch threshold in KiB below which --tiny-quiescence applies")
	compression := fs.String("compression", "fast", "small-blob compression mode: fast (zstd level 1, ~440 MiB/s) | default | off")
	keepCache := fs.Bool("keep-cache", true, "retain uploaded files in clean cache until LRU/evict")
	autoSnap := fs.Bool("auto-snapshot", true, "automatically back up encrypted metadata snapshot to cloud after uploads settle")
	autoGC := fs.Duration("auto-gc", time.Hour, "Gear-1 automatic dead-pack GC interval (0 disables; 0 bandwidth, uses Trash)")
	autoGCGrace := fs.Duration("auto-gc-grace", 24*time.Hour, "minimum pack age before automatic GC removes a 0%-live pack")
	autoRepack := fs.Bool("auto-repack", false, "Gear-2 automatic sparse-pack compaction (false by default to protect home bandwidth)")
	syncEnabled := fs.Bool("sync", false, "enable serverless multi-device CRDT sync (encrypted per-device journals)")
	deviceID := fs.String("device-id", "", "optional explicit device ID for multi-device sync (auto-generated & persisted if empty)")
	syncInterval := fs.Duration("sync-interval", 5*time.Second, "background sync pull/push interval when --sync is enabled (0 disables background loop)")
	_ = fs.Parse(args)

	if fs.NArg() < 1 {
		return errors.New("usage: hollow mount [flags] <mountpoint>")
	}
	rawMount := strings.TrimSpace(fs.Arg(0))
	var mountPoint string
	if runtime.GOOS == "windows" && ((len(rawMount) == 2 && rawMount[1] == ':') || (len(rawMount) == 3 && rawMount[1] == ':' && (rawMount[2] == '\\' || rawMount[2] == '/'))) {
		mountPoint = strings.ToUpper(rawMount[:2])
	} else {
		var err error
		mountPoint, err = filepath.Abs(rawMount)
		if err != nil {
			return err
		}
		if realParent, err := filepath.EvalSymlinks(filepath.Dir(mountPoint)); err == nil {
			mountPoint = filepath.Join(realParent, filepath.Base(mountPoint))
		}
	}

	cfg, masterKey, err := loadConfig(*dataDir)
	if err != nil {
		return err
	}
	cDir := *cacheDir
	if cDir == "" {
		cDir = filepath.Join(*dataDir, "cache")
	}
	m, err := meta.Open(filepath.Join(*dataDir, "meta.db"))
	if err != nil {
		return err
	}
	defer m.Close()

	c, err := cache.New(filepath.Join(*dataDir, "staging"), cDir, *cacheMaxMB*1024*1024)
	if err != nil {
		return err
	}
	if *ramCacheMB >= 0 {
		c.SetRAMCap(*ramCacheMB * 1024 * 1024)
	}
	if *stagingMaxMB >= 0 {
		c.SetStagingMaxBytes(*stagingMaxMB * 1024 * 1024)
	} else {
		autoStg := max(*cacheMaxMB*2, int64(512))
		c.SetStagingMaxBytes(autoStg * 1024 * 1024)
	}
	if *minFreeMB > 0 {
		c.SetMinFreeBytes(*minFreeMB * 1024 * 1024)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	backend, err := openBackend(ctx, cfg)
	if err != nil {
		return err
	}

	compMode, err := crypto.ParseCompressionMode(*compression)
	if err != nil {
		return err
	}
	pcfg := pack.Config{
		ChunkSize:          *chunkSizeMB * 1024 * 1024,
		TargetPackSize:     *packSizeMB * 1024 * 1024,
		MaxUploads:         *maxUploads,
		Quiescence:         *quiescence,
		TinyQuiescence:     *tinyQuiescence,
		TinyBatchThreshold: *tinyBatchKB * 1024,
		KeepInCache:        *keepCache,
		Compression:        compMode,
	}
	vcfg := vfs.DefaultConfig()
	vcfg.AutoSnapshot = *autoSnap
	vcfg.AutoGCInterval = *autoGC
	vcfg.AutoGCGrace = *autoGCGrace
	vcfg.AutoRepack = *autoRepack
	vcfg.SyncEnabled = *syncEnabled
	vcfg.DeviceID = *deviceID
	vcfg.SyncInterval = *syncInterval
	hfs := vfs.New(vcfg, pcfg, masterKey, m, c, backend)
	hfs.Start(ctx)
	defer hfs.Stop()

	chosen := *mode
	if chosen == "auto" {
		switch runtime.GOOS {
		case "linux", "windows":
			chosen = "fuse"
		case "darwin":
			if fusemount.Available() {
				chosen = "fuse"
			} else {
				chosen = "nfs"
			}
		default:
			chosen = "nfs"
		}
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	switch chosen {
	case "fuse":
		srv, err := fusemount.Mount(mountPoint, hfs, fusemount.Options{
			AllowOther: *allowOther,
			VolName:    *volName,
			Backend:    *fuseBackend,
		})
		if err != nil {
			return err
		}
		ctrl, err := control.StartServer(sockPath(*dataDir), mountPoint, hfs)
		if err != nil {
			_ = srv.Unmount()
			return err
		}
		defer ctrl.Close()
		log.Printf("hollow mounted (fuse) at %s (backend=%s cache=%s)", mountPoint, cfg.Backend, cDir)
		go func() {
			<-sigCh
			log.Printf("unmounting %s...", mountPoint)
			cancel()
			_ = srv.Unmount()
		}()
		srv.Wait()
	case "nfs":
		srv, err := nfsmount.Mount(mountPoint, hfs)
		if err != nil {
			return err
		}
		ctrl, err := control.StartServer(sockPath(*dataDir), mountPoint, hfs)
		if err != nil {
			_ = srv.Unmount()
			return err
		}
		defer ctrl.Close()
		log.Printf("hollow mounted (nfs %s) at %s (backend=%s cache=%s)", srv.Addr(), mountPoint, cfg.Backend, cDir)
		<-sigCh
		log.Printf("unmounting %s...", mountPoint)
		cancel()
		if err := srv.Unmount(); err != nil {
			log.Printf("unmount warning: %v", err)
		}
	default:
		return fmt.Errorf("unknown mount mode %q", chosen)
	}
	return nil
}

func runStatus(args []string) error {
	fs := flag.NewFlagSet("status", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)
	st, err := control.NewClient(sockPath(*dataDir)).Status()
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(st)
	}
	fmt.Printf("Mount:      %s (compression=%s)\n", st.MountPoint, st.Compression)
	fmt.Printf("Files:      %d total (%d dirty / %.1f MiB, %d cached / %.1f MiB, %d cloud / %.1f MiB)\n",
		st.Vault.TotalFiles,
		st.Vault.DirtyFiles, float64(st.Vault.DirtyBytes)/(1<<20),
		st.Vault.CachedFiles, float64(st.Vault.CachedBytes)/(1<<20),
		st.Vault.CloudFiles, float64(st.Vault.CloudBytes)/(1<<20))
	fmt.Printf("Packs:      %d packs (%.1f MiB), %d deduped blobs (%.1f MiB raw)\n",
		st.Vault.PackCount, float64(st.Vault.PackBytes)/(1<<20),
		st.Vault.BlobCount, float64(st.Vault.BlobRawBytes)/(1<<20))
	fmt.Printf("LocalCache: SSD=%.1f/%.0f MiB (S=%.1f M=%.1f G=%.1f) | RAM=%.1f/%.0f MiB | ActiveUploads=%d Jobs=%d\n",
		float64(st.Cache.SSDBytes)/(1<<20), float64(st.Cache.SSDMaxBytes)/(1<<20),
		float64(st.Cache.SmallBytes)/(1<<20), float64(st.Cache.MainBytes)/(1<<20), float64(st.Cache.GhostBytes)/(1<<20),
		float64(st.Cache.RAMBytes)/(1<<20), float64(st.Cache.RAMMaxBytes)/(1<<20),
		st.ActiveUploads, st.ActiveJobs)
	fmt.Printf("CacheStats: policy=%s ram_hits=%d ssd_hits=%d seq_bypass=%d ghost_promotes=%d ssd_written=%.1f MiB\n",
		st.Cache.Policy, st.Cache.RAMHits, st.Cache.SSDHits, st.Cache.SeqBypasses, st.Cache.GhostPromotes,
		float64(st.Cache.SSDWriteBytes)/(1<<20))
	fmt.Printf("Reads:      local=%d frames=%d blobs=%d whole_packs=%d\n",
		st.LocalHits, st.FrameFetches, st.BlobFetches, st.WholePackFetches)
	fmt.Printf("Backend:    GETs=%d (%.1f MiB) | PUTs=%d (%.1f MiB) | retries=%d\n",
		st.BackendGets, float64(st.BackendGetBytes)/(1<<20),
		st.BackendPuts, float64(st.BackendPutBytes)/(1<<20),
		st.BackendRetries)
	fmt.Printf("Snapshots:  %d | Reclaimable: %.1f MiB (%d dead, %d sparse, %d tiny packs)\n",
		st.SnapshotCount, float64(st.GCReclaimBytes)/(1<<20), st.GCDeadPacks, st.GCSparsePacks, st.GCTinyPacks)
	return nil
}

func runFlush(args []string) error {
	fs := flag.NewFlagSet("flush", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	_ = fs.Parse(args)
	t0 := time.Now()
	if err := control.NewClient(sockPath(*dataDir)).Flush(); err != nil {
		return err
	}
	fmt.Printf("flushed in %.2fs\n", time.Since(t0).Seconds())
	return nil
}

func runEvict(args []string) error {
	fs := flag.NewFlagSet("evict", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	_ = fs.Parse(args)
	p := "/"
	if fs.NArg() > 0 {
		p = fs.Arg(0)
	}
	res, err := control.NewClient(sockPath(*dataDir)).Evict(p)
	if err != nil {
		return err
	}
	fmt.Printf("evicted %d files, freed %.1f MiB\n", res.EvictedFiles, float64(res.FreedBytes)/(1<<20))
	return nil
}

func runPin(args []string, pinned bool) error {
	fs := flag.NewFlagSet("pin", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	hydrate := fs.Bool("hydrate", true, "immediately download cloud-only files when pinning")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return errors.New("path required")
	}
	n, err := control.NewClient(sockPath(*dataDir)).Pin(fs.Arg(0), pinned, *hydrate)
	if err != nil {
		return err
	}
	fmt.Printf("updated %d inodes (pinned=%v)\n", n, pinned)
	return nil
}

func runSnapshot(args []string) error {
	fs := flag.NewFlagSet("snapshot", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	_ = fs.Parse(args)
	t0 := time.Now()
	res, err := control.NewClient(sockPath(*dataDir)).Snapshot()
	if err != nil {
		return err
	}
	fmt.Printf("uploaded snapshot %s (raw %.1f KiB -> enc %.1f KiB, id=%s) in %.2fs\n",
		res.Name, float64(res.RawBytes)/1024, float64(res.EncBytes)/1024, res.RemoteID, time.Since(t0).Seconds())
	return nil
}

func runRecover(args []string) error {
	fs := flag.NewFlagSet("recover", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "target vault directory to restore into")
	masterKeyHex := fs.String("master-key", "", "64-char hex master key (or leave empty to read from existing config.json)")
	backend := fs.String("backend", "", "storage backend: localdir | gdrive (if creating new config)")
	localDir := fs.String("local-dir", "", "backend directory when --backend=localdir")
	rcloneConf := fs.String("rclone-conf", defaultRcloneConf(), "path to rclone.conf for gdrive OAuth")
	rcloneSec := fs.String("rclone-section", "gdrive", "section name in rclone.conf")
	vaultFolder := fs.String("vault-folder", "hollow-vault", "folder path on Google Drive")
	proxyURL := fs.String("proxy", "", "optional HTTP/HTTPS proxy URL")
	snapName := fs.String("snapshot", "", "specific snapshot filename (defaults to newest)")
	_ = fs.Parse(args)

	if err := os.MkdirAll(*dataDir, 0o700); err != nil {
		return err
	}
	var cfg *VaultConfig
	var masterKey [32]byte
	if *backend != "" || *masterKeyHex != "" {
		if len(*masterKeyHex) != 64 {
			return errors.New("--master-key must be a 64-char hex string")
		}
		kb, err := hex.DecodeString(*masterKeyHex)
		if err != nil || len(kb) != 32 {
			return errors.New("invalid --master-key hex")
		}
		copy(masterKey[:], kb)
		if *backend == "" {
			*backend = "gdrive"
		}
		cfg = &VaultConfig{
			Backend:     *backend,
			LocalDir:    *localDir,
			RcloneConf:  *rcloneConf,
			RcloneSec:   *rcloneSec,
			VaultFolder: *vaultFolder,
			ProxyURL:    *proxyURL,
			MasterKey:   *masterKeyHex,
		}
		b, _ := json.MarshalIndent(cfg, "", "  ")
		if err := os.WriteFile(configPath(*dataDir), b, 0o600); err != nil {
			return err
		}
	} else {
		var err error
		cfg, masterKey, err = loadConfig(*dataDir)
		if err != nil {
			return err
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	be, err := openBackend(ctx, cfg)
	if err != nil {
		return err
	}
	t0 := time.Now()
	snap, cloudFiles, err := vfs.RecoverMetaDB(ctx, masterKey, be, filepath.Join(*dataDir, "meta.db"), *snapName)
	if err != nil {
		return err
	}
	fmt.Printf("recovered %s (%d cloud files ready) into %s in %.2fs\n",
		snap.Name, cloudFiles, *dataDir, time.Since(t0).Seconds())
	return nil
}

func runOffload(args []string) error {
	fs := flag.NewFlagSet("offload", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	vaultPath := fs.String("vault-path", "", "destination path inside vault (default offloads/<name>)")
	policy := fs.String("policy", vfs.PolicyUpload, "build-cache policy: upload (faithful all) | drop-caches | ignore-local")
	evict := fs.Bool("evict", true, "release local staging space immediately after each pack commits to cloud")
	dryRun := fs.Bool("dry-run", false, "preview files, bytes, and any dropped caches without modifying disk")
	waitDone := fs.Bool("wait", false, "flush and wait for upload to complete before returning")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return errors.New("local directory path required")
	}
	cli := control.NewClient(sockPath(*dataDir))
	res, err := cli.Offload(control.OffloadReq{
		Path:             fs.Arg(0),
		VaultPath:        *vaultPath,
		Policy:           *policy,
		EvictAfterUpload: *evict,
		DryRun:           *dryRun,
	})
	if err != nil {
		return err
	}
	if *waitDone && !*dryRun {
		if err := cli.Flush(); err != nil {
			return err
		}
	}
	if *asJSON {
		return printJSON(res)
	}
	if res.DryRun {
		fmt.Printf("[dry-run] %s -> %s (policy=%s, evict=%v)\n", res.OrigPath, res.VaultPath, res.Policy, res.EvictOnSync)
		fmt.Printf("  Upload:     %d files (%.2f MiB)\n", res.Files, float64(res.Bytes)/(1<<20))
		if res.DroppedFiles > 0 || len(res.DroppedDirs) > 0 {
			fmt.Printf("  DropCaches: %d files (%.2f MiB) in %v\n", res.DroppedFiles, float64(res.DroppedBytes)/(1<<20), res.DroppedDirs)
		}
		if res.LocalOnlyFiles > 0 {
			fmt.Printf("  LocalOnly:  %d files (%.2f MiB)\n", res.LocalOnlyFiles, float64(res.LocalOnlyBytes)/(1<<20))
		}
		return nil
	}
	fmt.Printf("offloaded %d files (%.2f MiB) -> %s [job=%s policy=%s evict=%v]\n",
		res.Files, float64(res.Bytes)/(1<<20), res.VaultPath, res.JobID, res.Policy, res.EvictOnSync)
	if res.DroppedFiles > 0 {
		fmt.Printf("  dropped build caches: %d files (%.2f MiB) in %v\n", res.DroppedFiles, float64(res.DroppedBytes)/(1<<20), res.DroppedDirs)
	}
	if res.LocalOnlyFiles > 0 {
		fmt.Printf("  kept local-only:      %d files (%.2f MiB)\n", res.LocalOnlyFiles, float64(res.LocalOnlyBytes)/(1<<20))
	}
	return nil
}

func runList(args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)
	list, err := control.NewClient(sockPath(*dataDir)).Offloads()
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(list)
	}
	if len(list) == 0 {
		fmt.Println("no offloaded folders")
		return nil
	}
	for _, o := range list {
		fmt.Printf("%-10s  %6d files  %7.1f MiB (dirty=%.1f cached=%.1f cloud=%.1f local=%.1f)  %s -> %s\n",
			o.Status, o.TotalFiles, float64(o.TotalBytes)/(1<<20),
			float64(o.DirtyBytes)/(1<<20), float64(o.CachedBytes)/(1<<20),
			float64(o.CloudBytes)/(1<<20), float64(o.LocalOnlyBytes)/(1<<20),
			o.OrigPath, o.VaultPath)
	}
	return nil
}

func runJobs(args []string) error {
	fs := flag.NewFlagSet("jobs", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)
	list, err := control.NewClient(sockPath(*dataDir)).Jobs()
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(list)
	}
	if len(list) == 0 {
		fmt.Println("no upload jobs")
		return nil
	}
	for _, j := range list {
		fmt.Printf("%-16s  %-9s  %5.1f%%  synced=%d/%d (%.1f/%.1f MiB)  dedup=%.1f MiB  skipped=%d  subtree_dirty=%d  %s\n",
			j.JobID, j.State, j.ProgressPct,
			j.SyncedFiles, j.InitialFiles,
			float64(j.SyncedBytes)/(1<<20), float64(j.InitialBytes)/(1<<20),
			float64(j.DedupedBytes)/(1<<20), j.SkippedFiles, j.SubtreeDirtyFiles, j.OrigPath)
	}
	return nil
}

func runJob(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: hollow job cancel [--restore] [--json] <job_id>")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "cancel":
		fs := flag.NewFlagSet("job cancel", flag.ExitOnError)
		dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
		restore := fs.Bool("restore", false, "also restore the offloaded directory back to a normal local directory")
		asJSON := fs.Bool("json", false, "output structured JSON")
		_ = fs.Parse(rest)
		if fs.NArg() < 1 {
			return errors.New("job_id required")
		}
		st, err := control.NewClient(sockPath(*dataDir)).CancelJob(fs.Arg(0), *restore)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(st)
		}
		fmt.Printf("canceled %s (state=%s, restored=%v, synced=%d/%d)\n",
			st.JobID, st.State, *restore, st.SyncedFiles, st.InitialFiles)
		return nil
	default:
		return fmt.Errorf("unknown job subcommand %q (expected cancel)", sub)
	}
}

func runRestore(args []string) error {
	fs := flag.NewFlagSet("restore", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return errors.New("original offloaded path required")
	}
	res, err := control.NewClient(sockPath(*dataDir)).Restore(fs.Arg(0))
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	fmt.Printf("restored %d files (%.1f MiB) back into real local directory %s\n",
		res.Files, float64(res.Bytes)/(1<<20), fs.Arg(0))
	return nil
}

func runGC(args []string) error {
	fs := flag.NewFlagSet("gc", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	dryRun := fs.Bool("dry-run", false, "analyze reclaimable space without modifying cloud or DB")
	minLive := fs.Float64("min-live", 0.60, "repack sparse packs whose live ratio is below this threshold")
	minPackMB := fs.Int64("min-pack-mb", 4, "merge healthy tiny packs smaller than this size in MiB when >=2 exist (0 disables)")
	deadOnly := fs.Bool("dead-only", false, "only remove 0%-live dead packs (0 bytes download/upload)")
	scanOrphans := fs.Bool("scan-orphans", false, "also scan cloud packs/ for orphaned .hpk files left by crashes")
	permanent := fs.Bool("permanent", false, "permanently delete old packs instead of moving to Drive Trash (30d safety)")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)

	t0 := time.Now()
	rep, err := control.NewClient(sockPath(*dataDir)).GC(control.GCReq{
		DryRun:           *dryRun,
		MinLiveRatio:     *minLive,
		MinPackSize:      *minPackMB * 1024 * 1024,
		Permanent:        *permanent,
		AllowRepack:      !*deadOnly,
		ScanCloudOrphans: *scanOrphans,
	})
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(rep)
	}
	mode := "GC"
	if rep.DryRun {
		mode = "GC dry-run"
	}
	fmt.Printf("%s completed in %.2fs:\n", mode, time.Since(t0).Seconds())
	fmt.Printf("  Packs:   %d dead (0%% live), %d sparse (<%.0f%% live), %d tiny (<%d MiB), %d healthy, %d cloud orphans\n",
		rep.DeadPacks, rep.SparsePacks, *minLive*100, rep.TinyPacks, *minPackMB, rep.HealthyPacks, rep.CloudOrphans)
	if rep.DryRun {
		fmt.Printf("  Plan:    reclaimable %.2f MiB | est download %.2f MiB | est upload %.2f MiB (%d blobs moved, %d blobs dead)\n",
			float64(rep.ReclaimableBytes)/(1<<20), float64(rep.DownloadBytes)/(1<<20), float64(rep.UploadBytes)/(1<<20),
			rep.MovedBlobs, rep.DeletedBlobs)
	} else {
		fmt.Printf("  Result:  reclaimed %.2f MiB | %d new packs | downloaded %.2f MiB | uploaded %.2f MiB | cloud_snapshot=%v\n",
			float64(rep.ReclaimedBytes)/(1<<20), rep.NewPacks, float64(rep.DownloadBytes)/(1<<20), float64(rep.UploadBytes)/(1<<20),
			rep.SnapshotUploaded)
	}
	return nil
}

func runRemove(args []string) error {
	fs := flag.NewFlagSet("rm", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	recursive := fs.Bool("r", false, "recursively remove directories and their contents")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return errors.New("usage: hollow rm [-r] [--json] <vault-path>")
	}
	t0 := time.Now()
	res, err := control.NewClient(sockPath(*dataDir)).Remove(fs.Arg(0), *recursive)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	fmt.Printf("removed %s (%d files, %d dirs, freed %.2f MiB staging) in %.3fs\n",
		res.Path, res.DeletedFiles, res.DeletedDirs, float64(res.FreedStagingBytes)/(1<<20), time.Since(t0).Seconds())
	return nil
}

func runPurge(args []string) error {
	fs := flag.NewFlagSet("purge", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	permanent := fs.Bool("permanent", false, "permanently delete scrubbed packs instead of moving to Drive Trash")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return errors.New("usage: hollow purge [--permanent] <vault-path>")
	}
	res, err := control.NewClient(sockPath(*dataDir)).Purge(fs.Arg(0), *permanent)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(res)
	}
	fmt.Printf("purged %s (%d records removed across active tree & snapshots); reclaimed %.2f MiB (%d dead, %d repacked)\n",
		fs.Arg(0), res.RemovedNodes, float64(res.GC.ReclaimedBytes)/(1<<20), res.GC.DeadPacks, res.GC.SparsePacks)
	return nil
}

func runSnap(args []string) error {
	if len(args) < 1 {
		return errors.New("usage: hollow snap <create|list|delete> [flags] [name]")
	}
	sub := args[0]
	rest := args[1:]
	fs := flag.NewFlagSet("snap "+sub, flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault directory")
	note := fs.String("note", "", "optional snapshot note")
	asJSON := fs.Bool("json", false, "output structured JSON")
	_ = fs.Parse(rest)

	cli := control.NewClient(sockPath(*dataDir))
	switch sub {
	case "create":
		name := ""
		if fs.NArg() > 0 {
			name = fs.Arg(0)
		}
		rec, err := cli.SnapCreate(name, *note)
		if err != nil {
			return err
		}
		fmt.Printf("created snapshot %s (%d files, %.1f MiB) -> browse at /.snapshots/%s\n",
			rec.Name, rec.FileCount, float64(rec.TotalSize)/(1<<20), rec.Name)
		return nil
	case "list":
		list, err := cli.SnapList()
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(list)
		}
		if len(list) == 0 {
			fmt.Println("no snapshots")
			return nil
		}
		for _, s := range list {
			fmt.Printf("%-22s  %6d files  %8.1f MiB  %s  %s\n",
				s.Name, s.FileCount, float64(s.TotalSize)/(1<<20),
				time.Unix(0, s.CreatedNS).Format("2006-01-02 15:04:05"), s.Note)
		}
		return nil
	case "delete":
		if fs.NArg() < 1 {
			return errors.New("snapshot name required")
		}
		if err := cli.SnapDelete(fs.Arg(0)); err != nil {
			return err
		}
		fmt.Printf("deleted snapshot %s (run 'hollow gc' to reclaim unreferenced packs)\n", fs.Arg(0))
		return nil
	default:
		return fmt.Errorf("unknown snap subcommand %q (expected create|list|delete)", sub)
	}
}

func runSync(args []string) error {
	sub := "now"
	subArgs := args
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		sub = args[0]
		subArgs = args[1:]
	}
	fs := flag.NewFlagSet("sync", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
	noFlush := fs.Bool("no-flush", false, "skip flushing pending dirty files before syncing")
	asJSON := fs.Bool("json", false, "output JSON")
	_ = fs.Parse(subArgs)

	cli := control.NewClient(sockPath(*dataDir))
	switch sub {
	case "now":
		rep, err := cli.SyncNow(!*noFlush)
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(rep)
		}
		fmt.Printf("synced device=%s pulled=%d pushed=%d conflicts=%d active_devices=%d\n",
			rep.DeviceID, rep.PulledOps, rep.PushedOps, rep.Conflicts, rep.ActiveDevs)
		return nil
	case "status":
		st, err := cli.SyncStatus()
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(st)
		}
		fmt.Printf("Device:        %s\n", st.DeviceID)
		fmt.Printf("Journal Seq:   batch=%d op=%d (pending_ops=%d pending_packs=%d)\n", st.BatchSeq, st.OpSeq, st.PendingOps, st.PendingPacks)
		fmt.Printf("Packs:         known=%d tombstoned=%d\n", st.KnownPacks, st.TombstonedPack)
		fmt.Printf("Conflicts:     %d\n", st.Conflicts)
		fmt.Printf("Active Devs:   %d\n", len(st.ActiveDevices))
		return nil
	case "checkpoint":
		resp, err := cli.SyncCheckpoint()
		if err != nil {
			return err
		}
		if *asJSON {
			return printJSON(resp)
		}
		fmt.Printf("uploaded encrypted sync checkpoint: %s\n", resp.Path)
		return nil
	default:
		return fmt.Errorf("unknown sync subcommand %q (expected now|status|checkpoint)", sub)
	}
}

func runDevices(args []string) error {
	fs := flag.NewFlagSet("devices", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
	asJSON := fs.Bool("json", false, "output JSON")
	_ = fs.Parse(args)

	cli := control.NewClient(sockPath(*dataDir))
	st, err := cli.SyncStatus()
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(st.ActiveDevices)
	}
	if len(st.ActiveDevices) == 0 {
		fmt.Println("no active devices seen yet (run 'hollow sync' first)")
		return nil
	}
	for _, d := range st.ActiveDevices {
		self := ""
		if d.DeviceID == st.DeviceID {
			self = " (this device)"
		}
		fmt.Printf("%-20s  os=%-8s  hb_seq=%-5d  seen=%s%s\n",
			d.DeviceID, d.OS, d.Seq, time.Unix(0, d.SeenAtNS).Format("2006-01-02 15:04:05"), self)
	}
	return nil
}

func runConflicts(args []string) error {
	fs := flag.NewFlagSet("conflicts", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
	asJSON := fs.Bool("json", false, "output JSON")
	_ = fs.Parse(args)

	cli := control.NewClient(sockPath(*dataDir))
	list, err := cli.SyncConflicts()
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(list)
	}
	if len(list) == 0 {
		fmt.Println("no unresolved conflicts")
		return nil
	}
	for _, c := range list {
		fmt.Printf("[%-7s] %s  (primary=%s size=%d rev=%s)\n", c.Kind, c.Path, c.PrimaryPath, c.Size, c.RevID)
	}
	return nil
}

func runResolve(args []string) error {
	fs := flag.NewFlagSet("resolve", flag.ExitOnError)
	dataDir := fs.String("data-dir", defaultDataDir(), "vault data directory")
	_ = fs.Parse(args)
	if fs.NArg() < 1 {
		return errors.New("usage: hollow resolve [--data-dir ...] <conflict-vault-path>")
	}
	cli := control.NewClient(sockPath(*dataDir))
	if err := cli.SyncResolve(fs.Arg(0)); err != nil {
		return err
	}
	fmt.Printf("resolved conflict %s\n", fs.Arg(0))
	return nil
}
