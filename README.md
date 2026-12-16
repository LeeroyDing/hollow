# Hollow

Hollow is a local-first, client-side encrypted virtual filesystem written in Go, designed for high-latency, high-concurrency cloud storage (such as Google Drive).

It lets you transparently offload cold project directories and media archives to cloud storage—freeing local SSD space immediately while keeping files accessible at their original paths with local-disk metadata speed.

```text
     ┌───────────────────────────────┐     ┌───────────────────────────────┐
     │         Virtual Drive         │     │    Local Folders (no FUSE)    │
     │  FSKit / FUSE3 / WinFsp / NFS │     │       sync-dir / backup       │
     └───────────────┬───────────────┘     └───────────────┬───────────────┘
                     └──────────────────┬──────────────────┘
                                        ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │                              Hollow (Local)                               │
  │                                                                           │
  │  ┌───────────────────────────────┐     ┌───────────────────────────────┐  │
  │  │     Local Cache & Staging     │     │       SQLite WAL Index        │  │
  │  │    RAM + SSD, local writes    │◄───►│   file tree, sync baseline    │  │
  │  └───────────────┬───────────────┘     └───────────────┬───────────────┘  │
  │                  │ chunk, BLAKE3 dedup                 │ CRDT ops         │
  │                  ▼ Zstd + XChaCha20                    ▼ (no server)      │
  │  ┌───────────────────────────────┐     ┌───────────────────────────────┐  │
  │  │      Packer & Decryptor       │     │       CRDT Sync Engine        │  │
  │  │  16-64 MiB immutable packs    │◄───►│    journals, conflicts, GC    │  │
  │  └───────────────┬───────────────┘     └───────────────┬───────────────┘  │
  └──────────────────┼─────────────────────────────────────┼──────────────────┘
                     │ PUT packs / Range GET               │ PUT / poll logs
                     ▼                                     ▼
  ┌───────────────────────────────────────────────────────────────────────────┐
  │              Cloud Object Storage (Google Drive / localdir)               │
  │                                                                           │
  │  ┌───────────────────────────────┐     ┌───────────────────────────────┐  │
  │  │  Encrypted Data Packs (.hpk)  │     │  Encrypted Journals & Snaps   │  │
  │  │       content-addressed       │     │     per-device, lock-free     │  │
  │  └───────────────▲───────────────┘     └───────────────▲───────────────┘  │
  └──────────────────┼─────────────────────────────────────┼──────────────────┘
                     │                                     │
                     └──────────────────┬──────────────────┘
                                        │  same vault + master key
                               ┌────────┴────────┐
                               │  Other Devices  │
                               │  Mac/Win/Linux  │
                               └─────────────────┘
```

## Key Features

- **Local-speed metadata & writes**: `ls`, `stat`, `rename`, `mkdir`, and writes execute on local SQLite WAL + staging without blocking on cloud RTTs.
- **Zero-copy folder offload**: `hollow offload <dir>` atomically moves an existing folder into staging (same volume, zero extra space), replaces it with a symlink (macOS/Linux) or NTFS Directory Junction (Windows, no admin required), uploads encrypted packs in the background, and frees local space pack-by-pack as uploads commit.
- **Client-side encryption & dedup**: Content-addressed BLAKE3-256 deduplication, optional fast Zstd compression, and per-blob/per-64 KiB-frame XChaCha20-Poly1305 AEAD encryption.
- **Pack-based storage for high-RTT clouds**: Groups small files by directory into immutable `16–64 MiB` `.hpk` packs to eliminate per-file API overhead, with adaptive single-range, directory-pack, and sequential lookahead cold reads.
- **Cloud-tuned cache engine (`S3-GDSF + GhostBig + SeqBypass`)**: Two-tier DRAM ring + persistent SSD cache that isolates one-hit scans, bypasses SSD writes for sequential streams, prioritizes media head/tail metadata frames, and enforces low-disk safety floors (`--min-free-mb`).
- **Three unified modes over one encrypted vault (global deduplication across all three)**:
  1. **Virtual Cloud Drive (`hollow mount`)**: On-demand FSKit/macFUSE/WinFsp/NFS mount for multi-terabyte archives with bounded local SSD cache.
  2. **Native Bidirectional Sync Folder (`hollow sync-dir`)**: Dropbox/Syncthing-style real local directory sync (zero FUSE/WinFsp required) with 3-way reconciliation, OS inode/content rename detection, TOCTOU mid-sync edit guards, case-only rename safety, and Windows locked-file deferral.
  3. **One-Way Encrypted Backup (`hollow backup`)**: Strictly read-only on source (`mirror` or `append-only`), self-contained encrypted point-in-time snapshots (`backups/*.bsnap.enc`), GC blob pinning, and zero-FUSE standalone restore.
- **Serverless multi-device CRDT sync**: Lock-free, end-to-end encrypted per-device journals (`journals/`, `checkpoints/`, `devices/`) over dumb object storage (including Google Drive `changes.list`), using Kleppmann Move-Tree CRDT (cycle-free), causal Edit-Wins deletion/resurrection, per-file multi-value conflict copies (zero conflict storms), Option A concurrent directory auto-merge, and two-phase multi-device safe GC.
- **Snapshots, two-gear GC, & disaster recovery**: Instant read-only `.snapshots/<name>/` views, zero-bandwidth dead-pack GC (Gear 1), zero-decrypt sparse/tiny-pack compaction (Gear 2), and encrypted cloud metadata snapshots for blank-machine recovery.

## Build

Requires Go 1.24+.

```bash
# macOS (zero external dependencies; loopback NFSv3 mount)
go build -o bin/hollow-darwin ./cmd/hollow

# macOS with native FUSE (requires macFUSE 5.5+ FSKit or FUSE-T)
go build -tags cgofuse -o bin/hollow-darwin-fuse ./cmd/hollow

# Linux (pure Go FUSE3, CGO_ENABLED=0)
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o bin/hollow-linux-amd64 ./cmd/hollow

# Windows (pure Go WinFsp via cgofuse, CGO_ENABLED=0)
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -o bin/hollow-windows-amd64.exe ./cmd/hollow

# Or build all default targets into bin/
make build-all
```

## Quick Start

```bash
# 1. Initialize a vault (Google Drive via rclone.conf OAuth, or localdir for local testing)
hollow init --backend gdrive --vault-folder hollow-vault

# 2. Mount the daemon
# macOS / Linux:
hollow mount --compression fast ~/HollowMnt
# Windows (WinFsp drive letter or directory mountpoint):
hollow mount --compression fast H:

# Optional: customize cache path, SSD/RAM caps, staging backpressure, and free-disk floor
hollow mount \
  --cache-dir /path/to/fast-cache \
  --cache-max-mb 51200 \
  --ram-cache-mb 192 \
  --staging-max-mb 4096 \
  --min-free-mb 20480 \
  --tiny-quiescence 60s \
  ~/HollowMnt

# 3. Offload a local directory (faithful full upload + BLAKE3 dedup + pack-by-pack eviction)
hollow offload ~/Projects/old-project
# Preview & optionally drop rebuildable build caches (never reads .gitignore automatically)
hollow offload --policy drop-caches --dry-run --json ~/Projects/old-project
hollow offload --policy ignore-local ~/Projects/active-project

# 4. Inspect & manage (all commands support --json)
hollow status --json
hollow list --json
hollow jobs --json
hollow job cancel --restore <job_id>
hollow flush
hollow pin /offloads/old-project
hollow evict /offloads/old-project
hollow restore ~/Projects/old-project
```

### Serverless Multi-Device Sync (Virtual Drive, Native Sync Folders, & One-Way Backup)

```bash
# On a second machine (macOS / Linux / Windows), join the same vault using the master key:
hollow init --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault

# Mode 1: Synced Virtual Cloud Drive (on-demand streaming, bounded cache)
hollow mount --sync --device-id macbook ~/HollowMnt
hollow mount --sync --device-id winlab H:
hollow sync && hollow devices --json && hollow conflicts --json

# Mode 2: Native Local Directory Bidirectional Sync (zero FUSE/WinFsp needed!)
hollow sync-dir add ~/Notes /notes
hollow sync-dir once                       # one-shot sync
hollow sync-dir run                        # continuous background sync daemon
hollow sync-dir conflicts --json           # or delete conflict copies directly in Finder/Explorer
hollow sync-dir gc                         # multi-device safe GC (respects backup snapshot pins)

# Mode 3: One-Way Encrypted Backup + Point-in-Time Snapshots (never touches source folder)
hollow backup add ~/Photos /backups/photos --policy mirror --snapshot=true
hollow backup add ~/Archives /backups/archives --policy append-only
hollow backup run                          # run registered backups (or --watch --interval 5m)
hollow backup snapshots --json             # list encrypted point-in-time snapshots across all devices
hollow backup restore <snapshot-id> ./restored-photos
```

### Snapshots, GC & Disaster Recovery

```bash
# Read-only snapshots browsable at <mount>/.snapshots/<name>/
hollow snap create before-cleanup
hollow snap list --json
hollow snap delete before-cleanup

# Two-gear GC & fast atomic subtree deletion
hollow gc --dry-run --scan-orphans --min-pack-mb 4
hollow gc --dead-only                       # Gear 1: delete 0%-live packs (0 bytes transferred)
hollow gc --min-live 0.60 --min-pack-mb 4   # Gear 2: compact sparse & tiny packs
hollow rm -r /offloads/proj/node_modules    # Atomic subtree delete (bypasses FUSE IPC)
hollow purge /offloads/old-secret           # Remove from live tree + all snapshots + repack

# Encrypted cloud metadata snapshot & blank-machine recovery
hollow snapshot
hollow recover --data-dir ~/.hollow --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault
```

> **Safety note**: Hollow never reads `.gitignore` automatically so untracked secrets (`.env`, keys, local model weights) are never silently dropped. Use `--policy drop-caches` (with `--dry-run`) or `.hollowignore` explicitly when you want build caches excluded.

## Platform Mount Drivers

| Platform | Driver | Prerequisite | Offload Link |
|---|---|---|---|
| **Linux** | Pure Go FUSE3 (`hanwen/go-fuse/v2`) | `/dev/fuse` | Symlink |
| **macOS (FUSE)** | `cgofuse` → macFUSE 5.5+ (`-o backend=fskit`) or FUSE-T | `brew install --cask macfuse` + enable FSKit extension (no kext) | Symlink |
| **macOS (Zero-dep)** | Loopback NFSv3 (`--mode nfs`) | None | Symlink |
| **Windows** | Pure Go `cgofuse` → WinFsp | `winget install WinFsp.WinFsp` | NTFS Junction (`mklink /J`, no admin needed) |

## Testing

- [Testing Architecture](docs/testing.md) — 3-tier execution gate (`make test-fast`, `make test-gate`, `make test-coverage`, plus live Tier-2 suites for macOS FSKit, Windows WinFsp, and Google Drive).

## License

Released under the [MIT License](LICENSE).
