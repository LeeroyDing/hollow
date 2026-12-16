# Hollow

Hollow is a local-first, end-to-end encrypted cloud storage engine written in Go, built for high-latency, high-concurrency cloud storage (such as Google Drive) with **zero backend server**.

All of your machines share **one encrypted cloud vault** with global deduplication. On each device, you choose how any vault path lives locally using one of three folder modes: **Cloud** (on-demand, saves SSD space), **Sync** (full native local folder), or **Backup** (one-way read-only snapshots).

## Three Folder Modes

| Mode | Local Storage | Needs FUSE / WinFsp? | Direction | Best For |
|---|---|---|---|---|
| **Cloud** (`mount` + `offload`) | **0 B at rest** (on-demand streaming with bounded SSD cache, `pin`/`evict`) | Yes | Bidirectional (with `--sync`) | Cold projects, media archives, freeing SSD space |
| **Sync** (`sync-dir`) | **Full native folder** (real APFS / NTFS / ext4 files; works offline at full disk speed) | **No** | **Bidirectional** (CRDT + conflict copies) | Notes, active workspaces, cross-device daily files |
| **Backup** (`backup`) | **Native folder, strictly read-only** (Hollow never modifies or deletes source files) | **No** | **One-way** (local -> cloud + snapshots) | Photo libraries, archival protection (`mirror` or `append-only`) |

Because all three modes share the same encrypted vault:
- The **same** vault path can be a full local **Sync** folder on a desktop with a 2 TB SSD and an on-demand **Cloud** folder on a 256 GB laptop.
- Files backed up via **Backup** are immediately browsable on demand inside any mounted **Cloud** drive, or restorable standalone to a blank machine.
- Identical chunks across Cloud, Sync, and Backup folders are deduplicated globally before upload.

## Key Features

- **Always-on client-side encryption**: Every data pack, directory tree, sync journal, heartbeat, and backup snapshot is encrypted locally with XChaCha20-Poly1305 AEAD before leaving the device. Cloud storage never sees plaintext file contents, filenames, or folder structure.
- **Built for high-RTT clouds**: Bundles small files by directory into immutable `16–64 MiB` `.hpk` packs (eliminating per-file API overhead on Google Drive), with adaptive single-range reads, whole-pack directory warming, and 64 KiB seekable frames for random reads inside large files.
- **Local-speed metadata & writes**: `ls`, `stat`, `rename`, `mkdir`, and writes execute locally on SQLite WAL + staging without blocking on cloud round-trips.
- **Zero-copy folder offload**: `hollow offload <dir>` atomically moves an existing folder into staging on the same volume (zero extra disk space), leaves a symlink (macOS/Linux) or NTFS Junction (Windows, no admin needed) at the original path, and frees space pack-by-pack as uploads commit.
- **Serverless multi-device CRDT sync**: Lock-free per-device encrypted journals (plus Google Drive `changes.list` incremental polling) with cycle-free directory moves, edit-wins deletion/resurrection, automatic concurrent directory merge, per-file conflict copies (delete the conflict copy in Finder/Explorer to resolve), and two-phase multi-device safe GC.
- **Cloud-tuned caching & two-gear GC**: Two-tier DRAM + SSD cache (`S3-GDSF + GhostBig + SeqBypass`) with low-disk safety floors (`--min-free-mb`), zero-bandwidth dead-pack GC (Gear 1), and zero-decrypt sparse/tiny-pack compaction (Gear 2).

## Build

Requires Go 1.24+.

```bash
# macOS (zero external dependencies; loopback NFSv3 mount + sync-dir + backup)
go build -o bin/hollow-darwin ./cmd/hollow

# macOS with native FUSE (requires macFUSE 5.5+ FSKit or FUSE-T)
go build -tags cgofuse -o bin/hollow-darwin-fuse ./cmd/hollow

# Linux (pure Go FUSE3, CGO_ENABLED=0)
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o bin/hollow-linux-amd64 ./cmd/hollow

# Windows (pure Go WinFsp via cgofuse, CGO_ENABLED=0)
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -o bin/hollow-windows-amd64.exe ./cmd/hollow

# Or build all targets into bin/
make build-all
```

## Quick Start

### 0. Initialize (or Join) a Vault

```bash
# First machine (Google Drive via rclone.conf OAuth, or --backend localdir for local testing)
hollow init --backend gdrive --vault-folder hollow-vault

# Additional machines (macOS / Linux / Windows): join the same vault using the master key
hollow init --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault
```

### Mode 1: Cloud Folders (Virtual Drive & Zero-Copy Offload)

```bash
# Mount the virtual cloud drive (add --sync for multi-device sync)
hollow mount --sync --device-id macbook --compression fast ~/HollowMnt   # macOS / Linux
hollow mount --sync --device-id winlab  --compression fast H:            # Windows (drive or folder)

# Optional cache & safety tuning
hollow mount --cache-dir /path/to/cache --cache-max-mb 51200 --ram-cache-mb 192 --min-free-mb 20480 ~/HollowMnt

# Offload an existing folder into the cloud while keeping its original path usable
hollow offload ~/Projects/old-project
hollow offload --policy drop-caches --dry-run --json ~/Projects/old-project

# Manage cache, jobs, & restore back to a real local directory
hollow status --json && hollow list --json && hollow jobs --json
hollow pin /offloads/old-project
hollow evict /offloads/old-project
hollow restore ~/Projects/old-project
```

### Mode 2: Sync Folders (Native Bidirectional Sync, No FUSE Required)

```bash
hollow sync-dir add ~/Notes /notes
hollow sync-dir add ~/Work /work --ignore-defaults
hollow sync-dir once                       # one-shot sync
hollow sync-dir run                        # continuous background sync daemon
hollow sync-dir conflicts --json           # resolve via CLI or delete conflict copy in Finder/Explorer
hollow sync-dir devices --json
hollow sync-dir gc                         # multi-device safe GC (respects backup snapshot pins)
```

### Mode 3: Backup Folders (One-Way Encrypted Backup & Snapshots)

```bash
hollow backup add ~/Photos /backups/photos --policy mirror --snapshot=true
hollow backup add ~/Archives /backups/archives --policy append-only
hollow backup run                          # run all registered backups (or --watch --interval 5m)
hollow backup snapshots --json             # list encrypted snapshots across all devices
hollow backup restore <snapshot-id> ./restored-photos
hollow backup delete-snapshot <snapshot-id>
```

### Snapshots, GC & Disaster Recovery

```bash
# Instant read-only VFS snapshots browsable at <mount>/.snapshots/<name>/
hollow snap create before-cleanup
hollow snap list --json
hollow snap delete before-cleanup

# Two-gear GC & fast atomic subtree deletion
hollow gc --dry-run --scan-orphans --min-pack-mb 4
hollow gc --dead-only                       # Gear 1: delete 0%-live packs (0 bytes transferred)
hollow gc --min-live 0.60 --min-pack-mb 4   # Gear 2: compact sparse & tiny packs
hollow rm -r /offloads/proj/node_modules    # Atomic subtree delete (bypasses FUSE IPC)
hollow purge /offloads/old-secret           # Remove from live tree + snapshots + repack

# Encrypted metadata backup & blank-machine recovery
hollow snapshot
hollow recover --data-dir ~/.hollow --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault
```

> **Safety note**: Hollow never reads `.gitignore` automatically so untracked secrets (`.env`, keys, local weights) are never silently dropped. Use `--policy drop-caches` (with `--dry-run`), `--ignore-defaults`, or `.hollowignore` explicitly.

## Comparison with Similar Tools

### Feature & Architecture Comparison

| Dimension | **Hollow** | **rclone mount (+ crypt)** | **JuiceFS** | **Syncthing** | **Restic** |
|---|---|---|---|---|---|
| **On-demand virtual drive** | Yes (FSKit / FUSE3 / WinFsp / NFS) | Yes (FUSE / WinFsp) | Yes (FUSE) | No | Read-only mount only |
| **Native bidirectional sync folder** | Yes (`sync-dir`, no FUSE) | Experimental (`bisync`) | No | **Yes (core focus)** | No |
| **One-way backup + snapshots** | Yes (`backup`, `mirror` / `append-only`) | Sync/copy scripts | Snapshots | Send-only folder | **Yes (core focus)** |
| **Small-file packing on high-RTT clouds** | **Yes (`16–64 MiB` `.hpk` packs)** | No (1 API call per file) | 4 MiB chunks (per-file meta) | P2P LAN/WAN | Yes (packs) |
| **End-to-end encryption + global dedup** | **Yes (always on, BLAKE3 + XChaCha20)** | Optional (`crypt`, no dedup) | Optional (dedup on chunks) | In-transit TLS only | **Yes** |
| **Backend server required** | **None (dumb cloud storage)** | **None** | Yes (Redis / SQL / TiKV) | **None (P2P)** | **None** |
| **Zero-copy in-place folder offload** | **Yes** (`offload` + pack-by-pack evict) | No | No | No | No |
| **Where alternatives shine** | Unified Cloud + Sync + Backup over high-RTT clouds | 70+ backends; 1:1 readable cloud files without crypt | Distributed multi-node POSIX clusters | Direct P2P LAN sync with zero cloud cost | Mature ecosystem & 30+ backup backends |

### Cold-Read & Write Benchmarks on Google Drive

Measured head-to-head against the **same Google Drive account and network link**, with an empty local cache (cold mount) on a dataset of **1,000 thumbnail images + one 512 MiB binary file**:

| Workload (Cold Cache, Real Google Drive) | **Hollow (macOS FSKit)** | **Hollow (Linux FUSE3)** | **JuiceFS** | **rclone mount** |
|---|---:|---:|---:|---:|
| Local write throughput (staged locally) | **525 MiB/s** | **2,418 MiB/s** | ~150 MiB/s | ~115 MiB/s |
| Cold `ls -l` (1,000 files) | 1.60 s *(FSKit XPC)* | **0.01 s** *(0.03 s macOS NFS)* | 0.09 s | 4.20 s |
| **Cold serial read: 30 thumbnails** | **4.18 s** *(2 GETs)* | **5.29 s** | 65.33 s | 51.59 s |
| **Cold 32-way concurrent read: 100 thumbnails** | **3.24 s** *(2 GETs)* | **3.17 s** | 9.34 s | 15.32 s |
| **Cold 4 KiB random read: 65 ops @ 32-way** | **5.74 s** *(11.3/s)* | **4.33 s** *(15.0/s)* | 10.15 s | 23.09 s |
| Total downloaded for 80 cold 4 KiB random reads | **5.2 MiB** | **5.2 MiB** | ~250 MiB | ~10 MiB |
| **Cold sequential read: 512 MiB** | **14.2 MB/s** *(17.4 MB/s NFS)* | **14.0 MB/s** | 9.4 MB/s | 8.3 MB/s |

**Why the gap on Google Drive?** Google Drive enforces a ~25 req/s account quota with ~1–1.5 s per-request RTT. Tools that store 1 cloud object per file hit that wall immediately when browsing thumbnails or small-file trees (`51.6 s` for 30 cold thumbnails in `rclone mount`). Hollow's directory-grouped `.hpk` packs warm dozens of sibling thumbnails in **2 range GETs (`4.18 s`, ~12x faster)**, while 64 KiB seekable encryption frames avoid read amplification on random 4 KiB reads inside large files (`5.2 MiB` downloaded vs ~250 MiB in JuiceFS).

## Architecture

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

## Platform Mount Drivers

| Platform | Driver | Prerequisite | Offload Link |
|---|---|---|---|
| **Linux** | Pure Go FUSE3 (`hanwen/go-fuse/v2`) | `/dev/fuse` | Symlink |
| **macOS (FUSE)** | `cgofuse` -> macFUSE 5.5+ (`-o backend=fskit`) or FUSE-T | `brew install --cask macfuse` + enable FSKit extension (no kext) | Symlink |
| **macOS (Zero-dep)** | Loopback NFSv3 (`--mode nfs`) | None | Symlink |
| **Windows** | Pure Go `cgofuse` -> WinFsp | `winget install WinFsp.WinFsp` | NTFS Junction (`mklink /J`, no admin needed) |

## Testing

- [Testing Architecture](docs/testing.md) — 3-tier execution gate (`make test-fast`, `make test-gate`, `make test-coverage`, plus live Tier-2 suites for macOS FSKit, Windows WinFsp, and Google Drive).

## License

Released under the [MIT License](LICENSE).
