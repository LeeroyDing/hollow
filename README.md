# Hollow

Hollow is a local-first, end-to-end encrypted cloud storage engine written in Go, built for high-latency, high-concurrency cloud storage (such as Google Drive) with **zero backend server**.

All of your machines share **one encrypted cloud vault** with global deduplication. On each device, you choose how any vault path lives locally using one of three folder modes: **Cloud** (on-demand, saves SSD space), **Sync** (full native local folder), or **Backup** (one-way read-only snapshots).

## Three Folder Modes

| Mode | Local Storage | Needs FUSE / WinFsp? | Direction | Best For |
|---|---|---|---|---|
| **Cloud** (`mount` + `cloud`) | **0 B at rest** (on-demand streaming with bounded SSD cache, `pin`/`evict`) | Yes | Bidirectional (with `--sync`) | Cold projects, media archives, freeing SSD space |
| **Sync** (`sync`) | **Full native folder** (real APFS / NTFS / ext4 files; works offline at full disk speed) | **No** | **Bidirectional** (CRDT + conflict copies) | Notes, active workspaces, cross-device daily files |
| **Backup** (`backup`) | **Native folder, strictly read-only** (Hollow never modifies or deletes source files) | **No** | **One-way** (local -> cloud + snapshots) | Photo libraries, archival protection (`mirror` or `append-only`) |

Because all three modes share the same encrypted vault:
- The **same** vault path can be a full local **Sync** folder on a desktop with a 2 TB SSD and an on-demand **Cloud** folder on a 256 GB laptop.
- Files backed up via **Backup** are immediately browsable on demand inside any mounted **Cloud** drive, or restorable standalone to a blank machine.
- Identical chunks across Cloud, Sync, and Backup folders are deduplicated globally before upload.

## Key Features

- **Always-on client-side encryption**: Every data pack, directory tree, sync journal, heartbeat, and backup snapshot is encrypted locally with XChaCha20-Poly1305 AEAD before leaving the device. Cloud storage never sees plaintext file contents, filenames, or folder structure.
- **Built for high-RTT clouds**: Bundles small files by directory into immutable `16–64 MiB` `.hpk` packs (eliminating per-file API overhead on high-latency clouds), with adaptive single-range reads, whole-pack directory warming, and 64 KiB seekable frames for random reads inside large files.
- **Local-speed metadata & writes**: `ls`, `stat`, `rename`, `mkdir`, and writes execute locally on SQLite WAL + staging without blocking on cloud round-trips.
- **Zero-copy folder offload**: `hollow cloud offload <dir>` atomically moves an existing folder into staging on the same volume (zero extra disk space), leaves a symlink (macOS/Linux) or NTFS Junction (Windows, no admin needed) at the original path, and frees space pack-by-pack as uploads commit.
- **Serverless multi-device CRDT sync**: Lock-free per-device encrypted journals (plus Google Drive `changes.list` incremental polling) with cycle-free directory moves, edit-wins deletion/resurrection, automatic concurrent directory merge, per-file conflict copies (delete the conflict copy in Finder/Explorer to resolve), and two-phase multi-device safe GC.
- **Cloud-tuned caching & two-gear GC**: Two-tier DRAM + SSD cache (`S3-GDSF V3`: S3-FIFO admission + GDSF cost-aware main queue + GhostBig scan immunity + SeqBypass DRAM ring) with low-disk safety floors (`--min-free-mb`), zero-bandwidth dead-pack GC (Gear 1), and zero-decrypt sparse/tiny-pack compaction (Gear 2).

## Build

Requires Go 1.24+.

```bash
# macOS (zero external dependencies; loopback NFSv3 mount + sync + backup)
go build -o bin/hollow-darwin ./cmd/hollow

# macOS with native FUSE (requires macFUSE 5.5+ FSKit or FUSE-T)
go build -tags cgofuse -o bin/hollow-darwin-fuse ./cmd/hollow

# Linux (pure Go FUSE3, CGO_ENABLED=0)
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o bin/hollow-linux-amd64 ./cmd/hollow

# Windows (pure Go WinFsp via cgofuse, CGO_ENABLED=0)
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -tags cgofuse -o bin/hollow-windows-amd64.exe ./cmd/hollow

# Or build all targets into bin/
make build-all
```

## Quick Start

Hollow exposes 8 top-level commands organized around the three folder modes: `init`, `mount`, `cloud`, `sync`, `backup`, `status`, `gc`, and `service`.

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
hollow cloud offload ~/Projects/old-project
hollow cloud offload --policy drop-caches --dry-run --json ~/Projects/old-project

# Manage offloads, cache, & restore back to a real local directory
hollow status --json && hollow cloud list --json && hollow cloud jobs --json
hollow cloud pin /offloads/old-project
hollow cloud evict /offloads/old-project
hollow cloud restore ~/Projects/old-project
```

### Mode 2: Sync Folders (Native Bidirectional Sync, No FUSE Required)

```bash
hollow sync add ~/Notes /notes
hollow sync add ~/Work /work --ignore-defaults
hollow sync now                            # one-shot bidirectional sync (--vfs to sync mounted drive)
hollow sync run                            # continuous background sync daemon
hollow sync conflicts --json               # resolve via CLI or delete conflict copy in Finder/Explorer
hollow sync resolve /notes/file.conflict...
hollow sync devices --json
```

### Mode 3: Backup Folders (One-Way Encrypted Backup & Snapshots)

```bash
hollow backup add ~/Photos /backups/photos --policy mirror --snapshot=true
hollow backup add ~/Archives /backups/archives --policy append-only
hollow backup run                          # run all registered backups (or --watch --interval 5m)
hollow backup snapshots --json             # list encrypted snapshots across all devices
hollow backup restore <snapshot-id> ./restored-photos
hollow backup delete <snapshot-id>
```

### Snapshots, GC & Disaster Recovery

```bash
# Instant read-only VFS snapshots browsable at <mount>/.snapshots/<name>/
hollow cloud snap create before-cleanup
hollow cloud snap list --json
hollow cloud snap delete before-cleanup

# Unified two-gear GC (auto-detects Cloud daemon vs Sync/Backup vault; respects backup snapshot pins)
hollow gc --dry-run --scan-orphans --min-pack-mb 4
hollow gc --dead-only                       # Gear 1: delete 0%-live packs (0 bytes transferred)
hollow gc --min-live 0.60 --min-pack-mb 4   # Gear 2: compact sparse & tiny packs

# Fast atomic subtree deletion & permanent scrub
hollow cloud rm -r /offloads/proj/node_modules   # Atomic subtree delete (bypasses FUSE IPC)
hollow cloud purge /offloads/old-secret          # Remove from live tree + snapshots + repack

# Encrypted metadata backup & blank-machine recovery
hollow cloud db backup
hollow cloud db recover --data-dir ~/.hollow --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault
```

> **Safety note**: Hollow never reads `.gitignore` automatically so untracked secrets (`.env`, keys, local weights) are never silently dropped. Use `--policy drop-caches` (with `--dry-run`), `--ignore-defaults`, or `.hollowignore` explicitly.

## Comparison with Similar Tools

### Feature & Architecture Comparison

| Dimension | **Hollow** | **rclone mount (+ crypt)** | **JuiceFS** | **Syncthing** | **Restic** |
|---|---|---|---|---|---|
| **On-demand virtual drive** | Yes (FSKit / FUSE3 / WinFsp / NFS) | Yes (FUSE / WinFsp) | Yes (FUSE) | No | Read-only mount only |
| **Native bidirectional sync folder** | Yes (`sync`, no FUSE) | Experimental (`bisync`) | No | **Yes (core focus)** | No |
| **One-way backup + snapshots** | Yes (`backup`, `mirror` / `append-only`) | Sync/copy scripts | Snapshots | Send-only folder | **Yes (core focus)** |
| **Small-file packing on high-RTT clouds** | **Yes (`16–64 MiB` `.hpk` packs)** | No (1 API call per file) | 4 MiB chunks (per-file meta) | P2P LAN/WAN | Yes (packs) |
| **End-to-end encryption + global dedup** | **Yes (always on, BLAKE3 + XChaCha20)** | Optional (`crypt`, no dedup) | Optional (dedup on chunks) | In-transit TLS only | **Yes** |
| **Backend server required** | **None (dumb cloud storage)** | **None** | Yes (Redis / SQL / TiKV) | **None (P2P)** | **None** |
| **Zero-copy in-place folder offload** | **Yes** (`cloud offload` + pack-by-pack evict) | No | No | No | No |
| **Where alternatives shine** | Unified Cloud + Sync + Backup over high-RTT clouds | 70+ backends; 1:1 readable cloud files without crypt | Distributed multi-node POSIX clusters | Direct P2P LAN sync with zero cloud cost | Mature ecosystem & 30+ backup backends |

### Deterministic Harsh-Cloud Benchmark (Hollow vs `rclone mount + crypt`)

Live cloud servers fluctuate wildly with ISP routing, proxy hops, and time-of-day throttling. To keep comparisons reproducible and apples-to-apples, both **Hollow** and **`rclone mount + crypt`** (both end-to-end encrypted, mounted via macOS FSKit with cold local caches) are benchmarked offline against the **exact same local harsh-cloud emulator** (`scripts/harshcloud`) configured to mirror a slow, rate-limited consumer cloud: **800 ms RTT per request, 25 req/s quota, 100 Mbps (12.5 MB/s) shared bandwidth**, using incompressible random data (`200 x 64 KiB` thumbnails across 2 directories + `2 x 64 MiB` large files). Reproduce locally with `./scripts/bench_harsh_cloud.sh`.

| Workload (Cold Cache, 800 ms RTT / 25 RPS / 100 Mbps) | **Hollow (E2EE, FSKit)** | **rclone mount + crypt (E2EE, FSKit)** | Speedup |
|---|---:|---:|---|
| **Upload 200 x 64 KiB** (2 dirs) | **8.39 s** *(local 1.31 s, 8 reqs)* | 37.04 s *(604 reqs)* | **4.4x faster** *(75x fewer reqs)* |
| **Cold `ls -la`** (200 files) | **0.12 s** *(0 reqs)* | 1.75 s *(2 reqs)* | **14.6x faster** |
| **Cold serial read**: 30 thumbnails | **1.94 s** *(2 GETs, 6.3 MiB)* | 24.15 s *(30 GETs, 1.9 MiB)* | **12.4x faster** |
| **Cold 16-way concurrent**: 100 thumbnails | **1.13 s** *(2 GETs, 6.3 MiB)* | 5.68 s *(100 GETs, 6.3 MiB)* | **5.0x faster** |
| **Cold 4 KiB random read** (32 ops @ 16-way) | **4.04 s** *(39 GETs, 3.0 MiB)* | 17.64 s *(93 GETs, 164.0 MiB)* | **4.4x faster** *(55x less wire)* |
| **Cold sequential read** (64 MiB) | **7.88 s** *(8.1 MB/s, 7 GETs)* | 8.95 s *(7.2 MB/s, 38 GETs)* | **1.1x faster** *(5.4x fewer GETs)* |
| **Warm re-read**: 30 thumbnails (cached) | **0.033 s** *(0 reqs)* | 0.036 s *(0 reqs)* | **1.1x faster** |
| **Foreground `rm -rf`** (100 files) | **0.13 s** *(0 reqs)* | 82.08 s *(102 reqs)* | **617.1x faster** |

**Why the gap?** On an 800 ms RTT cloud, 1-object-per-file tools pay a full round-trip (and API quota slot) for every small file created, read, or deleted. Hollow's directory-grouped `.hpk` packs warm 100 cold thumbnails in **2 GETs (`1.13 s`)** instead of 100 GETs (`5.68 s`), 64 KiB seekable frames avoid full-chunk read amplification on random 4 KiB reads (**3.0 MiB** wire traffic vs **164.0 MiB**), whole-pack pipelined prefetch streams sequential files in **7 GETs** instead of 38, and local SQLite WAL metadata makes `ls` and `rm -rf` near-instant.

### Cache Eviction Policy Benchmark (5 Policies x 12 Workloads)

Cloud-backed virtual drives suffer from three failure modes standard OS caches were not designed for: (1) sequential movie/archive streaming flushing hot small files out of SSD cache and burning TBW, (2) over-capacity cyclic loops causing 0% hit thrashing in LRU/ARC, and (3) frequency-only caches (`Pure GDSF`) locking up during phase shifts.

Hollow's two-tier **S3-GDSF V3** (`S3-FIFO` probation + `GDSF` cost-aware main queue + `GhostBig` scan immunity + `SeqBypass` DRAM ring) was evaluated against four classic cache algorithms across **12 synthetic cloud-desktop workloads** measuring **Steady Hit Rate (%)** and **SSD Write Amplification** (`Total SSD Bytes Written / Cache Capacity`, lower = longer SSD lifespan):

| Workload (Cache Cap) | Plain LRU | ZFS ARC | S3-FIFO | Pure GDSF | **Hollow S3-GDSF V3** |
|---|---:|---:|---:|---:|---:|
| Mixed desktop + 6 GB movie + grep (512 MiB) | 0.0% / 13.3x | 100.0% / 12.8x | 100.0% / 12.8x | 94.9% / 12.9x | **100.0% / 0.8x** |
| 1.3x over-cap cyclic loop (256 MiB) | 0.0% / 7.8x | 0.0% / 7.8x | 53.7% / 4.7x | 19.5% / 6.5x | **59.8% / 4.5x** |
| 50k tiny-file grep storm (256 MiB) | 0.0% / 3.8x | 100.0% / 3.4x | 100.0% / 3.4x | 0.0% / 3.8x | **100.0% / 3.4x** |
| Phase shift 16 KiB(x30) -> 256 KiB (64 MiB) | 100.0% / 1.4x | 100.0% / 2.0x | 100.0% / 2.0x | 0.0% / 18.3x | **100.0% / 2.7x** |
| 4-stage continuous drift A->B->C->D (64 MiB) | 100.0% / 3.0x | 100.0% / 3.6x | 95.2% / 6.7x | 52.6% / 22.9x | **99.2% / 5.6x** |
| Video edit scrub 20x + export (32 MiB) | 19.3% / 90.6x | 98.6% / 82.4x | 99.3% / 82.2x | 99.0% / 81.7x | **100.0% / 6.4x** |
| Cargo / Node build storm 4x (32 MiB) | 34.2% / 19.5x | 85.8% / 16.9x | 90.1% / 16.7x | 73.8% / 20.6x | **93.6% / 16.6x** |
| 10x over-cap chaos (16 MiB) | 86.0% / 139.6x | 95.3% / 133.1x | 96.6% / 132.9x | 96.3% / 135.0x | **96.8% / 18.7x** |
| **All-12 Summary** *(Avg Hit / Excl-Unfit / Total WrAmp)* | 44.5% / 48.6% / 323.3x | 81.5% / 88.9% / 306.6x | 86.1% / 94.0% / 306.0x | 53.0% / 57.8% / 356.1x | **86.9% / 94.8% / 60.9x** |

**Key takeaway**: Hollow S3-GDSF V3 achieves the **highest average hit rate across all 12 workloads (`86.9%` overall, `94.8%` excluding the impossible 100%-unfit scan workload)** while cutting **total SSD write amplification by 80.1%** compared to ZFS ARC and S3-FIFO (`60.9x` vs `306.0x`), because sequential streams bypass SSD via the bounded DRAM ring (`SeqBypass`) and one-hit large blobs require a ghost re-hit (`GhostBig`) before consuming SSD space.

## Architecture

```text
     ┌───────────────────────────────┐     ┌───────────────────────────────┐
     │         Virtual Drive         │     │    Local Folders (no FUSE)    │
     │  FSKit / FUSE3 / WinFsp / NFS │     │         sync / backup         │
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
