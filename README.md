# Hollow

[![CI](https://github.com/wspl/hollow/actions/workflows/ci.yml/badge.svg)](https://github.com/wspl/hollow/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/wspl/hollow)](https://github.com/wspl/hollow/releases/latest)
[![Platforms](https://img.shields.io/badge/platforms-macOS%20%7C%20Linux%20%7C%20Windows-blue)](#platform-mount-drivers)
[![Go](https://img.shields.io/github/go-mod/go-version/wspl/hollow)](go.mod)
[![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0-red.svg)](LICENSE)

Local-first, end-to-end encrypted cloud storage engine in Go for high-latency clouds (e.g. Google Drive) with **zero backend server**.

All devices share **one encrypted vault** with global BLAKE3 deduplication across on-demand cloud drives, native sync folders, and one-way encrypted backups.

## Key Features

- **Always-on E2EE**: XChaCha20-Poly1305 AEAD encrypts all data packs, paths, journals, and snapshots locally.
- **High-RTT pack engine**: Directory-grouped `16–64 MiB` `.hpk` packs eliminate per-file API storms; 64 KiB seekable frames and lazy COW `O_RDWR` keep remote random reads tiny.
- **Local-speed metadata & writes**: SQLite WAL + local staging keep `ls`, `stat`, `rename`, and writes at local disk speed.
- **Zero-copy offload**: Atomically moves folders into staging on the same volume, leaves a symlink/NTFS Junction behind, and frees space pack-by-pack.
- **Server backups & time-travel mounts**: Live SQLite online backup (`sqlite3_backup`), native sparse files + FastCDC, `--snapshot-only` direct mode (`30.8 MiB` peak heap at 100K files), interrupt-safe hooks, and instant read-only `/.backups/<id>/` mounting from any blank machine.
- **Serverless CRDT sync**: Per-device encrypted journals with cycle-free moves, conflict copies, checkpoint journal pruning, and multi-device safe GC.
- **Adaptive cache & zero-decrypt defrag**: DRAM + SSD `S3-GDSF V3` cache, per-directory prefetch locality, zero-bandwidth dead-pack GC (Gear 1), and zero-decrypt sparse/tiny pack defragmentation across Cloud and Backup snapshots (Gear 2).

## Install

```bash
# macOS / Linux
curl -fsSL https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.sh | sh
```

```powershell
# Windows (PowerShell)
irm https://raw.githubusercontent.com/wspl/hollow/main/scripts/install.ps1 | iex
```

Run `hollow update` to self-update (`--check` / `--auto-update` on `mount` and `sync run`). Prebuilt binaries and checksums are on [GitHub Releases](https://github.com/wspl/hollow/releases/latest); to build from source (Go 1.27+), run `make build-all`.

## Quick Start

8 top-level commands (`init`, `mount`, `cloud`, `sync`, `backup`, `status`, `gc`, `service`) over three folder modes:

| Mode | Local Storage | FUSE / WinFsp | Direction | Typical Use |
|---|---|---|---|---|
| **Cloud** (`mount` + `cloud`) | 0 B at rest (bounded cache, `pin`/`evict`) | Yes | Bidirectional (`--sync`) | Cold projects, media archives, freeing SSD |
| **Sync** (`sync`) | Full native folder (offline, native disk speed) | No | Bidirectional (CRDT) | Notes, active workspaces, daily cross-device files |
| **Backup** (`backup`) | Native folder, strictly read-only | No | One-way + snapshots | Photo libraries, `mirror` or `append-only` archives |

### Initialize or Join a Vault

```bash
hollow init --backend gdrive --vault-folder hollow-vault                        # first machine
hollow init --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault  # join from another machine
```

### Cloud Mode (Virtual Drive & Offload)

```bash
hollow mount --sync --device-id macbook --compression fast --auto-compact-tiny ~/HollowMnt  # macOS / Linux (use H: on Windows)
hollow cloud offload ~/Projects/old-project                                     # zero-copy offload (--policy drop-caches --dry-run)
hollow cloud list --json && hollow cloud jobs --json
hollow cloud pin /offloads/old-project && hollow cloud evict /offloads/old-project
hollow cloud restore ~/Projects/old-project                                     # hydrate back to local directory
hollow cloud snap create before-cleanup                                         # browse at <mount>/.snapshots/<name>/
hollow cloud rm -r /offloads/proj/node_modules                                  # atomic subtree delete (bypasses FUSE)
hollow cloud purge /offloads/old-secret                                         # scrub from live tree + snapshots + packs
hollow cloud db backup                                                          # encrypted incremental metadata delta (--full for base; recover: cloud db recover)
```

### Sync Mode (Native Folder, No FUSE)

```bash
hollow sync add ~/Notes /notes
hollow sync now                                                                 # one-shot (--vfs to sync mounted drive)
hollow sync run                                                                 # continuous background sync
hollow sync conflicts --json && hollow sync resolve /notes/file.conflict...
hollow sync devices --json
```

### Backup Mode (One-Way Read-Only + Snapshots)

```bash
hollow backup add ~/Photos /backups/photos --policy mirror --snapshot=true      # or --policy append-only
hollow backup add /srv/blobs /backups/blobs --snapshot-only --pre-hook "./freeze.sh" --post-hook "./thaw.sh"  # low-RAM direct mode for 1M+ files
hollow backup run                                                               # or --watch --interval 5m
hollow backup snapshots --json
sqlite3 ~/HollowMnt/.backups/<snapshot-id>/app.sqlite "SELECT COUNT(*) FROM events;"  # query historical backups live with 0 restore
hollow backup restore <snapshot-id> ./restored-photos
hollow backup delete <snapshot-id>
```

### Status & GC

```bash
hollow status --json
hollow gc --dry-run --scan-orphans --min-pack-mb 4
hollow gc --dead-only                                                           # Gear 1: delete 0%-live packs (0 bytes transferred)
hollow gc --min-live 0.60 --min-pack-mb 4                                       # Gear 2: zero-decrypt defrag (Cloud & Backup)
```

> Hollow never reads `.gitignore` automatically so untracked secrets (`.env`, keys) are never silently dropped; use `.hollowignore`, `--ignore-defaults`, or `--policy drop-caches` explicitly.

## Benchmarks & Comparison

### Feature Comparison

| Dimension | **Hollow** | **rclone (+ crypt)** | **JuiceFS** | **Syncthing** | **Restic** |
|---|---|---|---|---|---|
| On-demand virtual drive | FSKit / FUSE3 / WinFsp / NFS | FUSE / WinFsp | FUSE | No | Read-only |
| Native bidirectional sync | Yes (`sync`) | Experimental (`bisync`) | No | Yes | No |
| One-way backup + snapshots | Yes (`backup`) | Manual scripts | Snapshots | Send-only | Yes |
| Small-file packing | `16–64 MiB` `.hpk` | No (1 object/file) | 4 MiB chunks | P2P | Packs |
| Always-on E2EE + dedup | Yes | E2EE only (`crypt`) | Optional | TLS only | Yes |
| External metadata server | None | None | Redis / SQL / TiKV | None | None |
| Zero-copy folder offload | Yes | No | No | No | No |
| Live SQLite online backup | Auto (`sqlite3_backup`) | No (corrupt risk) | No | No | Manual scripts |
| Sparse disk images + CDC | Yes (sparse restore) | No (dense) | Fixed 4 MiB | Blocks only | CDC (dense restore) |
| Mountable encrypted backup snapshots | `/.backups/<id>/` (any machine) | No | Local only | No | `restic mount` (RO) |

### Workloads That Usually Break Cloud Drives

All 4 tools run offline on **Linux FUSE3** with client-side E2EE against the same local harsh-cloud emulator (`scripts/harshcloud`: **800 ms RTT, 25 req/s quota, 100 Mbps bandwidth**) and identical high-entropy datasets:

| Workload | **Hollow** | **JuiceFS** | **rclone + crypt** | **Restic** |
|---|---:|---:|---:|---:|
| 64 MiB Parquet 1-col / 1-RG query (`duckdb`) | 2.47 s / **327 KiB** | 3.51 s / 28.0 MiB | 5.61 s / 20.7 MiB | **1.65 s** / 2.27 MiB |
| 60 MiB MP4 (`moov` at EOF): `ffprobe` + `ffmpeg -ss 30` | 3.35 s / **1.85 MiB** | 4.70 s / 20.7 MiB | 6.15 s / 66.8 MiB | **2.56 s** / 3.04 MiB |
| Direct `sqlite3` `SELECT` on 64 MiB cloud DB | 2.43 s / **192 KiB** | 3.37 s / 20.0 MiB | 3.94 s / 47.0 MiB | **1.63 s** / 896 KiB |
| Extract 1 file from 64 MiB cloud ZIP | 2.44 s / **1.38 MiB** | **1.71 s** / 8.13 MiB | 5.50 s / 39.5 MiB | 2.44 s / 3.84 MiB |
| 128 MiB sparse image (4 MiB data) + 8×4 KiB delta | 4.01 / 1.07 MiB *(sparse restore)* | 4.00 MiB / **34 KiB** *(dense)* | 132 / 128 MiB *(dense)* | 4.00 / 3.76 MiB *(dense)* |
| Live 32 MiB WAL SQLite DB + 20 KiB WAL append | **441 KiB** *(online `ok`)* | 32.2 MiB *(raw copy)* | 32.2 MiB *(raw copy)* | 33 KiB *(corrupt live)* |
| Blank-machine RO `sqlite3` on WAL backup | **2.44 s / 344 KiB** | `disk I/O error` | — | Unsafe *(corrupt / drops WAL)* |
| 100K-file backup + 10-file incr *(peak RSS)* | 26.2 / **8.6 s** (**228 / 36 MiB**) | Stalls (`39/100K` in 30 s) | Stalls (`288/100K` in 30 s) | **21.2** / 11.8 s (358 / 140 MiB) |
| 60-round churn (keep 7) + GC / defrag *(40 MiB live)* | **42.5 s** / **40.1 MiB** (**2 packs**) | No pack defrag (1,400 objs) | — | 49.9 s / **40.1 MiB** (4 packs) |

*Sparse restore checks actual allocated blocks on restore (`4.0 MiB` on Hollow vs `128.0 MiB` dense on JuiceFS/rclone/Restic; JuiceFS delta used in-place FUSE writes). Live WAL SQLite consistency was tested under a concurrent writer + `wal_checkpoint(PASSIVE)`: Hollow passed `PRAGMA integrity_check = ok` via online `sqlite3_backup` and normalized WAL headers for read-only `/.backups/` queries, whereas Restic's raw backup hit B-tree corruption and `?immutable=1` dropped uncommitted WAL rows. JuiceFS requires an external metadata DB and failed RO WAL queries with `disk I/O error`; rclone has no snapshots or pack defrag.*

### Deterministic Harsh-Cloud Benchmark

All 4 tools run offline on **Linux FUSE3** with client-side E2EE enabled against the same local harsh-cloud emulator (`scripts/harshcloud`: **800 ms RTT, 25 req/s quota, 100 Mbps bandwidth**) and incompressible random data (`200 x 64 KiB` in 2 dirs + `2 x 64 MiB`). Reproduce with `scripts/bench_harsh_cloud_linux.sh` (or `scripts/bench_harsh_cloud.sh` on macOS FSKit).

| Workload (Cold Cache) | **Hollow** | **JuiceFS** | **rclone + crypt** | **Restic** |
|---|---:|---:|---:|---:|
| Upload 200 x 64 KiB | **5.61 s** | 10.56 s | 24.28 s | 12.02 s |
| Cold `ls -la` (200 files) | **0.01 s** | **0.01 s** | 2.50 s | 0.95 s |
| Cold serial read (30 thumbnails) | **1.90 s** | 24.22 s | 24.21 s | 24.20 s |
| Cold 16-way concurrent (100 thumbnails) | **1.10 s** | 5.68 s | 7.27 s | 16.10 s |
| Cold 4 KiB random read (32 ops @ 16-way) | **1.62 s** | 7.62 s | 12.42 s | 10.85 s |
| Random-read wire traffic (32 x 4 KiB) | **1.9 MiB** | 84.0 MiB | 100.1 MiB | 53.3 MiB |
| Cold sequential read (64 MiB) | 8.7 MB/s | **9.1 MB/s** | 7.5 MB/s | 1.7 MB/s |
| Warm re-read (30 thumbnails) | **0.005 s** | 0.006 s | 0.042 s | 25.03 s |
| Foreground `rm -rf` (100 files) | **0.02 s** | **0.02 s** | 80.54 s | — |

*Restic mount is read-only (`rm -rf` not applicable). JuiceFS used SQLite local metadata + S3 + RSA E2EE; rclone used S3 + crypt + `--vfs-cache-mode full --use-server-modtime`; Restic used REST Server v2.*

### Cache Policy Benchmark

5 eviction policies evaluated across 12 cloud-desktop workloads (`Hit Rate / SSD Write Amp`, where Write Amp = `SSD bytes written / cache capacity`, lower is better):

| Workload (Cache Cap) | Plain LRU | ZFS ARC | S3-FIFO | Pure GDSF | **Hollow S3-GDSF V3** |
|---|---:|---:|---:|---:|---:|
| Desktop + 6 GB movie + grep (512 MiB) | 0.0% / 13.3 | 100.0% / 12.8 | 100.0% / 12.8 | 94.9% / 12.9 | **100.0% / 0.8** |
| Over-cap cyclic loop (256 MiB) | 0.0% / 7.8 | 0.0% / 7.8 | 53.7% / 4.7 | 19.5% / 6.5 | **59.8% / 4.5** |
| 50k tiny-file grep storm (256 MiB) | 0.0% / 3.8 | 100.0% / 3.4 | 100.0% / 3.4 | 0.0% / 3.8 | **100.0% / 3.4** |
| Phase shift 16 KiB -> 256 KiB (64 MiB) | 100.0% / 1.4 | 100.0% / 2.0 | 100.0% / 2.0 | 0.0% / 18.3 | **100.0% / 2.7** |
| Video edit scrub + export (32 MiB) | 19.3% / 90.6 | 98.6% / 82.4 | 99.3% / 82.2 | 99.0% / 81.7 | **100.0% / 6.4** |
| Cargo / Node build storm (32 MiB) | 34.2% / 19.5 | 85.8% / 16.9 | 90.1% / 16.7 | 73.8% / 20.6 | **93.6% / 16.6** |
| **12-Workload Avg Hit Rate** | 44.5% | 81.5% | 86.1% | 53.0% | **86.9%** |
| **12-Workload Total SSD Write Amp** | 323.3 | 306.6 | 306.0 | 356.1 | **60.9** |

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
| **macOS (FUSE)** | `cgofuse` -> macFUSE 5.5+ (FSKit) / FUSE-T | `brew install --cask macfuse` | Symlink |
| **macOS (Zero-dep)** | Loopback NFSv3 (`--mode nfs`) | None | Symlink |
| **Windows** | Pure Go `cgofuse` -> WinFsp | `winget install WinFsp.WinFsp` | NTFS Junction (no admin) |

## Testing & License

- [Testing Architecture](docs/testing.md) — 3-tier gate (`make test-fast`, `make test-gate`, `make test-coverage`, plus live FSKit, WinFsp, and Google Drive suites).
- Released under the [MIT + NO CLAUDE License (MITNC-1.0)](LICENSE) (`LicenseRef-MITNC-1.0`).
