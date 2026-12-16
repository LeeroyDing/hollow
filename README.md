# Hollow

Local-first, cloud-backed virtual filesystem in Go for high-latency, high-concurrency cloud storage (e.g., Google Drive).

## Build

```bash
# macOS (zero external dependencies; built-in loopback NFSv3 mount)
go build -o bin/hollow-darwin ./cmd/hollow

# macOS with native FUSE (requires macFUSE 5.5+ FSKit or FUSE-T installed)
go build -tags cgofuse -o bin/hollow-darwin-fuse ./cmd/hollow

# Linux ARM64 (pure Go FUSE3, CGO_ENABLED=0)
GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o bin/hollow-linux-arm64 ./cmd/hollow

# Windows AMD64 (pure Go WinFsp via cgofuse, CGO_ENABLED=0)
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -o bin/hollow-windows-amd64.exe ./cmd/hollow
```

## Quick Start

```bash
# 1. Initialize vault (Google Drive using existing rclone.conf OAuth, or localdir)
hollow init --backend gdrive --vault-folder hollow-vault

# 2. Mount headless daemon (or install macOS LaunchAgent via 'hollow service install --mount ~/HollowMnt')
hollow mount --compression fast ~/HollowMnt
# Optional: custom fast cache path, SSD S3-GDSF cap, DRAM ring, staging backpressure quota, disk floor, & quiescence
hollow mount --cache-dir /path/to/fast-cache --cache-max-mb 51200 --ram-cache-mb 192 --staging-max-mb 4096 --min-free-mb 20480 --tiny-quiescence 60s ~/HollowMnt

# 3. Zero-copy offload an existing local folder into Hollow (default: faithful full upload + BLAKE3 dedup + auto-evict)
hollow offload ~/Projects/old-project
# Preview & optionally drop rebuildable build caches (never touches .gitignore secrets like .env!)
hollow offload --policy drop-caches --dry-run --json ~/Projects/old-project
hollow offload --policy ignore-local ~/Projects/active-project

# 4. Inspect offloads, live upload jobs, cache, pins, snapshots, GC, and purge (all support --json)
hollow status --json
hollow list --json
hollow jobs --json
hollow job cancel --restore <job_id>
hollow flush
hollow pin /offloads/old-project
hollow evict /offloads/old-project
hollow restore ~/Projects/old-project

# Named read-only snapshots (browsable at <mount>/.snapshots/<name>/)
hollow snap create before-cleanup
hollow snap list --json
hollow snap delete before-cleanup

# Two-gear GC, sparse repack, & tiny-pack compaction (zero-decrypt, directory re-clustering)
hollow gc --dry-run --scan-orphans --min-pack-mb 4
hollow gc --dead-only                  # Gear 1: remove 0%-live packs (0 bytes transfer)
hollow gc --min-live 0.60 --min-pack-mb 4 # Gear 2: repack sparse packs & merge tiny <4 MiB packs
hollow gc --scan-orphans               # Also clean untracked .hpk left by crashes
hollow rm -r /offloads/proj/node_modules # Instant atomic subtree delete (bypasses FUSE IPC)
hollow purge /offloads/old-secret      # Delete from active tree + all snapshots + repack

# Encrypted cloud metadata snapshot & disaster recovery onto a blank machine
hollow snapshot
hollow recover --data-dir ~/.hollow --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault
```

> Note: Hollow **never** reads `.gitignore` automatically (so `.env`, keys, and local weights are never silently lost). Use `--policy drop-caches` (with `--dry-run` preview) or `--policy ignore-local` with `.hollowignore` only when you explicitly want build caches excluded.

## Platform Mount Drivers

| Platform | Driver | Prerequisite | Offload Link |
|---|---|---|---|
| **Linux** | Pure Go FUSE3 (`hanwen/go-fuse/v2`) | `/dev/fuse` | Symlink |
| **macOS (FUSE)** | `cgofuse` → macFUSE 5.5+ (`-o backend=fskit`) or FUSE-T | `brew install --cask macfuse` + enable FSKit extension (no kext) | Symlink |
| **macOS (Zero-dep)** | Loopback NFSv3 (`--mode nfs`) | None | Symlink |
| **Windows** | Pure Go `cgofuse` → WinFsp | `winget install WinFsp.WinFsp` | NTFS Junction (`mklink /J`, no admin needed) |

## Cloud-Latency Cache Engine (`S3-GDSF + GhostBig + SeqBypass`)

Hollow replaces naive LRU with a two-tier cache tuned specifically for high-RTT cloud storage (~1.5 s RTT, ~15 MiB/s down):

- **DRAM Ring Buffer (`--ram-cache-mb`, auto up to 192 MiB)**: sequential video/archive streams (`KindSeqStream`) and 1st-touch `>= 1 MiB` blobs bypass SSD completely (**0 SSD writes**, 83–96% flash wear reduction); unread pack-prefetch neighbors stay in DRAM until actually read; hot small blobs (`<= 256 KiB`) mirror to DRAM for zero-syscall reads.
- **10% Small FIFO (`S`) + Ghost (`G`)**: isolates one-hit scans (large directory greps, backups, 50k tiny-file storms) so they never pollute the hot set, and sustains high hit rates even on >1× over-capacity cyclic scans where LRU/ARC drop to 0%.
- **90% Main GDSF-Aged (`M`)**: Sublinear size-density (`cost / size^0.4`) + capped logarithmic frequency + W-TinyLFU-style Main-turnover aging (decays abandoned projects on working-set phase shifts without touching hot items during scans), with 2× priority for large-file **Head/Tail metadata frames** (first/last 128 KiB).
- **Over-Capacity Protections**: Windowed byte-range pack prefetch & DRAM-budgeted sequential lookahead eliminate read amplification when `packSize > ramCap`; smooth `--staging-max-mb` write backpressure wakes `Packer` urgently without ever deadlocking single giant open files; `--min-free-mb` trims both `Main` and `Small` unpinned pools immediately.
- **Persistent Hotness (`cache_index.json`)**: `S`/`M`/`G` queues and GDSF clock `L` persist across daemon restarts (saved every 60 s and on clean unmount) for 0-GET post-restart warmup.
- **Zero-SQLite FUSE Read Path**: `extCache` serves clean `ReadAt` without SQLite round-trips, FUSE `Open()` notifies S3-GDSF even on OS page-cache hits, and eviction-aware whole-pack re-prefetch recovers cold directory scans in 1–2 HTTP GETs after DRAM pressure.
