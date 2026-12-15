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
# Optional: custom fast cache path, disk floor, & two-tier anti-fragmentation quiescence
hollow mount --cache-dir /path/to/fast-cache --cache-max-mb 51200 --min-free-mb 20480 --tiny-quiescence 60s ~/HollowMnt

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
