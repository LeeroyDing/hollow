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

# 2. Mount anywhere (auto selects FUSE on Linux/Windows/macOS-cgofuse, NFSv3 fallback on macOS)
hollow mount ~/HollowMnt
# Optional: custom fast cache path & disk floor
hollow mount --cache-dir /path/to/fast-cache --cache-max-mb 51200 --min-free-mb 20480 ~/HollowMnt

# 3. Zero-copy offload an existing local folder into Hollow
hollow offload ~/Projects/some-project/.metahuman/hair2

# 4. Manage cache, pins, snapshots, GC, and purge
hollow status
hollow flush
hollow pin /offloads/hair2
hollow evict /offloads/hair2
hollow restore ~/Projects/some-project/.metahuman/hair2

# Named read-only snapshots (browsable at <mount>/.snapshots/<name>/)
hollow snap create before-cleanup
hollow snap list
hollow snap delete before-cleanup

# Two-gear GC & zero-decrypt pack defragmentation
hollow gc --dry-run --scan-orphans
hollow gc --dead-only              # Gear 1: remove 0%-live packs (0 bytes transfer)
hollow gc --min-live 0.60          # Gear 2: zero-decrypt repack of sparse packs
hollow gc --scan-orphans           # Also clean untracked .hpk left by crashes
hollow purge /offloads/old-secret  # Delete from active tree + all snapshots + repack

# Encrypted cloud metadata snapshot & disaster recovery onto a blank machine
hollow snapshot
hollow recover --data-dir ~/.hollow --master-key <64-hex-key> --backend gdrive --vault-folder hollow-vault
```

> Tip: Add a `.hollowignore` file (`.gitignore`-style; defaults exclude `node_modules/`, `target/`, `DerivedData/`, `Intermediate/`, `.gradle/`, etc.) so build caches stay `LOCAL_ONLY` during `hollow offload` without wasting cloud uplink.

## Platform Mount Drivers

| Platform | Driver | Prerequisite | Offload Link |
|---|---|---|---|
| **Linux** | Pure Go FUSE3 (`hanwen/go-fuse/v2`) | `/dev/fuse` | Symlink |
| **macOS (FUSE)** | `cgofuse` → macFUSE 5.5+ (`-o backend=fskit`) or FUSE-T | `brew install --cask macfuse` + enable FSKit extension (no kext) | Symlink |
| **macOS (Zero-dep)** | Loopback NFSv3 (`--mode nfs`) | None | Symlink |
| **Windows** | Pure Go `cgofuse` → WinFsp | `winget install WinFsp.WinFsp` | NTFS Junction (`mklink /J`, no admin needed) |
