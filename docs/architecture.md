# Hollow Architecture

Hollow is a local-first, cloud-backed virtual filesystem designed for high-latency, high-concurrency cloud storage (such as Google Drive). It gives archive and media folders a local-SSD-like experience while transparently offloading cold data to the cloud.

## Design Goals

1. **Local-speed metadata & writes**: Every `ls`, `stat`, `rename`, `mkdir`, and file write operates on local disk (SQLite WAL + local staging directory), never blocking on cloud round-trips.
2. **Default local disk, customizable paths**: Metadata, staging, and read cache live on local disk by default (`~/.hollow`), and users can configure custom cache paths and mount points freely.
3. **Eliminate small-file request explosion**: Small files (`<= 4 MiB`) are grouped by parent directory and packed sequentially into `16–64 MiB` immutable encrypted `.hpk` packs.
4. **Adaptive cold reads**:
   - Single random read -> exact `Range` GET of the needed file or 64 KiB frame (no read amplification).
   - Directory browse (2nd cold read in the same pack / concurrent reads) -> single-flight whole-pack prefetch warming all sibling files into local cache.
   - Sequential large-file read -> parallel lookahead prefetch saturating link bandwidth within Drive's ~25 req/s quota.
5. **Immutable history by default**: Packs are write-once. Deleting or modifying files updates metadata only; old blobs stay reachable via snapshots without requiring background compaction.
6. **Direct Drive v3 API**: Stores Drive `fileId` directly in SQLite so cold reads take 1 HTTP/2 request with zero path-resolution hops.

## Unified Storage Model

```text
Inode (file)
  └── Extents: [(file_offset, length) -> blob_hash]
        └── Blob (BLAKE3-256 content-addressed dedup)
              └── (pack_id, pack_offset, enc_len, raw_len, flags)
                    └── Pack (.hpk, 16-64 MiB immutable ciphertext on Drive)
```

### Blob Encryption Modes
- **Framed Raw (`flags = 0`)**: Split into independent 64 KiB XChaCha20-Poly1305 frames keyed by `BLAKE3_Keyed(masterKey, blobHash)` with deterministic per-frame nonce and AAD `(blobHash || frameIndex)`. Enables zero-header random `Range` reads at 64 KiB granularity on large files.
- **Single Zstd (`flags = 1`)**: Zstd-compressed and encrypted as one XChaCha20-Poly1305 message when compression saves >= 5% on small/medium blobs (`<= 4 MiB`).

## File Lifecycle

1. `LOCAL_DIRTY`: Created/modified inside mount or taken over via `hollow offload` (same-volume atomic `rename`, 0 extra space). Never evicted.
2. `CACHED_CLEAN`: Packed, encrypted, uploaded to cloud, and verified. Still cached locally for instant reads; eligible for S3-GDSF eviction (unless `pinned`).
3. `CLOUD_ONLY`: Local cache evicted (`0 B` on local disk). Metadata stays in SQLite; reads transparently hydrate blobs/frames back into `CACHED_CLEAN`.

## Cross-Platform Strategy

- **Core (90%, Pure Go)**: `meta`, `crypto`, `pack`, `cache`, `store`, `vfs`, `control`.
- **Mount Adapters (10%)**:
  - Linux: Pure Go FUSE3 (`hanwen/go-fuse/v2`)
  - macOS: Loopback NFSv3 (zero external dependency out of the box) and FUSE (macFUSE FSKit / FUSE-T)
  - Windows: WinFsp + NTFS Junctions (and optional native `CfApi` later)
