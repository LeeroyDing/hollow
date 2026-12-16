#!/usr/bin/env bash
# Tier-2 Live Google Drive + macOS FSKit End-to-End Integration Torture
# Exercises real Google Drive OAuth/HTTP/chunked-upload/Range-GET/GC through macOS FSKit:
#   G1: 8-way concurrent writers (small compressible + incompressible + >1 MiB multi-chunk files) -> flush to Drive
#   G2: Evict("/") + 16-way cold thundering herd reads from real Google Drive -> 100% SHA-256 bit-exact
#   G3: 50% unlink + overwrites -> flush -> live GC repack (--min-live 0.60 --permanent) on real Drive
#   G4: Unmount + Cold Remount with fresh empty cache -> 100% SHA-256 bit-exact verification
# Always unmounts, stops daemon, and purges the temporary Drive vault folder on both success and failure.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOLLOW_BIN="${HOLLOW_BIN:-$ROOT_DIR/bin/hollow-darwin-fuse}"
RCLONE_CONF="${RCLONE_CONF:-$HOME/.config/rclone/rclone.conf}"
RCLONE_SECTION="${RCLONE_SECTION:-gdrive}"
GDRIVE_VAULT_FOLDER="${GDRIVE_VAULT_FOLDER:-jfs-bench/hollow-live-$(date +%Y%m%d-%H%M%S)-$$}"
if [ -z "${HTTPS_PROXY+x}" ]; then
  export HTTPS_PROXY="http://127.0.0.1:6152"
fi

TMP_BASE="/tmp"
if [ -d "/private/tmp" ]; then
  TMP_BASE="/private/tmp"
fi
WORK="$TMP_BASE/hgdrive-$$"
DATA_DIR="$WORK/data"
CACHE_HOT="$WORK/cache_hot"
CACHE_COLD="$WORK/cache_cold"
MNT="$WORK/mnt"
LOG_FILE="$WORK/daemon.log"
PID_FILE="$WORK/daemon.pid"
VAULT_FLAG="$WORK/vault_created"

stop_mount() {
  if mount | grep -Fq " on $MNT "; then
    umount "$MNT" 2>/dev/null || diskutil unmount force "$MNT" >/dev/null 2>&1 || true
  fi
  if [ -f "$PID_FILE" ]; then
    local dpid
    dpid="$(cat "$PID_FILE" 2>/dev/null || true)"
    if [ -n "$dpid" ] && kill -0 "$dpid" 2>/dev/null; then
      kill -TERM "$dpid" 2>/dev/null || true
      for _ in $(seq 1 40); do
        kill -0 "$dpid" 2>/dev/null || break
        sleep 0.1
      done
      kill -9 "$dpid" 2>/dev/null || true
    fi
    rm -f "$PID_FILE"
  fi
}

cleanup_all() {
  stop_mount
  if [ -f "$VAULT_FLAG" ]; then
    if command -v rclone >/dev/null 2>&1; then
      echo "[CLEANUP] Purging temporary Drive folder $RCLONE_SECTION:$GDRIVE_VAULT_FOLDER..."
      rclone --config "$RCLONE_CONF" purge "$RCLONE_SECTION:$GDRIVE_VAULT_FOLDER" >/dev/null 2>&1 || \
        echo "[WARN] Failed to purge $RCLONE_SECTION:$GDRIVE_VAULT_FOLDER — please delete manually." >&2
    else
      echo "[WARN] rclone not in PATH; please delete temporary Drive folder: $GDRIVE_VAULT_FOLDER" >&2
    fi
  fi
  rm -rf "$WORK"
}

trap 'cleanup_all; exit 130' INT TERM

start_mount() {
  local cdir="$1"
  local label="$2"
  mkdir -p "$cdir" "$MNT"
  "$HOLLOW_BIN" mount \
    --data-dir "$DATA_DIR" \
    --cache-dir "$cdir" \
    --mode fuse \
    --fuse-backend fskit \
    --volname "HollowGDriveTest" \
    --cache-max-mb 4 \
    --ram-cache-mb 2 \
    --staging-max-mb 8 \
    --min-free-mb 0 \
    --pack-size-mb 4 \
    --chunk-size-mb 1 \
    --max-uploads 4 \
    --quiescence 1s \
    --tiny-quiescence 1s \
    --auto-gc 0s \
    --auto-snapshot=false \
    "$MNT" >"$LOG_FILE" 2>&1 &
  local dpid=$!
  echo "$dpid" > "$PID_FILE"

  local ready=0
  for _ in $(seq 1 150); do
    if ! kill -0 "$dpid" 2>/dev/null; then
      echo "[FAIL] hollow daemon exited early during $label mount:" >&2
      cat "$LOG_FILE" >&2
      return 1
    fi
    if [ -S "$DATA_DIR/hollow.sock" ] && mount | grep -Fq " on $MNT "; then
      ready=1
      break
    fi
    sleep 0.1
  done
  if [ "$ready" -ne 1 ]; then
    echo "[FAIL] timed out waiting for FSKit+GDrive mount ($label):" >&2
    cat "$LOG_FILE" >&2
    return 1
  fi
  echo "[OK] FSKit+GDrive mounted ($label) at $MNT -> $GDRIVE_VAULT_FOLDER"
}

run_suite() {
  if [ ! -f "$RCLONE_CONF" ]; then
    echo "[SKIP/FAIL] rclone.conf not found at $RCLONE_CONF (set RCLONE_CONF to override)" >&2
    return 1
  fi
  if [ ! -x "$HOLLOW_BIN" ]; then
    echo "[BUILD] Building $HOLLOW_BIN..."
    (cd "$ROOT_DIR" && go build -tags cgofuse -o "$HOLLOW_BIN" ./cmd/hollow)
  fi

  mkdir -p "$DATA_DIR" "$MNT"
  local proxy_args=()
  if [ -n "${HTTPS_PROXY:-}" ]; then
    proxy_args=(--proxy "$HTTPS_PROXY")
  fi
  "$HOLLOW_BIN" init \
    --data-dir "$DATA_DIR" \
    --backend gdrive \
    --rclone-conf "$RCLONE_CONF" \
    --rclone-section "$RCLONE_SECTION" \
    --vault-folder "$GDRIVE_VAULT_FOLDER" \
    "${proxy_args[@]}" >/dev/null
  touch "$VAULT_FLAG"

  start_mount "$CACHE_HOT" "warm"

  # G1 + G2 + G3 through real FSKit + Google Drive
  python3 - "$MNT" "$HOLLOW_BIN" "$DATA_DIR" "$WORK/manifest.json" <<'PYEOF'
import concurrent.futures, hashlib, json, os, subprocess, sys, time

mnt, hbin, data_dir, manifest_path = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]

def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()

def hcli(cmd, *args):
    parts = cmd.split()
    return subprocess.check_output([hbin, *parts, "--data-dir", data_dir, *args], text=True)

# --- G1: 8-way concurrent writers (24 small + 3 oversized 2.5 MiB files) ---
os.makedirs(os.path.join(mnt, "batch"), exist_ok=True)
files = {}
for i in range(24):
    rel = f"batch/small_{i:02d}.bin"
    raw = (f"hollow-gdrive-live-{i:02d}-".encode() * 512) if i % 2 == 0 else os.urandom(48 * 1024)
    files[rel] = raw
for i in range(3):
    rel = f"batch/big_{i:02d}.bin"
    files[rel] = os.urandom(2560 * 1024 + i * 777)  # 2.5 MiB multi-chunk

def write_one(item):
    rel, raw = item
    with open(os.path.join(mnt, rel), "wb") as f:
        f.write(raw)
    return rel, sha256(raw)

t0 = time.time()
manifest = {}
with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
    for rel, h in ex.map(write_one, files.items()):
        manifest[rel] = h
hcli("cloud flush")
print(f"[G1 PASS] 8-way wrote {len(files)} files (~{sum(len(v) for v in files.values())/(1<<20):.1f} MiB) & flushed to Google Drive in {time.time()-t0:.1f}s")

# --- G2: Evict("/") + 16-way cold thundering herd read from real Google Drive ---
hcli("cloud evict", "/")
t1 = time.time()
herd_targets = list(manifest.items()) * 2  # 54 concurrent cold reads hitting same packs!
def read_verify(item):
    rel, want = item
    got = open(os.path.join(mnt, rel), "rb").read()
    assert sha256(got) == want, f"G2 cold herd mismatch on {rel}"

with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(read_verify, herd_targets))
print(f"[G2 PASS] 16-way cold thundering herd ({len(herd_targets)} reads) from Google Drive verified 100% bit-exact in {time.time()-t1:.1f}s")

# --- G3: 50% delete + overwrite + flush + live GC repack on real Google Drive ---
for i in range(0, 24, 2):
    rel = f"batch/small_{i:02d}.bin"
    os.unlink(os.path.join(mnt, rel))
    del manifest[rel]
os.unlink(os.path.join(mnt, "batch/big_01.bin"))
del manifest["batch/big_01.bin"]

for i in [1, 3, 5]:
    rel = f"batch/small_{i:02d}.bin"
    raw = os.urandom(64 * 1024)
    with open(os.path.join(mnt, rel), "wb") as f:
        f.write(raw)
    manifest[rel] = sha256(raw)

hcli("cloud flush")
gc_out = hcli("gc", "--min-live", "0.60", "--min-pack-mb", "2", "--permanent", "--json")
gc_rep = json.loads(gc_out)
print(f"[G3 PASS] Churn + live Google Drive GC complete: reclaimed={gc_rep.get('reclaimed_bytes', 0)/(1<<20):.2f} MiB new_packs={gc_rep.get('new_packs', 0)}")

with open(manifest_path, "w") as f:
    json.dump(manifest, f)
PYEOF

  # --- G4: Unmount + Cold Remount with fresh empty cache -> verify surviving files bit-exact ---
  stop_mount
  start_mount "$CACHE_COLD" "cold"

  python3 - "$MNT" "$WORK/manifest.json" <<'PYEOF'
import hashlib, json, os, sys
mnt, manifest_path = sys.argv[1], sys.argv[2]
manifest = json.load(open(manifest_path))
for rel, want in sorted(manifest.items()):
    got = open(os.path.join(mnt, rel), "rb").read()
    assert hashlib.sha256(got).hexdigest() == want, f"G4 cold remount mismatch on {rel}"
print(f"[G4 PASS] Cold remount verified {len(manifest)}/{len(manifest)} repacked Google Drive files 100% SHA-256 bit-exact!")
PYEOF

  echo "=== [PASS] Tier-2 Live Google Drive + FSKit Suite COMPLETE ==="
}

# Run inside a strict subshell so `set -euo pipefail` stays 100% active (never suppressed by `||`).
set +e
(
  set -euo pipefail
  run_suite
)
RC=$?
set -e
cleanup_all
exit $RC
