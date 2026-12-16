#!/usr/bin/env bash
# Tier-2 Live macOS FSKit Real-Kernel Torture & Parallel fsx Oracle
# Verifies Hollow end-to-end through the real macOS VFS + macFUSE FSKit kernel interface:
#   P1: POSIX metadata & multi-chunk file ops (create/rename/symlink/chmod/utimes/rmdir)
#   P2: Real mmap(MAP_SHARED) random page writes + msync + readback
#   P3: POSIX unlink-while-open (both dirty staged fd AND cold-evicted cloud ReadHandle)
#   P4: Parallel N-thread fsx Oracle (pread/pwrite/ftruncate/sparse holes/fsync) vs in-memory model
#   P5: Flush + Evict("/") + staging leak check (0 dirty files, 0 staging bytes)
#   P6: Unmount + Cold Remount with empty cache dir -> 100% SHA-256 bit-exact cloud verification
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
HOLLOW_BIN="${HOLLOW_BIN:-$ROOT_DIR/bin/hollow-darwin-fuse}"
FSX_OPS="${FSX_OPS:-4000}"
FSX_THREADS="${FSX_THREADS:-8}"
TMP_BASE="/tmp"
if [ -d "/private/tmp" ]; then
  TMP_BASE="/private/tmp"
fi
WORK="$TMP_BASE/hfsx-$$"
DATA_DIR="$WORK/data"
CLOUD_DIR="$WORK/cloud"
CACHE_HOT="$WORK/cache_hot"
CACHE_COLD="$WORK/cache_cold"
MNT="$WORK/mnt"
LOG_FILE="$WORK/daemon.log"
PID_FILE="$WORK/daemon.pid"

stop_mount() {
  if mount | grep -Fq " on $MNT "; then
    umount "$MNT" 2>/dev/null || diskutil unmount force "$MNT" >/dev/null 2>&1 || true
  fi
  if [ -f "$PID_FILE" ]; then
    local dpid
    dpid="$(cat "$PID_FILE" 2>/dev/null || true)"
    if [ -n "$dpid" ] && kill -0 "$dpid" 2>/dev/null; then
      kill -TERM "$dpid" 2>/dev/null || true
      for _ in $(seq 1 30); do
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
  if mount | grep -Fq " on $MNT "; then
    diskutil unmount force "$MNT" >/dev/null 2>&1 || true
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
    --volname "HollowFSX" \
    --cache-max-mb 4 \
    --ram-cache-mb 2 \
    --staging-max-mb 8 \
    --min-free-mb 0 \
    --pack-size-mb 1 \
    --chunk-size-mb 1 \
    --quiescence 1s \
    --tiny-quiescence 1s \
    --auto-gc 0s \
    --auto-snapshot=false \
    "$MNT" >"$LOG_FILE" 2>&1 &
  local dpid=$!
  echo "$dpid" > "$PID_FILE"

  local ready=0
  for _ in $(seq 1 100); do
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
    echo "[FAIL] timed out waiting for FSKit mount ($label) at $MNT:" >&2
    cat "$LOG_FILE" >&2
    return 1
  fi
  echo "[OK] FSKit mounted ($label) at $MNT (pid=$dpid)"
}

run_suite() {
  if [ ! -x "$HOLLOW_BIN" ]; then
    echo "[BUILD] Building $HOLLOW_BIN..."
    (cd "$ROOT_DIR" && go build -tags cgofuse -o "$HOLLOW_BIN" ./cmd/hollow)
  fi

  mkdir -p "$DATA_DIR" "$CLOUD_DIR" "$MNT"
  "$HOLLOW_BIN" init --data-dir "$DATA_DIR" --backend localdir --local-dir "$CLOUD_DIR" >/dev/null

  start_mount "$CACHE_HOT" "warm"

  # Run P1..P4 directly against the real macOS FSKit mount via Python POSIX + mmap + parallel fsx Oracle
  python3 - "$MNT" "$HOLLOW_BIN" "$DATA_DIR" "$WORK/manifest.json" "$FSX_OPS" "$FSX_THREADS" <<'PYEOF'
import hashlib, json, mmap, os, random, shutil, subprocess, sys, threading, time

mnt, hbin, data_dir, manifest_path = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
total_ops = int(sys.argv[5])
n_threads = int(sys.argv[6])

def sha256(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()

def hcli(cmd, *args):
    parts = cmd.split()
    subprocess.run([hbin, *parts, "--data-dir", data_dir, *args], check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

manifest = {}

# --- P1: POSIX basics (small + multi-chunk, chmod, utimes, rename, symlink, mkdir/rmdir) ---
os.makedirs(os.path.join(mnt, "p1/sub"), exist_ok=True)
small_data = b"hollow-fskit-p1-hello-" * 200
large_data = os.urandom(1500 * 1024 + 137)  # >1 MiB multi-chunk
p_small = os.path.join(mnt, "p1/small.bin")
p_large = os.path.join(mnt, "p1/sub/large.bin")
with open(p_small, "wb") as f:
    f.write(small_data)
with open(p_large, "wb") as f:
    f.write(large_data)
os.chmod(p_small, 0o640)
os.utime(p_small, (1700000000, 1700000000))
p_renamed = os.path.join(mnt, "p1/small_renamed.bin")
os.rename(p_small, p_renamed)
assert not os.path.exists(p_small)
assert open(p_renamed, "rb").read() == small_data
assert open(p_large, "rb").read() == large_data
sym_path = os.path.join(mnt, "p1/link_to_large")
os.symlink("sub/large.bin", sym_path)
assert os.readlink(sym_path) == "sub/large.bin"
os.makedirs(os.path.join(mnt, "p1/empty_dir"))
os.rmdir(os.path.join(mnt, "p1/empty_dir"))
manifest["p1/small_renamed.bin"] = sha256(small_data)
manifest["p1/sub/large.bin"] = sha256(large_data)
print("[P1 PASS] POSIX basics, rename, symlink, multi-chunk file verified")

# --- P2: Real mmap(MAP_SHARED) random page mutations + msync ---
mmap_path = os.path.join(mnt, "p2_mmap.bin")
mmap_len = 512 * 1024
ref_mmap = bytearray(os.urandom(mmap_len))
with open(mmap_path, "wb") as f:
    f.write(ref_mmap)
rng_m = random.Random(20261216)
with open(mmap_path, "r+b") as f:
    mm = mmap.mmap(f.fileno(), mmap_len, access=mmap.ACCESS_WRITE)
    for _ in range(40):
        off = rng_m.randint(0, mmap_len - 4096)
        ln = rng_m.randint(1, 4096)
        patch = rng_m.randbytes(ln)
        mm[off:off+ln] = patch
        ref_mmap[off:off+ln] = patch
    mm.flush()
    mm.close()
assert open(mmap_path, "rb").read() == bytes(ref_mmap), "mmap readback mismatch!"
manifest["p2_mmap.bin"] = sha256(bytes(ref_mmap))
print("[P2 PASS] Real mmap(MAP_SHARED) 40 random mutations + msync verified")

# --- P3: POSIX unlink-while-open (dirty staged AND cold-evicted cloud ReadHandle) ---
# 3a: Dirty staged unlink-while-open
p3_dirty = os.path.join(mnt, "p3_dirty_uwo.bin")
d_uwo = os.urandom(128 * 1024)
fd_d = os.open(p3_dirty, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
os.write(fd_d, d_uwo)
os.unlink(p3_dirty)
assert not os.path.exists(p3_dirty)
assert os.pread(fd_d, len(d_uwo), 0) == d_uwo, "dirty unlink-while-open read failed!"
extra = b"TAIL-AFTER-UNLINK"
os.pwrite(fd_d, extra, len(d_uwo))
assert os.pread(fd_d, len(extra), len(d_uwo)) == extra
os.close(fd_d)

# 3b: Cold-evicted cloud unlink-while-open (exercises ReadHandle!)
p3_cold = os.path.join(mnt, "p3_cold_uwo.bin")
c_uwo = os.urandom(384 * 1024)
with open(p3_cold, "wb") as f:
    f.write(c_uwo)
hcli("cloud flush")
hcli("cloud evict", "/")
fd_c = os.open(p3_cold, os.O_RDONLY)
os.unlink(p3_cold)
assert not os.path.exists(p3_cold)
got_cold = bytearray()
off = 0
while off < len(c_uwo):
    chunk = os.pread(fd_c, 65536, off)
    assert chunk, f"unexpected EOF at {off} during cold unlink-while-open!"
    got_cold.extend(chunk)
    off += len(chunk)
os.close(fd_c)
assert bytes(got_cold) == c_uwo, "cold cloud unlink-while-open mismatch!"
print("[P3 PASS] POSIX unlink-while-open (both dirty staged & cold cloud ReadHandle) verified")

# --- P4: Parallel N-thread fsx Oracle against real FSKit kernel mount ---
fsx_dir = os.path.join(mnt, "p4_fsx")
os.makedirs(fsx_dir, exist_ok=True)
n_files = 16
ops_per_thread = max(1, total_ops // n_threads)
locks = [threading.Lock() for _ in range(n_files)]
models = [bytearray() for _ in range(n_files)]
paths = [os.path.join(fsx_dir, f"slot_{i:02d}.bin") for i in range(n_files)]
for i in range(n_files):
    init = os.urandom(4096)
    with open(paths[i], "wb") as f:
        f.write(init)
    models[i] = bytearray(init)

errors = []
op_counter = [0]
cnt_lock = threading.Lock()

def worker(tid: int):
    rng = random.Random(9000 + tid)
    local_ops = 0
    try:
        for _ in range(ops_per_thread):
            idx = rng.randrange(n_files)
            with locks[idx]:
                p = paths[idx]
                m = models[idx]
                act = rng.randrange(100)
                if act < 45:
                    # pwrite (in-place, append, or sparse-hole extend up to 256 KiB)
                    off = rng.randint(0, min(256 * 1024, len(m) + 16384))
                    ln = rng.randint(1, 24576)
                    data = rng.randbytes(ln)
                    fd = os.open(p, os.O_RDWR)
                    try:
                        n = os.pwrite(fd, data, off)
                        assert n == ln
                    finally:
                        os.close(fd)
                    end = off + ln
                    if end > len(m):
                        m.extend(b"\x00" * (end - len(m)))
                    m[off:end] = data
                elif act < 75:
                    # pread & verify exact bytes vs model
                    if len(m) > 0:
                        off = rng.randint(0, len(m) - 1)
                        ln = rng.randint(1, min(32768, len(m) - off))
                        fd = os.open(p, os.O_RDONLY)
                        try:
                            got = os.pread(fd, ln, off)
                        finally:
                            os.close(fd)
                        assert got == bytes(m[off:off+ln]), f"slot {idx} pread mismatch at off={off} ln={ln}"
                elif act < 90:
                    # ftruncate (shrink or sparse extend)
                    new_sz = rng.randint(0, 196 * 1024)
                    fd = os.open(p, os.O_RDWR)
                    try:
                        os.ftruncate(fd, new_sz)
                    finally:
                        os.close(fd)
                    if new_sz < len(m):
                        del m[new_sz:]
                    elif new_sz > len(m):
                        m.extend(b"\x00" * (new_sz - len(m)))
                else:
                    # full stat + fsync + full read check
                    fd = os.open(p, os.O_RDWR)
                    try:
                        os.fsync(fd)
                        st = os.fstat(fd)
                        assert st.st_size == len(m), f"slot {idx} size mismatch: {st.st_size} != {len(m)}"
                    finally:
                        os.close(fd)
            local_ops += 1
    except Exception as e:
        errors.append(f"tid={tid}: {e!r}")
    finally:
        with cnt_lock:
            op_counter[0] += local_ops

t0 = time.time()
threads = [threading.Thread(target=worker, args=(i,)) for i in range(n_threads)]
for th in threads:
    th.start()
for th in threads:
    th.join()
dt = time.time() - t0
assert not errors, f"fsx worker errors: {errors[:5]}"

for i in range(n_files):
    got = open(paths[i], "rb").read()
    assert got == bytes(models[i]), f"final fsx slot {i} mismatch! got={len(got)} want={len(models[i])}"
    manifest[f"p4_fsx/slot_{i:02d}.bin"] = sha256(got)

with open(manifest_path, "w") as f:
    json.dump(manifest, f)
print(f"[P4 PASS] Parallel {n_threads}-thread fsx Oracle: {op_counter[0]} ops across {n_files} files in {dt:.2f}s (0 errors)")
PYEOF

  # --- P5: Flush + Evict("/") + verify 0 dirty & 0 leaked staging bytes ---
  "$HOLLOW_BIN" cloud flush --data-dir "$DATA_DIR" >/dev/null
  "$HOLLOW_BIN" cloud evict --data-dir "$DATA_DIR" / >/dev/null
  python3 - "$HOLLOW_BIN" "$DATA_DIR" <<'PYEOF'
import json, os, subprocess, sys
hbin, data_dir = sys.argv[1], sys.argv[2]
st = json.loads(subprocess.check_output([hbin, "status", "--json", "--data-dir", data_dir]))
dirty = st.get("dirty_files", 0)
assert dirty == 0, f"expected 0 dirty_files after flush, got {st}"
stg_dir = os.path.join(data_dir, "staging")
leaked = []
if os.path.isdir(stg_dir):
    for root, _, files in os.walk(stg_dir):
        for fn in files:
            p = os.path.join(root, fn)
            sz = os.path.getsize(p)
            if sz > 0:
                leaked.append((os.path.relpath(p, stg_dir), sz))
assert not leaked, f"staging leaked files after flush: {leaked}"
print(f"[P5 PASS] Flush + Evict('/') complete: dirty_files=0, staging_leaked=0B")
PYEOF

  # --- P6: Unmount + Cold Remount with empty cache dir -> full SHA-256 verification ---
  stop_mount
  start_mount "$CACHE_COLD" "cold"

  python3 - "$MNT" "$WORK/manifest.json" <<'PYEOF'
import hashlib, json, os, sys
mnt, manifest_path = sys.argv[1], sys.argv[2]
manifest = json.load(open(manifest_path))
for rel, want_sha in sorted(manifest.items()):
    p = os.path.join(mnt, rel)
    data = open(p, "rb").read()
    got_sha = hashlib.sha256(data).hexdigest()
    assert got_sha == want_sha, f"COLD REMOUNT CORRUPTION on {rel}: got={got_sha} want={want_sha}"
print(f"[P6 PASS] Cold remount verified {len(manifest)}/{len(manifest)} files 100% SHA-256 bit-exact!")
PYEOF

  echo "=== [PASS] Tier-2 Live FSKit Real-Kernel Suite COMPLETE ==="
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
