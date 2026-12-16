#!/usr/bin/env bash
# Deterministic, 100% offline 4-way harsh-cloud benchmark on Linux FUSE3:
#   1. Hollow (E2EE XChaCha20-Poly1305, Google Drive v3 API)
#   2. JuiceFS (E2EE RSA + AES-GCM, SQLite local meta + S3 API)
#   3. rclone mount + crypt (E2EE NaCl SecretBox, S3 API, --vfs-cache-mode full)
#   4. Restic (E2EE AES-256-CTR/Poly1305, REST Server v2 API, restic backup + mount)
#
# All 4 tools pass through the EXACT SAME local harsh-cloud shaper (scripts/harshcloud):
#   default RTT=800ms, Quota=25 req/s, Bandwidth=100 Mbps (12.5 MB/s)
# using identical incompressible random data and identical FUSE3 kernel.
set -euo pipefail

HOLLOW_BIN="${HOLLOW_BIN:-/bench/hollow-linux-arm64}"
HARSH_BIN="${HARSH_BIN:-/bench/harshcloud-linux-arm64}"
JUICEFS_BIN="${JUICEFS_BIN:-$(command -v juicefs || echo /bench/juicefs)}"
RCLONE_BIN="${RCLONE_BIN:-$(command -v rclone)}"
RESTIC_BIN="${RESTIC_BIN:-$(command -v restic)}"

RTT="${RTT:-800ms}"
RPS="${RPS:-25}"
BW_MBPS="${BW_MBPS:-100}"
NUM_THUMBS="${NUM_THUMBS:-200}"
THUMB_KB="${THUMB_KB:-64}"
BIG_MB="${BIG_MB:-64}"
PORT="${PORT:-18765}"
EP="http://127.0.0.1:${PORT}"

WORK="$(mktemp -d /tmp/hharsh4-XXXXXX)"
SRC_DIR="$WORK/src"
mkdir -p "$SRC_DIR/thumbs_a" "$SRC_DIR/thumbs_b" "$SRC_DIR/media"
mkdir -p "$WORK/h_data" "$WORK/h_mnt" "$WORK/j_mnt" "$WORK/r_mnt" "$WORK/rs_mnt"

HC_PID=""
H_PID=""
R_PID=""
RS_PID=""

unmount_fuse() {
  local m="$1"
  fusermount3 -u "$m" 2>/dev/null || fusermount -u "$m" 2>/dev/null || umount -l "$m" 2>/dev/null || true
}

stop_proc() {
  local pid="$1"
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    kill -INT "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  set +e
  unmount_fuse "$WORK/h_mnt"
  stop_proc "$H_PID"
  "$JUICEFS_BIN" umount "$WORK/j_mnt" 2>/dev/null || unmount_fuse "$WORK/j_mnt"
  unmount_fuse "$WORK/r_mnt"
  stop_proc "$R_PID"
  unmount_fuse "$WORK/rs_mnt"
  stop_proc "$RS_PID"
  stop_proc "$HC_PID"
  rm -rf "$WORK"
}
trap cleanup EXIT INT TERM

"$HARSH_BIN" --addr "127.0.0.1:${PORT}" --root "$WORK/cloud" --rtt "$RTT" --rps "$RPS" --bw-mbps "$BW_MBPS" >"$WORK/harshcloud.log" 2>&1 &
HC_PID=$!
for _ in $(seq 1 50); do
  if curl -fsS --noproxy '*' "${EP}/_stats" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done
echo "=== Emulated Harsh Cloud (Linux FUSE3): RTT=${RTT}, Quota=${RPS} req/s, Bandwidth=${BW_MBPS} Mbps ==="
echo "Versions: juicefs=$("$JUICEFS_BIN" --version 2>&1 | head -n1), rclone=$("$RCLONE_BIN" version | head -n1), restic=$("$RESTIC_BIN" version)"

echo "=== Generating incompressible random dataset (${NUM_THUMBS}x${THUMB_KB}KiB + 2x${BIG_MB}MiB) ==="
python3 - "$SRC_DIR" "$NUM_THUMBS" "$THUMB_KB" "$BIG_MB" "$WORK/manifest.json" <<'PY'
import hashlib, json, os, sys
src, n_thumbs, thumb_kb, big_mb, out = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
half = n_thumbs // 2
m = {"thumbs_a": {}, "thumbs_b": {}, "rand_samples": [], "seq_sha": "", "seq_size": 0}
for i in range(half):
    raw = os.urandom(thumb_kb * 1024)
    rel = f"thumbs_a/img_{i:03d}.bin"
    with open(os.path.join(src, rel), "wb") as f:
        f.write(raw)
    m["thumbs_a"][rel] = hashlib.sha256(raw).hexdigest()
for i in range(n_thumbs - half):
    raw = os.urandom(thumb_kb * 1024)
    rel = f"thumbs_b/img_{i:03d}.bin"
    with open(os.path.join(src, rel), "wb") as f:
        f.write(raw)
    m["thumbs_b"][rel] = hashlib.sha256(raw).hexdigest()

rand_bytes = bytearray()
for _ in range(big_mb):
    rand_bytes.extend(os.urandom(1024 * 1024))
with open(os.path.join(src, "media/rand.bin"), "wb") as f:
    f.write(rand_bytes)
step = (len(rand_bytes) - 4096) // 32
for i in range(32):
    off = i * step + ((i * 7919) % 4096)
    m["rand_samples"].append([off, hashlib.sha256(rand_bytes[off:off+4096]).hexdigest()])

h = hashlib.sha256()
with open(os.path.join(src, "media/seq.bin"), "wb") as f:
    for _ in range(big_mb):
        blk = os.urandom(1024 * 1024)
        h.update(blk)
        f.write(blk)
m["seq_sha"] = h.hexdigest()
m["seq_size"] = big_mb * 1024 * 1024
with open(out, "w") as f:
    json.dump(m, f)
PY

reset_stats() { curl -fsS --noproxy '*' -X POST "${EP}/_reset" >/dev/null; }
get_stats()   { curl -fsS --noproxy '*' "${EP}/_stats"; }

wait_mount() {
  local m="$1"
  local logf="$2"
  local pid="${3:-}"
  for _ in $(seq 1 200); do
    if [ -n "$pid" ] && ! kill -0 "$pid" 2>/dev/null; then
      cat "$logf" >&2
      return 1
    fi
    if grep -Fq " $m " /proc/mounts; then
      return 0
    fi
    sleep 0.1
  done
  cat "$logf" >&2
  return 1
}

run_cold_suite() {
  local name="$1"
  local mnt="$2"
  local out_json="$3"
  python3 - "$name" "$mnt" "$WORK/manifest.json" "$EP" "$out_json" <<'PY'
import concurrent.futures, hashlib, json, os, sys, time, urllib.request
name, mnt, mpath, ep, out_json = sys.argv[1:]
m = json.load(open(mpath))
thumbs_a = sorted(m["thumbs_a"].items())
thumbs_b = sorted(m["thumbs_b"].items())
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

def reset():
    opener.open(urllib.request.Request(ep + "/_reset", method="POST")).read()
def stats():
    return json.loads(opener.open(ep + "/_stats").read().decode())

res = {"name": name}

reset()
t0 = time.perf_counter()
cnt = 0
for d in ("thumbs_a", "thumbs_b"):
    names = os.listdir(os.path.join(mnt, d))
    for fn in names:
        os.stat(os.path.join(mnt, d, fn))
    cnt += len(names)
res["cold_ls"] = {"s": round(time.perf_counter() - t0, 3), "stats": stats()}
assert cnt == len(thumbs_a) + len(thumbs_b), f"{name}: count mismatch {cnt}"

reset()
t0 = time.perf_counter()
n_serial = min(30, len(thumbs_a))
for rel, want in thumbs_a[:n_serial]:
    raw = open(os.path.join(mnt, rel), "rb").read()
    assert hashlib.sha256(raw).hexdigest() == want, f"{name}: sha mismatch {rel}"
res["cold_serial_30"] = {"s": round(time.perf_counter() - t0, 3), "stats": stats()}

reset()
t0 = time.perf_counter()
def read_thumb(item):
    rel, want = item
    raw = open(os.path.join(mnt, rel), "rb").read()
    assert hashlib.sha256(raw).hexdigest() == want, f"{name}: sha mismatch {rel}"
with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(read_thumb, thumbs_b))
res["cold_conc_100"] = {"s": round(time.perf_counter() - t0, 3), "stats": stats()}

rand_path = os.path.join(mnt, "media/rand.bin")
reset()
t0 = time.perf_counter()
def rand4k(item):
    off, want = item
    fd = os.open(rand_path, os.O_RDONLY)
    try:
        raw = os.pread(fd, 4096, off)
    finally:
        os.close(fd)
    assert hashlib.sha256(raw).hexdigest() == want, f"{name}: rand4k mismatch off={off}"
with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(rand4k, m["rand_samples"]))
res["cold_rand4k_32"] = {"s": round(time.perf_counter() - t0, 3), "stats": stats()}

seq_path = os.path.join(mnt, "media/seq.bin")
reset()
t0 = time.perf_counter()
h = hashlib.sha256()
with open(seq_path, "rb") as f:
    while True:
        b = f.read(1024 * 1024)
        if not b:
            break
        h.update(b)
dt = time.perf_counter() - t0
assert h.hexdigest() == m["seq_sha"], f"{name}: seq.bin sha mismatch"
res["cold_seq"] = {"s": round(dt, 3), "mbps": round((m["seq_size"] / (1024 * 1024)) / dt, 2), "stats": stats()}

reset()
t0 = time.perf_counter()
for rel, want in thumbs_a[:n_serial]:
    raw = open(os.path.join(mnt, rel), "rb").read()
    assert hashlib.sha256(raw).hexdigest() == want
res["warm_serial_30"] = {"s": round(time.perf_counter() - t0, 3), "stats": stats()}

with open(out_json, "w") as f:
    json.dump(res, f, indent=2)
print(f"[{name}] cold suite done")
PY
}

measure_rmtree() {
  local p="$1"
  python3 - "$p" <<'PY'
import shutil, sys, time
t0 = time.perf_counter()
shutil.rmtree(sys.argv[1])
print(f"{time.perf_counter()-t0:.3f}")
PY
}

# =========================================================================
# [1/4] Hollow (E2EE, Google Drive v3 API, Linux FUSE3)
# =========================================================================
echo "=== [1/4] Hollow (E2EE, FUSE3) ==="
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" init \
  --data-dir "$WORK/h_data" --backend gdrive --vault-folder "hollow-vault" >/dev/null

mount_hollow() {
  local label="$1"
  local cdir="$2"
  mkdir -p "$cdir"
  HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" mount \
    --data-dir "$WORK/h_data" --mode fuse --cache-dir "$cdir" \
    --cache-max-mb 512 --ram-cache-mb 64 --max-uploads 16 \
    --pack-size-mb 16 --chunk-size-mb 4 --quiescence 1s --tiny-quiescence 1s \
    --auto-gc 0s --auto-snapshot=false --min-free-mb 0 \
    "$WORK/h_mnt" >"$WORK/hollow_${label}.log" 2>&1 &
  H_PID=$!
  wait_mount "$WORK/h_mnt" "$WORK/hollow_${label}.log" "$H_PID"
}

mount_hollow "up" "$WORK/h_data/cache_up"
reset_stats
H_UP_S="$(python3 - "$SRC_DIR" "$WORK/h_mnt" "$HOLLOW_BIN" "$WORK/h_data" "$EP" <<'PY'
import os, shutil, subprocess, sys, time
src, mnt, hbin, ddir, ep = sys.argv[1:]
env = dict(os.environ, HOLLOW_GDRIVE_ENDPOINT=ep)
t0 = time.perf_counter()
shutil.copytree(os.path.join(src, "thumbs_a"), os.path.join(mnt, "thumbs_a"))
subprocess.run([hbin, "cloud", "flush", "--data-dir", ddir], check=True, stdout=subprocess.DEVNULL, env=env)
shutil.copytree(os.path.join(src, "thumbs_b"), os.path.join(mnt, "thumbs_b"))
subprocess.run([hbin, "cloud", "flush", "--data-dir", ddir], check=True, stdout=subprocess.DEVNULL, env=env)
print(f"{time.perf_counter()-t0:.3f}")
PY
)"
H_UP_STATS="$(get_stats)"
echo "[Hollow] upload=${H_UP_S}s stats=${H_UP_STATS}"

mkdir -p "$WORK/h_mnt/media"
cp "$SRC_DIR/media/rand.bin" "$WORK/h_mnt/media/rand.bin"
cp "$SRC_DIR/media/seq.bin" "$WORK/h_mnt/media/seq.bin"
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" cloud flush --data-dir "$WORK/h_data" >/dev/null

unmount_fuse "$WORK/h_mnt"
stop_proc "$H_PID"; H_PID=""
mount_hollow "cold" "$WORK/h_data/cache_cold"
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" cloud evict --data-dir "$WORK/h_data" / >/dev/null

run_cold_suite "Hollow" "$WORK/h_mnt" "$WORK/hollow.json"
reset_stats
H_DEL_S="$(measure_rmtree "$WORK/h_mnt/thumbs_a")"
H_DEL_STATS="$(get_stats)"
echo "[Hollow] rm=${H_DEL_S}s stats=${H_DEL_STATS}"
unmount_fuse "$WORK/h_mnt"
stop_proc "$H_PID"; H_PID=""

# =========================================================================
# [2/4] JuiceFS (E2EE RSA, SQLite meta + S3 API, Linux FUSE3)
# =========================================================================
echo "=== [2/4] JuiceFS (E2EE, SQLite + S3, FUSE3) ==="
openssl genrsa -out "$WORK/jfs_rsa.pem" 2048 2>/dev/null
NO_PROXY="*" "$JUICEFS_BIN" format \
  --storage minio \
  --bucket "${EP}/jfs-bucket" \
  --access-key test --secret-key test \
  --encrypt-rsa-key "$WORK/jfs_rsa.pem" \
  "sqlite3://${WORK}/jfs.db" benchfs >"$WORK/jfs_format.log" 2>&1

mkdir -p "$WORK/j_cache_up" "$WORK/j_cache_cold"
NO_PROXY="*" "$JUICEFS_BIN" mount -d \
  --cache-dir "$WORK/j_cache_up" --cache-size 512 --max-uploads 16 \
  "sqlite3://${WORK}/jfs.db" "$WORK/j_mnt" >"$WORK/jfs_up.log" 2>&1
wait_mount "$WORK/j_mnt" "$WORK/jfs_up.log"

reset_stats
J_UP_S="$(python3 - "$SRC_DIR" "$WORK/j_mnt" <<'PY'
import concurrent.futures, os, shutil, sys, time
src, mnt = sys.argv[1:]
os.makedirs(os.path.join(mnt, "thumbs_a"), exist_ok=True)
os.makedirs(os.path.join(mnt, "thumbs_b"), exist_ok=True)
tasks = []
for d in ("thumbs_a", "thumbs_b"):
    for fn in sorted(os.listdir(os.path.join(src, d))):
        tasks.append((os.path.join(src, d, fn), os.path.join(mnt, d, fn)))
t0 = time.perf_counter()
def copy_one(pair):
    shutil.copyfile(pair[0], pair[1])
with concurrent.futures.ThreadPoolExecutor(max_workers=16) as ex:
    list(ex.map(copy_one, tasks))
print(f"{time.perf_counter()-t0:.3f}")
PY
)"
J_UP_STATS="$(get_stats)"
echo "[JuiceFS] upload=${J_UP_S}s stats=${J_UP_STATS}"

mkdir -p "$WORK/j_mnt/media"
cp "$SRC_DIR/media/rand.bin" "$WORK/j_mnt/media/rand.bin"
cp "$SRC_DIR/media/seq.bin" "$WORK/j_mnt/media/seq.bin"
"$JUICEFS_BIN" umount "$WORK/j_mnt" || unmount_fuse "$WORK/j_mnt"
sleep 0.5

NO_PROXY="*" "$JUICEFS_BIN" mount -d \
  --cache-dir "$WORK/j_cache_cold" --cache-size 512 \
  "sqlite3://${WORK}/jfs.db" "$WORK/j_mnt" >"$WORK/jfs_cold.log" 2>&1
wait_mount "$WORK/j_mnt" "$WORK/jfs_cold.log"

run_cold_suite "JuiceFS" "$WORK/j_mnt" "$WORK/juicefs.json"
reset_stats
J_DEL_S="$(measure_rmtree "$WORK/j_mnt/thumbs_a")"
J_DEL_STATS="$(get_stats)"
echo "[JuiceFS] rm=${J_DEL_S}s stats=${J_DEL_STATS}"
"$JUICEFS_BIN" umount "$WORK/j_mnt" || unmount_fuse "$WORK/j_mnt"
sleep 0.5

# =========================================================================
# [3/4] rclone mount + crypt (E2EE, S3 API, Linux FUSE3)
# =========================================================================
echo "=== [3/4] rclone mount + crypt (E2EE, S3, FUSE3) ==="
PASS_OBS="$("$RCLONE_BIN" obscure "hollow-bench-secret-key-2026")"
PASS2_OBS="$("$RCLONE_BIN" obscure "hollow-bench-salt-2026")"
cat >"$WORK/rclone.conf" <<RCLONE_EOF
[harshs3]
type = s3
provider = Other
env_auth = false
access_key_id = test
secret_access_key = test
region = us-east-1
endpoint = ${EP}
force_path_style = true
no_check_bucket = true

[benchcrypt]
type = crypt
remote = harshs3:rclone-bucket/crypt
filename_encryption = standard
directory_name_encryption = true
password = ${PASS_OBS}
password2 = ${PASS2_OBS}
RCLONE_EOF

curl -fsS --noproxy '*' -X PUT "${EP}/rclone-bucket" >/dev/null
reset_stats
R_UP_S="$(python3 - "$SRC_DIR" "$RCLONE_BIN" "$WORK/rclone.conf" <<'PY'
import os, subprocess, sys, time
src, rbin, rconf = sys.argv[1:]
env = dict(os.environ, NO_PROXY="*")
t0 = time.perf_counter()
subprocess.run([rbin, "--config", rconf, "copy", os.path.join(src, "thumbs_a"), "benchcrypt:thumbs_a", "--transfers", "16", "--checkers", "16", "--use-server-modtime", "--no-check-dest"], check=True, env=env)
subprocess.run([rbin, "--config", rconf, "copy", os.path.join(src, "thumbs_b"), "benchcrypt:thumbs_b", "--transfers", "16", "--checkers", "16", "--use-server-modtime", "--no-check-dest"], check=True, env=env)
print(f"{time.perf_counter()-t0:.3f}")
PY
)"
R_UP_STATS="$(get_stats)"
echo "[rclone+crypt] upload=${R_UP_S}s stats=${R_UP_STATS}"

NO_PROXY="*" "$RCLONE_BIN" --config "$WORK/rclone.conf" copyto "$SRC_DIR/media/rand.bin" benchcrypt:media/rand.bin
NO_PROXY="*" "$RCLONE_BIN" --config "$WORK/rclone.conf" copyto "$SRC_DIR/media/seq.bin" benchcrypt:media/seq.bin

mkdir -p "$WORK/r_cache"
NO_PROXY="*" "$RCLONE_BIN" --config "$WORK/rclone.conf" mount benchcrypt: "$WORK/r_mnt" \
  --use-server-modtime \
  --vfs-cache-mode full \
  --vfs-read-chunk-size 4M \
  --vfs-read-chunk-streams 4 \
  --buffer-size 16M \
  --transfers 16 \
  --checkers 16 \
  --cache-dir "$WORK/r_cache" >"$WORK/rclone.log" 2>&1 &
R_PID=$!
wait_mount "$WORK/r_mnt" "$WORK/rclone.log" "$R_PID"

run_cold_suite "rclone+crypt" "$WORK/r_mnt" "$WORK/rclone.json"
reset_stats
R_DEL_S="$(measure_rmtree "$WORK/r_mnt/thumbs_a")"
R_DEL_STATS="$(get_stats)"
echo "[rclone+crypt] rm=${R_DEL_S}s stats=${R_DEL_STATS}"
unmount_fuse "$WORK/r_mnt"
stop_proc "$R_PID"; R_PID=""

# =========================================================================
# [4/4] Restic (E2EE, REST Server v2, restic backup + mount)
# =========================================================================
echo "=== [4/4] Restic (E2EE, REST v2, FUSE) ==="
export RESTIC_REPOSITORY="rest:${EP}/restic/"
export RESTIC_PASSWORD="hollow-bench-restic-2026"
NO_PROXY="*" "$RESTIC_BIN" init --no-cache >"$WORK/restic_init.log" 2>&1

reset_stats
RS_UP_S="$(python3 - "$SRC_DIR" "$RESTIC_BIN" <<'PY'
import os, subprocess, sys, time
src, rsbin = sys.argv[1:]
env = dict(os.environ, NO_PROXY="*")
t0 = time.perf_counter()
subprocess.run([rsbin, "backup", "--no-cache", "thumbs_a", "thumbs_b"], cwd=src, check=True, stdout=subprocess.DEVNULL, env=env)
print(f"{time.perf_counter()-t0:.3f}")
PY
)"
RS_UP_STATS="$(get_stats)"
echo "[Restic] upload=${RS_UP_S}s stats=${RS_UP_STATS}"

(cd "$SRC_DIR" && NO_PROXY="*" "$RESTIC_BIN" backup --no-cache thumbs_a thumbs_b media >/dev/null)

mkdir -p "$WORK/rs_cache"
NO_PROXY="*" "$RESTIC_BIN" mount --cache-dir "$WORK/rs_cache" "$WORK/rs_mnt" >"$WORK/restic_mount.log" 2>&1 &
RS_PID=$!
wait_mount "$WORK/rs_mnt" "$WORK/restic_mount.log" "$RS_PID"
# Wait for snapshots/latest to become visible
for _ in $(seq 1 50); do
  if [ -d "$WORK/rs_mnt/snapshots/latest/thumbs_a" ]; then
    break
  fi
  sleep 0.2
done

run_cold_suite "Restic" "$WORK/rs_mnt/snapshots/latest" "$WORK/restic.json"
unmount_fuse "$WORK/rs_mnt"
stop_proc "$RS_PID"; RS_PID=""

# =========================================================================
# Summary Output (clean table + raw JSON metrics)
# =========================================================================
python3 - \
  "$WORK/hollow.json" "$WORK/juicefs.json" "$WORK/rclone.json" "$WORK/restic.json" \
  "$H_UP_S" "$J_UP_S" "$R_UP_S" "$RS_UP_S" \
  "$H_DEL_S" "$J_DEL_S" "$R_DEL_S" \
  "$RTT" "$RPS" "$BW_MBPS" "$NUM_THUMBS" "$THUMB_KB" "$BIG_MB" <<'PY'
import json, sys
h, j, r, rs = [json.load(open(p)) for p in sys.argv[1:5]]
h_up, j_up, r_up, rs_up = [float(x) for x in sys.argv[5:9]]
h_del, j_del, r_del = [float(x) for x in sys.argv[9:12]]
rtt, rps, bw, n_th, th_kb, big_mb = sys.argv[12:18]

def mib(b): return b / (1024 * 1024)

def fmt_s(vals, prec=2):
    best = min(v for v in vals if v is not None)
    out = []
    for v in vals:
        if v is None:
            out.append("— *(read-only)*")
        elif abs(v - best) <= 0.005:
            out.append(f"**{v:.{prec}f} s**")
        else:
            out.append(f"{v:.{prec}f} s")
    return out

def fmt_mbps(vals):
    best = max(vals)
    return [f"**{v:.1f} MB/s**" if abs(v - best) <= 0.05 else f"{v:.1f} MB/s" for v in vals]

def fmt_mib(vals):
    best = min(vals)
    return [f"**{v:.1f} MiB**" if abs(v - best) <= 0.05 else f"{v:.1f} MiB" for v in vals]

print(f"\n=== 4-WAY DETERMINISTIC HARSH-CLOUD BENCHMARK (Linux FUSE3, RTT={rtt}, Quota={rps} req/s, BW={bw} Mbps) ===")
print(f"Dataset: {n_th} x {th_kb} KiB random files (2 dirs) + 2 x {big_mb} MiB random files | All E2EE\n")
print("| Workload | Hollow | JuiceFS | rclone + crypt | Restic |")
print("|---|---:|---:|---:|---:|")

rows = [
    (f"Upload {n_th} x {th_kb} KiB", fmt_s([h_up, j_up, r_up, rs_up])),
    (f"Cold `ls -la` ({n_th} files)", fmt_s([x["cold_ls"]["s"] for x in (h, j, r, rs)])),
    ("Cold serial read (30 thumbnails)", fmt_s([x["cold_serial_30"]["s"] for x in (h, j, r, rs)])),
    (f"Cold 16-way concurrent ({int(n_th)//2} thumbnails)", fmt_s([x["cold_conc_100"]["s"] for x in (h, j, r, rs)])),
    ("Cold 4 KiB random read (32 ops @ 16-way)", fmt_s([x["cold_rand4k_32"]["s"] for x in (h, j, r, rs)])),
    ("Random-read wire traffic (32 x 4 KiB)", fmt_mib([mib(x["cold_rand4k_32"]["stats"]["tx_bytes"]) for x in (h, j, r, rs)])),
    (f"Cold sequential read ({big_mb} MiB)", fmt_mbps([x["cold_seq"]["mbps"] for x in (h, j, r, rs)])),
    ("Warm re-read (30 thumbnails)", fmt_s([x["warm_serial_30"]["s"] for x in (h, j, r, rs)], prec=3)),
    (f"Foreground `rm -rf` ({int(n_th)//2} files)", fmt_s([h_del, j_del, r_del, None])),
]
for label, cols in rows:
    print(f"| {label} | " + " | ".join(cols) + " |")

print("\n=== RAW REQUEST COUNTS (for verification) ===")
for name, x in [("Hollow", h), ("JuiceFS", j), ("rclone+crypt", r), ("Restic", rs)]:
    print(f"{name:14s}: ls={x['cold_ls']['stats']['requests']}req  serial30={x['cold_serial_30']['stats']['requests']}req  conc={x['cold_conc_100']['stats']['requests']}req  rand4k={x['cold_rand4k_32']['stats']['requests']}req/{mib(x['cold_rand4k_32']['stats']['tx_bytes']):.1f}MiB  seq={x['cold_seq']['stats']['requests']}req({x['cold_seq']['s']}s)  warm={x['warm_serial_30']['stats']['requests']}req")
PY
