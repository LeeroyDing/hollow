#!/usr/bin/env bash
# Deterministic, 100% offline harsh-cloud benchmark:
#   Hollow (macOS FSKit, E2EE XChaCha20-Poly1305)
#     vs
#   rclone mount + crypt (macOS FSKit, E2EE NaCl SecretBox, --vfs-cache-mode full)
#
# Both systems run against the EXACT SAME local emulated harsh cloud server
# (default: 800ms RTT, 25 req/s account quota, 100 Mbps = 12.5 MB/s bandwidth),
# modeled directly after Google Drive without external network variance.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
HOLLOW_BIN="${HOLLOW_BIN:-$ROOT_DIR/bin/hollow-darwin-fuse}"
RCLONE_BIN="${RCLONE_BIN:-$(command -v rclone)}"
RTT="${RTT:-800ms}"
RPS="${RPS:-25}"
BW_MBPS="${BW_MBPS:-100}"
NUM_THUMBS="${NUM_THUMBS:-200}"
THUMB_KB="${THUMB_KB:-64}"
BIG_MB="${BIG_MB:-64}"
PORT="${PORT:-18765}"
EP="http://127.0.0.1:${PORT}"

if [ ! -x "$HOLLOW_BIN" ]; then
  (cd "$ROOT_DIR" && go build -tags cgofuse -o "$HOLLOW_BIN" ./cmd/hollow)
fi

WORK="$(cd "$(mktemp -d /tmp/hharsh-XXXXXX)" && pwd -P)"
HARSH_BIN="$WORK/harshcloud"
(cd "$ROOT_DIR" && go build -o "$HARSH_BIN" ./scripts/harshcloud)

H_DATA="$WORK/h_data"
H_MNT="$WORK/h_mnt"
R_MNT="$WORK/r_mnt"
R_CACHE="$WORK/r_cache"
R_CONF="$WORK/rclone.conf"
SRC_DIR="$WORK/src"
mkdir -p "$H_DATA" "$H_MNT" "$R_MNT" "$R_CACHE" "$SRC_DIR/thumbs_a" "$SRC_DIR/thumbs_b" "$SRC_DIR/media"

HC_PID=""
H_PID=""
R_PID=""

unmount_path() {
  local m="$1"
  umount "$m" 2>/dev/null || diskutil unmount force "$m" 2>/dev/null || true
}

stop_proc() {
  local pid="$1"
  if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
    kill -INT "$pid" 2>/dev/null || true
    for _ in $(seq 1 40); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
    kill -9 "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  set +e
  unmount_path "$H_MNT"
  stop_proc "$H_PID"
  unmount_path "$R_MNT"
  stop_proc "$R_PID"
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
echo "=== Emulated Harsh Cloud: RTT=${RTT}, Quota=${RPS} req/s, Bandwidth=${BW_MBPS} Mbps ==="

PASS_OBS="$("$RCLONE_BIN" obscure "hollow-bench-secret-key-2026")"
PASS2_OBS="$("$RCLONE_BIN" obscure "hollow-bench-salt-2026")"
cat >"$R_CONF" <<RCLONE_EOF
[harshdav]
type = webdav
url = ${EP}/webdav
vendor = other

[benchcrypt]
type = crypt
remote = harshdav:rclone-crypt
filename_encryption = standard
directory_name_encryption = true
password = ${PASS_OBS}
password2 = ${PASS2_OBS}
RCLONE_EOF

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
seq_path = os.path.join(src, "media/seq.bin")
with open(seq_path, "wb") as f:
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

mount_hollow() {
  local label="$1"
  local cache_dir="$2"
  HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" mount \
    --data-dir "$H_DATA" \
    --mode fuse \
    --cache-dir "$cache_dir" \
    --cache-max-mb 512 \
    --ram-cache-mb 64 \
    --max-uploads 16 \
    --pack-size-mb 16 \
    --chunk-size-mb 4 \
    --quiescence 1s \
    --tiny-quiescence 1s \
    --auto-gc 0s \
    --auto-snapshot=false \
    --min-free-mb 0 \
    --volname "HollowHarsh" \
    "$H_MNT" >"$WORK/hollow_${label}.log" 2>&1 &
  H_PID=$!
  for _ in $(seq 1 200); do
    if ! kill -0 "$H_PID" 2>/dev/null; then
      cat "$WORK/hollow_${label}.log" >&2
      return 1
    fi
    if [ -S "$H_DATA/hollow.sock" ] && mount | grep -Fq " on $H_MNT "; then
      return 0
    fi
    sleep 0.1
  done
  cat "$WORK/hollow_${label}.log" >&2
  return 1
}

mount_rclone() {
  local label="$1"
  local cache_dir="$2"
  rm -rf "$cache_dir" && mkdir -p "$cache_dir"
  NO_PROXY="*" "$RCLONE_BIN" --config "$R_CONF" mount benchcrypt: "$R_MNT" \
    -o backend=fskit \
    --vfs-cache-mode full \
    --vfs-read-chunk-size 4M \
    --vfs-read-chunk-streams 4 \
    --buffer-size 16M \
    --transfers 16 \
    --checkers 16 \
    --cache-dir "$cache_dir" \
    --volname "RcloneHarsh" >"$WORK/rclone_${label}.log" 2>&1 &
  R_PID=$!
  for _ in $(seq 1 200); do
    if ! kill -0 "$R_PID" 2>/dev/null; then
      cat "$WORK/rclone_${label}.log" >&2
      return 1
    fi
    if mount | grep -Fq " on $R_MNT "; then
      return 0
    fi
    sleep 0.1
  done
  cat "$WORK/rclone_${label}.log" >&2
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
assert cnt == len(thumbs_a) + len(thumbs_b)

reset()
t0 = time.perf_counter()
for rel, want in thumbs_a[:30]:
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
for rel, want in thumbs_a[:30]:
    raw = open(os.path.join(mnt, rel), "rb").read()
    assert hashlib.sha256(raw).hexdigest() == want
res["warm_serial_30"] = {"s": round(time.perf_counter() - t0, 3), "stats": stats()}

with open(out_json, "w") as f:
    json.dump(res, f, indent=2)
print(f"[{name}] cold suite done")
PY
}

echo "=== [1/2] Benchmarking Hollow (FSKit, E2EE) against Harsh Cloud ==="
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" init \
  --data-dir "$H_DATA" \
  --backend gdrive \
  --vault-folder "hollow-vault" >/dev/null

mount_hollow "warm" "$H_DATA/cache"

reset_stats
H_UP_OUT="$(python3 - "$SRC_DIR" "$H_MNT" "$HOLLOW_BIN" "$H_DATA" "$EP" <<'PY'
import os, shutil, subprocess, sys, time
src, mnt, hbin, ddir, ep = sys.argv[1:]
env = dict(os.environ, HOLLOW_GDRIVE_ENDPOINT=ep)
t0 = time.perf_counter()
shutil.copytree(os.path.join(src, "thumbs_a"), os.path.join(mnt, "thumbs_a"))
loc1 = time.perf_counter() - t0
subprocess.run([hbin, "cloud", "flush", "--data-dir", ddir], check=True, stdout=subprocess.DEVNULL, env=env)
t1 = time.perf_counter()
shutil.copytree(os.path.join(src, "thumbs_b"), os.path.join(mnt, "thumbs_b"))
loc2 = time.perf_counter() - t1
subprocess.run([hbin, "cloud", "flush", "--data-dir", ddir], check=True, stdout=subprocess.DEVNULL, env=env)
tot = time.perf_counter() - t0
print(f"{loc1+loc2:.3f} {tot:.3f}")
PY
)"
H_UP_STATS="$(get_stats)"
H_LOCAL_WR="$(echo "$H_UP_OUT" | awk '{print $1}')"
H_SYNC_UP="$(echo "$H_UP_OUT" | awk '{print $2}')"
echo "[Hollow] Upload ${NUM_THUMBS}x${THUMB_KB}KiB: local=${H_LOCAL_WR}s, synced=${H_SYNC_UP}s, stats=${H_UP_STATS}"

mkdir -p "$H_MNT/media"
cp "$SRC_DIR/media/rand.bin" "$H_MNT/media/rand.bin"
cp "$SRC_DIR/media/seq.bin" "$H_MNT/media/seq.bin"
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" cloud flush --data-dir "$H_DATA" >/dev/null

unmount_path "$H_MNT"
stop_proc "$H_PID"; H_PID=""
rm -rf "$H_DATA/cache_cold" && mkdir -p "$H_DATA/cache_cold"
mount_hollow "cold" "$H_DATA/cache_cold"
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" cloud evict --data-dir "$H_DATA" / >/dev/null

run_cold_suite "Hollow" "$H_MNT" "$WORK/hollow_reads.json"

reset_stats
H_DEL_S="$(python3 - "$H_MNT/thumbs_a" <<'PY'
import shutil, sys, time
t0 = time.perf_counter()
shutil.rmtree(sys.argv[1])
print(f"{time.perf_counter()-t0:.3f}")
PY
)"
H_DEL_STATS="$(get_stats)"
echo "[Hollow] rm -rf 100 files: ${H_DEL_S}s, stats=${H_DEL_STATS}"
unmount_path "$H_MNT"
stop_proc "$H_PID"; H_PID=""

echo "=== [2/2] Benchmarking rclone mount + crypt (FSKit, E2EE) against SAME Harsh Cloud ==="
NO_PROXY="*" "$RCLONE_BIN" --config "$R_CONF" mkdir benchcrypt:thumbs_a
NO_PROXY="*" "$RCLONE_BIN" --config "$R_CONF" mkdir benchcrypt:thumbs_b
NO_PROXY="*" "$RCLONE_BIN" --config "$R_CONF" mkdir benchcrypt:media

reset_stats
R_SYNC_UP="$(python3 - "$SRC_DIR" "$RCLONE_BIN" "$R_CONF" <<'PY'
import os, subprocess, sys, time
src, rbin, rconf = sys.argv[1:]
env = dict(os.environ, NO_PROXY="*")
t0 = time.perf_counter()
subprocess.run([rbin, "--config", rconf, "copy", os.path.join(src, "thumbs_a"), "benchcrypt:thumbs_a", "--transfers", "16", "--checkers", "16"], check=True, env=env)
subprocess.run([rbin, "--config", rconf, "copy", os.path.join(src, "thumbs_b"), "benchcrypt:thumbs_b", "--transfers", "16", "--checkers", "16"], check=True, env=env)
print(f"{time.perf_counter()-t0:.3f}")
PY
)"
R_UP_STATS="$(get_stats)"
echo "[rclone+crypt] Upload ${NUM_THUMBS}x${THUMB_KB}KiB: ${R_SYNC_UP}s, stats=${R_UP_STATS}"

NO_PROXY="*" "$RCLONE_BIN" --config "$R_CONF" copyto "$SRC_DIR/media/rand.bin" benchcrypt:media/rand.bin
NO_PROXY="*" "$RCLONE_BIN" --config "$R_CONF" copyto "$SRC_DIR/media/seq.bin" benchcrypt:media/seq.bin

mount_rclone "cold" "$R_CACHE"
run_cold_suite "rclone+crypt" "$R_MNT" "$WORK/rclone_reads.json"

reset_stats
R_DEL_S="$(python3 - "$R_MNT/thumbs_a" <<'PY'
import shutil, sys, time
t0 = time.perf_counter()
shutil.rmtree(sys.argv[1])
print(f"{time.perf_counter()-t0:.3f}")
PY
)"
R_DEL_STATS="$(get_stats)"
echo "[rclone+crypt] rm -rf 100 files: ${R_DEL_S}s, stats=${R_DEL_STATS}"

python3 - "$WORK/hollow_reads.json" "$WORK/rclone_reads.json" "$H_LOCAL_WR" "$H_SYNC_UP" "$H_UP_STATS" "$R_SYNC_UP" "$R_UP_STATS" "$H_DEL_S" "$H_DEL_STATS" "$R_DEL_S" "$R_DEL_STATS" "$RTT" "$RPS" "$BW_MBPS" "$NUM_THUMBS" "$THUMB_KB" "$BIG_MB" <<'PY'
import json, sys
h = json.load(open(sys.argv[1]))
r = json.load(open(sys.argv[2]))
h_loc, h_up = float(sys.argv[3]), float(sys.argv[4])
h_up_st = json.loads(sys.argv[5])
r_up = float(sys.argv[6])
r_up_st = json.loads(sys.argv[7])
h_del = float(sys.argv[8])
h_del_st = json.loads(sys.argv[9])
r_del = float(sys.argv[10])
r_del_st = json.loads(sys.argv[11])
rtt, rps, bw, n_th, th_kb, big_mb = sys.argv[12:18]

def sp(a, b, higher_better=False):
    if a <= 0 or b <= 0:
        return "-"
    ratio = (a / b) if higher_better else (b / a)
    if ratio >= 1.05:
        return f"**{ratio:.1f}x faster**"
    if ratio <= 0.95:
        return f"{1/ratio:.1f}x slower"
    return "~same"

def mib(b): return b / (1024 * 1024)

print(f"\n=== DETERMINISTIC HARSH-CLOUD BENCHMARK (RTT={rtt}, Quota={rps} req/s, BW={bw} Mbps) ===")
print(f"Dataset: {n_th} x {th_kb} KiB random files (2 dirs) + 2 x {big_mb} MiB random files | Both E2EE on macOS FSKit\n")
print("| Workload | Hollow (E2EE) | rclone mount + crypt (E2EE) | Speedup |")
print("|---|---:|---:|---|")
print(f"| Upload {n_th} x {th_kb} KiB (2 dirs) | **{h_up:.2f} s** *(local {h_loc:.2f} s, {h_up_st['requests']} reqs)* | {r_up:.2f} s *({r_up_st['requests']} reqs)* | {sp(h_up, r_up)} |")
print(f"| Cold `ls -la` ({n_th} files) | **{h['cold_ls']['s']:.2f} s** *({h['cold_ls']['stats']['requests']} reqs)* | {r['cold_ls']['s']:.2f} s *({r['cold_ls']['stats']['requests']} reqs)* | {sp(h['cold_ls']['s'], r['cold_ls']['s'])} |")
print(f"| Cold serial read: 30 thumbnails | **{h['cold_serial_30']['s']:.2f} s** *({h['cold_serial_30']['stats']['requests']} GETs, {mib(h['cold_serial_30']['stats']['tx_bytes']):.1f} MiB)* | {r['cold_serial_30']['s']:.2f} s *({r['cold_serial_30']['stats']['requests']} GETs, {mib(r['cold_serial_30']['stats']['tx_bytes']):.1f} MiB)* | {sp(h['cold_serial_30']['s'], r['cold_serial_30']['s'])} |")
print(f"| Cold 16-way concurrent: 100 thumbnails | **{h['cold_conc_100']['s']:.2f} s** *({h['cold_conc_100']['stats']['requests']} GETs, {mib(h['cold_conc_100']['stats']['tx_bytes']):.1f} MiB)* | {r['cold_conc_100']['s']:.2f} s *({r['cold_conc_100']['stats']['requests']} GETs, {mib(r['cold_conc_100']['stats']['tx_bytes']):.1f} MiB)* | {sp(h['cold_conc_100']['s'], r['cold_conc_100']['s'])} |")
print(f"| Cold 4 KiB random read (32 ops @ 16-way) | **{h['cold_rand4k_32']['s']:.2f} s** *({h['cold_rand4k_32']['stats']['requests']} GETs, {mib(h['cold_rand4k_32']['stats']['tx_bytes']):.1f} MiB)* | {r['cold_rand4k_32']['s']:.2f} s *({r['cold_rand4k_32']['stats']['requests']} GETs, {mib(r['cold_rand4k_32']['stats']['tx_bytes']):.1f} MiB)* | {sp(h['cold_rand4k_32']['s'], r['cold_rand4k_32']['s'])} |")
print(f"| Cold sequential read ({big_mb} MiB) | **{h['cold_seq']['s']:.2f} s** ({h['cold_seq']['mbps']:.1f} MB/s, {h['cold_seq']['stats']['requests']} GETs) | {r['cold_seq']['s']:.2f} s ({r['cold_seq']['mbps']:.1f} MB/s, {r['cold_seq']['stats']['requests']} GETs) | {sp(h['cold_seq']['mbps'], r['cold_seq']['mbps'], True)} |")
print(f"| Warm re-read: 30 thumbnails (cached) | **{h['warm_serial_30']['s']:.3f} s** *({h['warm_serial_30']['stats']['requests']} reqs)* | {r['warm_serial_30']['s']:.3f} s *({r['warm_serial_30']['stats']['requests']} reqs)* | {sp(h['warm_serial_30']['s'], r['warm_serial_30']['s'])} |")
print(f"| Foreground `rm -rf` ({int(n_th)//2} files) | **{h_del:.2f} s** *({h_del_st['requests']} reqs)* | {r_del:.2f} s *({r_del_st['requests']} reqs)* | {sp(h_del, r_del)} |")
PY
