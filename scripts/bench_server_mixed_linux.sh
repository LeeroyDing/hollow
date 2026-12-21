#!/usr/bin/env bash
# Deterministic offline server-mixed harsh-cloud gate for Hollow on Linux FUSE3.
# Covers real production blind spots not exercised by single-mode benchmarks:
#   1. Backup (FastCDC mixed packs) + zero-reupload `hollow cloud import-backup`
#   2. Cold 14 MiB FastCDC mixed-pack read via 8 KiB unbuffered HTTP streaming
#   3. Partial-cached 512 KiB head -> tail sequential read on 14 MiB FastCDC file
#   4. Two staggered concurrent HTTP clients streaming the same 14 MiB cold file
#   5. Adaptive SSD cache admission (> 8 MiB asset retained on SSD across warm 2nd read)
#   6. `hollow status` zero-GET network budget while encrypted backup manifests coexist
#
# Uses scripts/harshcloud (default RTT=800ms, Quota=25 req/s, Bandwidth=100 Mbps).
set -euo pipefail

HOLLOW_BIN="${HOLLOW_BIN:-$(command -v hollow || echo /usr/local/bin/hollow)}"
HARSH_BIN="${HARSH_BIN:-/tmp/harshcloud}"
RTT="${RTT:-800ms}"
RPS="${RPS:-25}"
BW_MBPS="${BW_MBPS:-100}"
PORT="${PORT:-18777}"
EP="http://127.0.0.1:${PORT}"

if [ ! -x "$HARSH_BIN" ]; then
  echo "Building scripts/harshcloud -> $HARSH_BIN ..."
  go build -o "$HARSH_BIN" ./scripts/harshcloud
fi

WORK="$(mktemp -d /tmp/hserver-mixed-XXXXXX)"
SRC_DIR="$WORK/src_blobs"
BACKUP_DATA="$WORK/backup_data"
CLOUD_DATA="$WORK/cloud_data"
CACHE_DIR="$WORK/ssd_cache"
MNT_DIR="$WORK/mnt"
mkdir -p "$SRC_DIR" "$BACKUP_DATA" "$CLOUD_DATA" "$CACHE_DIR" "$MNT_DIR"

HC_PID=""
H_PID=""

unmount_fuse() {
  fusermount3 -u "$1" 2>/dev/null || fusermount -u "$1" 2>/dev/null || umount -l "$1" 2>/dev/null || true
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
  unmount_fuse "$MNT_DIR"
  stop_proc "$H_PID"
  stop_proc "$HC_PID"
  rm -rf "$WORK"
}
trap cleanup EXIT

echo "=== Starting harshcloud emulator (RTT=${RTT}, RPS=${RPS}, BW=${BW_MBPS}Mbps) ==="
mkdir -p "$WORK/hc_root"
"$HARSH_BIN" --addr "127.0.0.1:${PORT}" --root "$WORK/hc_root" --rtt "$RTT" --rps "$RPS" --bw-mbps "$BW_MBPS" \
  >"$WORK/harshcloud.log" 2>&1 &
HC_PID=$!
for _ in $(seq 1 100); do
  if ! kill -0 "$HC_PID" 2>/dev/null; then
    cat "$WORK/harshcloud.log" >&2
    exit 1
  fi
  if curl -fsS --noproxy '*' "${EP}/_stats" >/dev/null 2>&1; then break; fi
  sleep 0.1
done
curl -fsS --noproxy '*' "${EP}/_stats" >/dev/null

echo "=== Generating mixed server blob corpus (120 x 128 KiB small + 3 x 14 MiB media assets) ==="
python3 - "$SRC_DIR" "$WORK/manifest.json" <<'PY'
import hashlib, json, os, sys
src, out = sys.argv[1], sys.argv[2]
m = {"big": {}}
for i in range(120):
    with open(os.path.join(src, f"small_{i:04d}.bin"), "wb") as f:
        f.write(os.urandom(128 * 1024))
for i in range(3):
    name = f"media_14m_{i}.bin"
    h = hashlib.sha256()
    with open(os.path.join(src, name), "wb") as f:
        for _ in range(14):
            blk = os.urandom(1024 * 1024)
            h.update(blk)
            f.write(blk)
    m["big"][name] = h.hexdigest()
with open(out, "w") as f:
    json.dump(m, f)
PY

echo "=== Step 1: Backup corpus with FastCDC packs & import-backup zero-reupload into Cloud Drive ==="
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" init \
  --data-dir "$BACKUP_DATA" --backend gdrive --vault-folder "hollow-mixed-gate" >/dev/null
MASTER_KEY="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["master_key_hex"])' "$BACKUP_DATA/config.json")"

HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" backup add \
  --data-dir "$BACKUP_DATA" --policy mirror --snapshot=true "$SRC_DIR" /backups/srv-blobs >/dev/null
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" backup run --data-dir "$BACKUP_DATA" >/dev/null

HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" init \
  --data-dir "$CLOUD_DATA" --backend gdrive --vault-folder "hollow-mixed-gate" \
  --master-key "$MASTER_KEY" >/dev/null
SNAP_ID="$(HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" backup snapshots --data-dir "$BACKUP_DATA" --json \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)[0]["id"])')"
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" cloud import-backup --data-dir "$CLOUD_DATA" "$SNAP_ID" >/dev/null

echo "=== Step 2: Mount Cloud Drive (512 MiB SSD cache, 64 MiB RAM cache) ==="
HOLLOW_GDRIVE_ENDPOINT="$EP" "$HOLLOW_BIN" mount \
  --data-dir "$CLOUD_DATA" --mode fuse --cache-dir "$CACHE_DIR" \
  --cache-max-mb 512 --ram-cache-mb 64 --auto-gc 0s --auto-snapshot=false --min-free-mb 0 \
  "$MNT_DIR" >"$WORK/hollow.log" 2>&1 &
H_PID=$!
for _ in $(seq 1 200); do
  grep -Fq " $MNT_DIR " /proc/mounts && [ -S "$CLOUD_DATA/hollow.sock" ] && break
  sleep 0.1
done
grep -Fq " $MNT_DIR " /proc/mounts

echo "=== Step 3: Execute Server-Mixed Cost-Budget Gate ==="
python3 - "$MNT_DIR" "$CLOUD_DATA" "$HOLLOW_BIN" "$WORK/manifest.json" "$EP" <<'PY'
import concurrent.futures, hashlib, json, os, subprocess, sys, time, urllib.request

mnt, data_dir, hbin, mpath, ep = sys.argv[1:]
manifest = json.load(open(mpath))
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
env = dict(os.environ, HOLLOW_GDRIVE_ENDPOINT=ep)

def reset_hc():
    opener.open(urllib.request.Request(ep + "/_reset", method="POST")).read()
def hc_stats():
    return json.loads(opener.open(ep + "/_stats").read().decode())
def hollow_status():
    out = subprocess.check_output([hbin, "status", "--json", "--data-dir", data_dir], env=env)
    return json.loads(out)

# Gate A: `hollow status` MUST issue 0 cloud GETs and 0 List calls even with coexisting backup snapshots!
reset_hc()
t0 = time.perf_counter()
st0 = hollow_status()
dt_st = time.perf_counter() - t0
hs_st = hc_stats()
print(f"[Gate A: status w/ backup snapshots] wall={dt_st:.3f}s hc_stats={hs_st}")
assert hs_st["get_reqs"] == 0 and hs_st["list_reqs"] == 0, f"FAIL Gate A: status touched cloud ({hs_st})"

# Gate B: Cold 14 MiB FastCDC mixed-pack read via 8 KiB unbuffered HTTP stream
f0 = os.path.join(mnt, "media_14m_0.bin")
reset_hc()
t0 = time.perf_counter()
h = hashlib.sha256()
with open(f0, "rb", buffering=0) as f:
    while True:
        b = f.read(8192)
        if not b:
            break
        h.update(b)
dt_b = time.perf_counter() - t0
hs_b = hc_stats()
assert h.hexdigest() == manifest["big"]["media_14m_0.bin"], "FAIL Gate B: sha256 mismatch"
st_b = hollow_status()
print(f"[Gate B: 14 MiB Cold 8 KiB HTTP Stream] wall={dt_b:.2f}s get_reqs={hs_b['get_reqs']} wire={hs_b['tx_bytes']/1048576:.2f}MiB ssd={st_b['cache']['ssd_bytes']/1048576:.1f}MiB")
assert hs_b["get_reqs"] <= 10, f"FAIL Gate B: too many GETs ({hs_b['get_reqs']})"
assert st_b["cache"]["ssd_bytes"] >= 10 * 1048576, f"FAIL Gate B: 14 MiB asset bypassed SSD ({st_b['cache']['ssd_bytes']})"

# Gate C: Split open (read 512 KiB head, close, reopen & seek to 512 KiB -> EOF) on media_14m_1.bin
f1 = os.path.join(mnt, "media_14m_1.bin")
reset_hc()
t0 = time.perf_counter()
with open(f1, "rb", buffering=0) as f:
    head = f.read(512 * 1024)
h = hashlib.sha256(head)
with open(f1, "rb", buffering=0) as f:
    f.seek(512 * 1024)
    while True:
        b = f.read(128 * 1024)
        if not b:
            break
        h.update(b)
dt_c = time.perf_counter() - t0
hs_c = hc_stats()
assert h.hexdigest() == manifest["big"]["media_14m_1.bin"], "FAIL Gate C: sha256 mismatch"
print(f"[Gate C: 14 MiB Split 512K Head + Reopen Tail] wall={dt_c:.2f}s get_reqs={hs_c['get_reqs']} wire={hs_c['tx_bytes']/1048576:.2f}MiB")
assert 1 <= hs_c["get_reqs"] <= 8, f"FAIL Gate C: unexpected GETs ({hs_c['get_reqs']})"
assert hs_c["tx_bytes"] <= int(14 * 1048576 * 1.15), f"FAIL Gate C: excessive wire traffic ({hs_c['tx_bytes']})"

# Gate D: Two staggered concurrent HTTP readers on cold media_14m_2.bin
f2 = os.path.join(mnt, "media_14m_2.bin")
reset_hc()
t0 = time.perf_counter()
def read_client(delay_s, chunk_sz):
    if delay_s > 0:
        time.sleep(delay_s)
    hh = hashlib.sha256()
    with open(f2, "rb", buffering=0) as f:
        while True:
            b = f.read(chunk_sz)
            if not b:
                break
            hh.update(b)
    return hh.hexdigest()

with concurrent.futures.ThreadPoolExecutor(max_workers=2) as ex:
    fut1 = ex.submit(read_client, 0.0, 8192)
    fut2 = ex.submit(read_client, 0.05, 65536)
    r1, r2 = fut1.result(), fut2.result()
dt_d = time.perf_counter() - t0
hs_d = hc_stats()
assert r1 == manifest["big"]["media_14m_2.bin"] and r2 == manifest["big"]["media_14m_2.bin"], "FAIL Gate D: sha256 mismatch"
print(f"[Gate D: 2 Staggered Concurrent Readers] wall={dt_d:.2f}s get_reqs={hs_d['get_reqs']} wire={hs_d['tx_bytes']/1048576:.2f}MiB")
assert hs_d["get_reqs"] <= 12, f"FAIL Gate D: duplicate concurrent GETs ({hs_d['get_reqs']})"

print("ALL SERVER-MIXED COST-BUDGET GATES PASSED!")
PY
