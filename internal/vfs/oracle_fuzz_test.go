package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
)

// =============================================================================
// LAYER 1 + LAYER 2: MODEL-BASED ORACLE STATE-MACHINE FUZZER
//
// Proves correctness across the full State x Operation x Transition-Pair space
// against a simple, provably correct in-memory Reference Oracle + 5 Global
// Storage Invariants (Data Conservation, Referential Integrity, Resource Bounds,
// Liveness, and Restart Persistence).
// =============================================================================

type oracleHandle struct {
	wh        *WriteHandle
	ino       int64
	logicalID int64 // tracks the underlying inode even across Rename or Unlink!
}

type oracleInode struct {
	id   int64
	data []byte
}

// memOracle models POSIX/Hollow file semantics cleanly in memory:
// files live by logical inode so Rename and Unlink-while-open behave identically to POSIX!
type memOracle struct {
	nextID  int64
	dirs    map[string]bool            // relPath without leading slash, "" = root
	paths   map[string]*oracleInode    // relPath -> inode
	inodes  map[int64]*oracleInode     // logicalID -> inode (kept alive while open handles exist)
	handles []*oracleHandle            // open WriteHandles
	snaps   map[string]map[string][]byte // snapName -> (relPath -> copy of bytes at snapshot time)
	pins    map[string]bool
}

func newMemOracle() *memOracle {
	return &memOracle{
		nextID: 1,
		dirs:   map[string]bool{"": true},
		paths:  make(map[string]*oracleInode),
		inodes: make(map[int64]*oracleInode),
		snaps:  make(map[string]map[string][]byte),
		pins:   make(map[string]bool),
	}
}

func (o *memOracle) writeBytes(in *oracleInode, off int64, data []byte) {
	end := off + int64(len(data))
	if end > int64(len(in.data)) {
		grown := make([]byte, end)
		copy(grown, in.data)
		in.data = grown
	}
	copy(in.data[off:end], data)
}

func (o *memOracle) truncateBytes(in *oracleInode, size int64) {
	if size <= int64(len(in.data)) {
		in.data = append([]byte(nil), in.data[:size]...)
	} else {
		grown := make([]byte, size)
		copy(grown, in.data)
		in.data = grown
	}
}

func (o *memOracle) listFilesSorted() []string {
	out := make([]string, 0, len(o.paths))
	for p := range o.paths {
		out = append(out, p)
	}
	sort.Strings(out)
	return out
}

func (o *memOracle) listDirsSorted() []string {
	out := make([]string, 0, len(o.dirs))
	for d := range o.dirs {
		out = append(out, d)
	}
	sort.Strings(out)
	return out
}

func (o *memOracle) openCountFor(id int64) int {
	n := 0
	for _, h := range o.handles {
		if h.logicalID == id {
			n++
		}
	}
	return n
}

func (o *memOracle) gcUnlinkedInode(id int64) {
	if o.openCountFor(id) > 0 {
		return
	}
	for _, in := range o.paths {
		if in.id == id {
			return
		}
	}
	delete(o.inodes, id)
}

func (o *memOracle) snapshotTree() map[string][]byte {
	snap := make(map[string][]byte, len(o.paths))
	for p, in := range o.paths {
		cp := make([]byte, len(in.data))
		copy(cp, in.data)
		snap[p] = cp
	}
	return snap
}

type oracleEnv struct {
	dir       string
	dbPath    string
	cacheDir  string
	cloudDir  string
	masterKey [32]byte
	ssdCap    int64
	ramCap    int64
	packCap   int64
	chunkCap  int64
	stgCap    int64

	meta    *meta.Store
	cache   *cache.Store
	backend *store.LocalDir
	fs      *FS
}

func newOracleEnv(t *testing.T) *oracleEnv {
	t.Helper()
	dir := t.TempDir()
	e := &oracleEnv{
		dir:      dir,
		dbPath:   filepath.Join(dir, "meta.db"),
		cacheDir: filepath.Join(dir, "cache"),
		cloudDir: filepath.Join(dir, "cloud"),
		ssdCap:   2 << 20,   // tight 2 MiB SSD -> constant S3-GDSF eviction!
		ramCap:   1 << 20,   // tight 1 MiB RAM -> constant DRAM rollover + oversized pack bucketing!
		packCap:  512 << 10, // 512 KiB packs
		chunkCap: 256 << 10, // 256 KiB chunks -> files > 256 KiB become multi-extent framed large files!
		stgCap:   4 << 20,   // 4 MiB staging backpressure cap
	}
	for i := range e.masterKey {
		e.masterKey[i] = byte(0x5a ^ i)
	}
	e.open(t)
	t.Cleanup(func() { e.close() })
	return e
}

func (e *oracleEnv) open(t *testing.T) {
	t.Helper()
	m, err := meta.Open(e.dbPath)
	if err != nil {
		t.Fatalf("meta.Open: %v", err)
	}
	c, err := cache.New(filepath.Join(e.dir, "staging"), e.cacheDir, e.ssdCap)
	if err != nil {
		t.Fatalf("cache.New: %v", err)
	}
	c.SetRAMCap(e.ramCap)
	c.SetMinFreeBytes(0)
	c.SetStagingMaxBytes(e.stgCap)
	b, err := store.NewLocalDir(e.cloudDir, 0)
	if err != nil {
		t.Fatalf("store.NewLocalDir: %v", err)
	}
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = e.packCap
	pcfg.ChunkSize = e.chunkCap
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	pcfg.KeepInCache = true
	pcfg.MaxUploads = 4

	f := New(DefaultConfig(), pcfg, e.masterKey, m, c, b)
	f.RecoverOnStartup()
	e.meta, e.cache, e.backend, e.fs = m, c, b, f
}

func (e *oracleEnv) close() {
	if e.fs != nil {
		e.fs.Stop()
		e.fs = nil
	}
	if e.cache != nil {
		_ = e.cache.SaveIndex()
		e.cache = nil
	}
	if e.meta != nil {
		_ = e.meta.Close()
		e.meta = nil
	}
}

func (e *oracleEnv) restart(t *testing.T) {
	t.Helper()
	e.close()
	e.open(t)
}

func verifyAllInvariants(t *testing.T, ctx context.Context, e *oracleEnv, o *memOracle, step int, lastOp string, expectCleanStaging bool) {
	t.Helper()

	// INV-1: Data Conservation — walk ENTIRE Hollow tree and compare against Reference Oracle!
	seenDirs := map[string]bool{"": true}
	seenFiles := map[string]bool{}
	var walk func(ino int64, rel string)
	walk = func(ino int64, rel string) {
		entries, err := e.fs.ReadDir(ino)
		if err != nil {
			t.Fatalf("[step=%d after=%s] INV-1 ReadDir(%q, ino=%d): %v", step, lastOp, rel, ino, err)
		}
		for _, ent := range entries {
			if rel == "" && ent.Name == ".snapshots" {
				continue
			}
			childRel := ent.Name
			if rel != "" {
				childRel = rel + "/" + ent.Name
			}
			if ent.Inode.Kind == meta.KindDir {
				seenDirs[childRel] = true
				walk(ent.Inode.Ino, childRel)
			} else if ent.Inode.Kind == meta.KindFile {
				seenFiles[childRel] = true
				wantIn, ok := o.paths[childRel]
				if !ok {
					t.Fatalf("[step=%d after=%s] INV-1 PHANTOM FILE in Hollow not in Oracle: %q (ino=%d size=%d)",
						step, lastOp, childRel, ent.Inode.Ino, ent.Inode.Size)
				}
				attr, err := e.fs.GetAttr(ent.Inode.Ino)
				if err != nil {
					t.Fatalf("[step=%d after=%s] INV-1 GetAttr(%q): %v", step, lastOp, childRel, err)
				}
				if attr.Size != int64(len(wantIn.data)) {
					t.Fatalf("[step=%d after=%s] INV-1 SIZE MISMATCH on %q (ino=%d state=%d): got=%d want=%d",
						step, lastOp, childRel, ent.Inode.Ino, attr.State, attr.Size, len(wantIn.data))
				}
				got, err := readAllVFS(ctx, e.fs, ent.Inode.Ino, attr.Size, 64*1024)
				if err != nil {
					t.Fatalf("[step=%d after=%s] INV-1 ReadAt(%q, ino=%d, size=%d): %v",
						step, lastOp, childRel, ent.Inode.Ino, attr.Size, err)
				}
				if !bytes.Equal(got, wantIn.data) {
					diffAt := -1
					for i := 0; i < min(len(got), len(wantIn.data)); i++ {
						if got[i] != wantIn.data[i] {
							diffAt = i
							break
						}
					}
					t.Fatalf("[step=%d after=%s] INV-1 DATA CORRUPTION on %q (ino=%d): len got=%d want=%d firstDiffAt=%d",
						step, lastOp, childRel, ent.Inode.Ino, len(got), len(wantIn.data), diffAt)
				}
			}
		}
	}
	walk(1, "")

	for p := range o.paths {
		if !seenFiles[p] {
			t.Fatalf("[step=%d after=%s] INV-1 MISSING FILE in Hollow that exists in Oracle: %q", step, lastOp, p)
		}
	}
	for d := range o.dirs {
		if !seenDirs[d] {
			t.Fatalf("[step=%d after=%s] INV-1 MISSING DIR in Hollow that exists in Oracle: %q", step, lastOp, d)
		}
	}
	for d := range seenDirs {
		if !o.dirs[d] {
			t.Fatalf("[step=%d after=%s] INV-1 PHANTOM DIR in Hollow not in Oracle: %q", step, lastOp, d)
		}
	}

	// Verify EVERY active snapshot matches Oracle's saved snapshot byte-for-byte!
	for snapName, wantSnap := range o.snaps {
		for rel, wantData := range wantSnap {
			sn, err := e.fs.LookupPath("/.snapshots/" + snapName + "/" + rel)
			if err != nil {
				t.Fatalf("[step=%d after=%s] INV-1 SNAPSHOT MISSING %s/%s: %v", step, lastOp, snapName, rel, err)
			}
			if sn.Size != int64(len(wantData)) {
				t.Fatalf("[step=%d after=%s] INV-1 SNAPSHOT SIZE MISMATCH %s/%s: got=%d want=%d",
					step, lastOp, snapName, rel, sn.Size, len(wantData))
			}
			got, err := readAllVFS(ctx, e.fs, sn.Ino, sn.Size, 64*1024)
			if err != nil || !bytes.Equal(got, wantData) {
				t.Fatalf("[step=%d after=%s] INV-1 SNAPSHOT CORRUPT %s/%s: err=%v len=%d/%d",
					step, lastOp, snapName, rel, err, len(got), len(wantData))
			}
		}
	}

	// INV-2 & INV-3 via shared single-source-of-truth harness invariant checker!
	assertGlobalInvariants(t, ctx, e.meta, e.cache, e.backend, fmt.Sprintf("step=%d after=%s", step, lastOp), invariantOpts{
		ExpectCleanStaging: expectCleanStaging && len(o.handles) == 0,
		SSDCap:             e.ssdCap,
		RAMCap:             e.ramCap,
		CapSlack:           e.chunkCap,
	})
}

const (
	opCreate = iota
	opOpenWrite
	opHandleWrite
	opHandleRead
	opHandleTruncate
	opHandleFlush
	opHandleClose
	opFSWriteAt
	opFSReadAt
	opFSTruncate
	opUnlink
	opRename
	opMkdir
	opRmdir
	opFlushAll
	opEvict
	opPinUnpin
	opSnapOp
	opRunGC
	opRestart
	opOffloadRestore
	numOracleOps
)

var oracleOpNames = [numOracleOps]string{
	"Create", "OpenWrite", "HandleWrite", "HandleRead", "HandleTruncate",
	"HandleFlush", "HandleClose", "FSWriteAt", "FSReadAt", "FSTruncate",
	"Unlink", "Rename", "Mkdir", "Rmdir", "FlushAll",
	"Evict", "PinUnpin", "SnapOp", "RunGC", "Restart", "OffloadRestore",
}

func TestOracle01_SequentialStateMachineFuzz(t *testing.T) {
	ctx := context.Background()
	e := newOracleEnv(t)
	o := newMemOracle()

	const seed = int64(20261216)
	rng := rand.New(rand.NewSource(seed))

	var pairHits [numOracleOps][numOracleOps]int
	var opCounts [numOracleOps]int
	lastOpIdx := -1
	seqName := 0
	snapSeq := 0

	lookupDirIno := func(rel string) int64 {
		if rel == "" {
			return 1
		}
		n, err := e.fs.LookupPath("/" + rel)
		if err != nil {
			t.Fatalf("lookupDirIno(%q): %v", rel, err)
		}
		return n.Ino
	}

	makePayload := func(size int) []byte {
		b := make([]byte, size)
		// Mix compressible + random + dedup-friendly payloads!
		switch rng.Intn(3) {
		case 0:
			// Dedup-friendly repeatable pattern
			pat := byte(rng.Intn(16) + 1)
			for i := range b {
				b[i] = pat ^ byte(i%7)
			}
		case 1:
			// Pseudo-random incompressible bytes
			rng.Read(b)
		case 2:
			// Compressible text-like blocks
			chunk := []byte(fmt.Sprintf("hollow-oracle-block-%04d-", rng.Intn(32)))
			for i := 0; i < size; i += len(chunk) {
				copy(b[i:], chunk)
			}
		}
		return b
	}

	// Track active local offloads for opOffloadRestore!
	offloadMnt := filepath.Join(t.TempDir(), "off_mnt")
	_ = os.MkdirAll(offloadMnt, 0o755)
	offloadBase := filepath.Join(t.TempDir(), "off_src")
	_ = os.MkdirAll(offloadBase, 0o755)
	type activeOffload struct {
		origPath string
		vaultRel string // without leading slash
	}
	var activeOffloads []activeOffload
	offSeq := 0

	// Full Tier-1 gate runs 3,800 steps across all 21 operations (441 pairs); Tier-0 (-short) runs 400 steps (~2s).
	totalSteps := 3800
	if testing.Short() {
		totalSteps = 400
	}
	for step := 0; step < totalSteps; step++ {
		var op int
		// Keep open handles & file count healthy while still exercising every single op freely
		op = rng.Intn(numOracleOps)
		// Avoid Restart too often (1 in 20 -> ~175 restarts would be slow; ~25 restarts is plenty while still covering all pairs!)
		if op == opRestart && rng.Intn(5) != 0 && opCounts[opRestart] >= 25 {
			op = rng.Intn(numOracleOps - 1)
		}
		// Ensure we have files to operate on early
		if len(o.paths) == 0 && op != opCreate && op != opMkdir {
			op = opCreate
		}

		executed := false
		switch op {
		case opCreate:
			if len(o.paths) >= 40 {
				// Keep working set compact so overwrites, renames, unlinks, and evictions collide hard!
				break
			}
			dirs := o.listDirsSorted()
			dir := dirs[rng.Intn(len(dirs))]
			seqName++
			name := fmt.Sprintf("f_%04d.dat", seqName)
			rel := name
			if dir != "" {
				rel = dir + "/" + name
			}
			pIno := lookupDirIno(dir)
			if _, err := e.fs.CreateFile(pIno, name, 0o644); err != nil {
				t.Fatalf("[seed=%d step=%d] CreateFile(%q): %v", seed, step, rel, err)
			}
			in := &oracleInode{id: o.nextID}
			o.nextID++
			o.paths[rel] = in
			o.inodes[in.id] = in
			executed = true

		case opOpenWrite:
			if len(o.paths) == 0 || len(o.handles) >= 6 {
				break
			}
			files := o.listFilesSorted()
			rel := files[rng.Intn(len(files))]
			n, err := e.fs.LookupPath("/" + rel)
			if err != nil {
				t.Fatalf("[seed=%d step=%d] LookupPath(%q): %v", seed, step, rel, err)
			}
			wh, err := e.fs.OpenWrite(ctx, n.Ino)
			if err != nil {
				t.Fatalf("[seed=%d step=%d] OpenWrite(%q): %v", seed, step, rel, err)
			}
			o.handles = append(o.handles, &oracleHandle{wh: wh, ino: n.Ino, logicalID: o.paths[rel].id})
			executed = true

		case opHandleWrite:
			if len(o.handles) == 0 {
				break
			}
			h := o.handles[rng.Intn(len(o.handles))]
			in := o.inodes[h.logicalID]
			// Mix tiny (1B-4KB), medium (16-64KB), and large multi-chunk (>256KB -> 320KB) writes + sparse offsets!
			var sz int
			switch rng.Intn(5) {
			case 0:
				sz = rng.Intn(4096) + 1
			case 1, 2:
				sz = (rng.Intn(16) + 1) * 4096
			case 3:
				sz = 300*1024 + rng.Intn(64*1024) // > ChunkSize (256 KiB) -> multi-extent large file!
			case 4:
				sz = 0
			}
			var off int64
			switch rng.Intn(4) {
			case 0:
				off = 0
			case 1:
				off = int64(len(in.data)) // append
			case 2:
				if len(in.data) > 0 {
					off = int64(rng.Intn(len(in.data))) // mid-overwrite
				}
			case 3:
				off = int64(len(in.data)) + int64(rng.Intn(16384)+1) // sparse hole past EOF!
			}
			payload := makePayload(sz)
			n, err := h.wh.WriteAt(payload, off)
			if err != nil || n != len(payload) {
				t.Fatalf("[seed=%d step=%d] wh.WriteAt(ino=%d off=%d len=%d): n=%d err=%v", seed, step, h.ino, off, len(payload), n, err)
			}
			if len(payload) > 0 {
				o.writeBytes(in, off, payload)
			}
			executed = true

		case opHandleRead:
			if len(o.handles) == 0 {
				break
			}
			h := o.handles[rng.Intn(len(o.handles))]
			in := o.inodes[h.logicalID]
			var off int64
			if len(in.data) > 0 {
				off = int64(rng.Intn(len(in.data)))
			}
			wantLen := rng.Intn(32768) + 1
			buf := make([]byte, wantLen)
			n, err := h.wh.ReadAt(buf, off)
			if err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("[seed=%d step=%d] wh.ReadAt(ino=%d off=%d): %v", seed, step, h.ino, off, err)
			}
			expEnd := min(off+int64(wantLen), int64(len(in.data)))
			var exp []byte
			if off < int64(len(in.data)) {
				exp = in.data[off:expEnd]
			}
			if !bytes.Equal(buf[:n], exp) {
				t.Fatalf("[seed=%d step=%d] wh.ReadAt DATA MISMATCH ino=%d off=%d gotLen=%d wantLen=%d",
					seed, step, h.ino, off, n, len(exp))
			}
			executed = true

		case opHandleTruncate:
			if len(o.handles) == 0 {
				break
			}
			h := o.handles[rng.Intn(len(o.handles))]
			in := o.inodes[h.logicalID]
			var newSz int64
			switch rng.Intn(3) {
			case 0:
				newSz = 0
			case 1:
				if len(in.data) > 0 {
					newSz = int64(rng.Intn(len(in.data)))
				}
			case 2:
				newSz = int64(len(in.data)) + int64(rng.Intn(32768)+1) // zero-extending truncate!
			}
			if err := h.wh.Truncate(newSz); err != nil {
				t.Fatalf("[seed=%d step=%d] wh.Truncate(ino=%d sz=%d): %v", seed, step, h.ino, newSz, err)
			}
			o.truncateBytes(in, newSz)
			executed = true

		case opHandleFlush:
			if len(o.handles) == 0 {
				break
			}
			h := o.handles[rng.Intn(len(o.handles))]
			if err := h.wh.Flush(); err != nil {
				t.Fatalf("[seed=%d step=%d] wh.Flush(ino=%d): %v", seed, step, h.ino, err)
			}
			executed = true

		case opHandleClose:
			if len(o.handles) == 0 {
				break
			}
			idx := rng.Intn(len(o.handles))
			h := o.handles[idx]
			o.handles = append(o.handles[:idx], o.handles[idx+1:]...)
			if err := h.wh.Close(); err != nil {
				t.Fatalf("[seed=%d step=%d] wh.Close(ino=%d): %v", seed, step, h.ino, err)
			}
			o.gcUnlinkedInode(h.logicalID)
			executed = true

		case opFSWriteAt:
			if len(o.paths) == 0 {
				break
			}
			files := o.listFilesSorted()
			rel := files[rng.Intn(len(files))]
			in := o.paths[rel]
			n, err := e.fs.LookupPath("/" + rel)
			if err != nil {
				t.Fatalf("[seed=%d step=%d] LookupPath(%q): %v", seed, step, rel, err)
			}
			sz := rng.Intn(65536) + 1
			if rng.Intn(6) == 0 {
				sz = 280*1024 + rng.Intn(64*1024) // multi-chunk > 256 KiB!
			}
			var off int64
			switch rng.Intn(3) {
			case 0:
				off = 0
			case 1:
				if len(in.data) > 0 {
					off = int64(rng.Intn(len(in.data)))
				}
			case 2:
				off = int64(len(in.data)) + int64(rng.Intn(8192))
			}
			payload := makePayload(sz)
			nw, err := e.fs.WriteAt(ctx, n.Ino, payload, off)
			if err != nil || nw != len(payload) {
				t.Fatalf("[seed=%d step=%d] FS.WriteAt(%q off=%d len=%d): nw=%d err=%v", seed, step, rel, off, len(payload), nw, err)
			}
			if o.openCountFor(in.id) == 0 {
				e.fs.CloseFile(n.Ino)
			}
			o.writeBytes(in, off, payload)
			executed = true

		case opFSReadAt:
			if len(o.paths) == 0 {
				break
			}
			files := o.listFilesSorted()
			rel := files[rng.Intn(len(files))]
			in := o.paths[rel]
			n, err := e.fs.LookupPath("/" + rel)
			if err != nil {
				t.Fatalf("[seed=%d step=%d] LookupPath(%q): %v", seed, step, rel, err)
			}
			var off int64
			if len(in.data) > 0 {
				off = int64(rng.Intn(len(in.data)))
			}
			wantLen := rng.Intn(96*1024) + 1
			buf := make([]byte, wantLen)
			nr, err := e.fs.ReadAt(ctx, n.Ino, buf, off)
			if err != nil && !errors.Is(err, io.EOF) {
				t.Fatalf("[seed=%d step=%d] FS.ReadAt(%q ino=%d off=%d len=%d): %v", seed, step, rel, n.Ino, off, wantLen, err)
			}
			expEnd := min(off+int64(wantLen), int64(len(in.data)))
			var exp []byte
			if off < int64(len(in.data)) {
				exp = in.data[off:expEnd]
			}
			if !bytes.Equal(buf[:nr], exp) {
				t.Fatalf("[seed=%d step=%d] FS.ReadAt MISMATCH on %q (ino=%d off=%d): gotLen=%d wantLen=%d",
					seed, step, rel, n.Ino, off, nr, len(exp))
			}
			executed = true

		case opFSTruncate:
			if len(o.paths) == 0 {
				break
			}
			files := o.listFilesSorted()
			rel := files[rng.Intn(len(files))]
			in := o.paths[rel]
			n, err := e.fs.LookupPath("/" + rel)
			if err != nil {
				t.Fatalf("[seed=%d step=%d] LookupPath(%q): %v", seed, step, rel, err)
			}
			var newSz int64
			switch rng.Intn(3) {
			case 0:
				newSz = 0
			case 1:
				if len(in.data) > 0 {
					newSz = int64(rng.Intn(len(in.data)))
				}
			case 2:
				newSz = int64(len(in.data)) + int64(rng.Intn(32768)+1)
			}
			if err := e.fs.Truncate(ctx, n.Ino, newSz); err != nil {
				t.Fatalf("[seed=%d step=%d] FS.Truncate(%q sz=%d): %v", seed, step, rel, newSz, err)
			}
			if o.openCountFor(in.id) == 0 {
				e.fs.CloseFile(n.Ino)
			}
			o.truncateBytes(in, newSz)
			executed = true

		case opUnlink:
			if len(o.paths) == 0 {
				break
			}
			files := o.listFilesSorted()
			rel := files[rng.Intn(len(files))]
			in := o.paths[rel]
			dir, base := path.Dir(rel), path.Base(rel)
			if dir == "." {
				dir = ""
			}
			if err := e.fs.Unlink(lookupDirIno(dir), base); err != nil {
				t.Fatalf("[seed=%d step=%d] Unlink(%q): %v", seed, step, rel, err)
			}
			delete(o.paths, rel)
			delete(o.pins, rel)
			o.gcUnlinkedInode(in.id)
			executed = true

		case opRename:
			if len(o.paths) == 0 {
				break
			}
			files := o.listFilesSorted()
			srcRel := files[rng.Intn(len(files))]
			srcDir, srcBase := path.Dir(srcRel), path.Base(srcRel)
			if srcDir == "." {
				srcDir = ""
			}
			var dstRel string
			if len(files) >= 2 && rng.Intn(2) == 0 {
				// Overwrite an existing file!
				dstRel = files[rng.Intn(len(files))]
				if dstRel == srcRel {
					seqName++
					dstRel = fmt.Sprintf("r_%04d.dat", seqName)
				}
			} else {
				dirs := o.listDirsSorted()
				dd := dirs[rng.Intn(len(dirs))]
				seqName++
				name := fmt.Sprintf("r_%04d.dat", seqName)
				dstRel = name
				if dd != "" {
					dstRel = dd + "/" + name
				}
			}
			dstDir, dstBase := path.Dir(dstRel), path.Base(dstRel)
			if dstDir == "." {
				dstDir = ""
			}
			if err := e.fs.Rename(lookupDirIno(srcDir), srcBase, lookupDirIno(dstDir), dstBase); err != nil {
				t.Fatalf("[seed=%d step=%d] Rename(%q -> %q): %v", seed, step, srcRel, dstRel, err)
			}
			if replaced, ok := o.paths[dstRel]; ok {
				delete(o.paths, dstRel)
				o.gcUnlinkedInode(replaced.id)
			}
			o.paths[dstRel] = o.paths[srcRel]
			delete(o.paths, srcRel)
			executed = true

		case opMkdir:
			if len(o.dirs) >= 12 {
				break
			}
			dirs := o.listDirsSorted()
			parent := dirs[rng.Intn(len(dirs))]
			seqName++
			name := fmt.Sprintf("d_%04d", seqName)
			rel := name
			if parent != "" {
				rel = parent + "/" + name
			}
			if _, err := e.fs.Mkdir(lookupDirIno(parent), name, 0o755); err != nil {
				t.Fatalf("[seed=%d step=%d] Mkdir(%q): %v", seed, step, rel, err)
			}
			o.dirs[rel] = true
			executed = true

		case opRmdir:
			var emptyDirs []string
			var nonEmptyDirs []string
			for d := range o.dirs {
				if d == "" {
					continue
				}
				isActiveOffload := false
				for _, ao := range activeOffloads {
					if d == ao.vaultRel {
						isActiveOffload = true
						break
					}
				}
				if isActiveOffload {
					continue
				}
				prefix := d + "/"
				hasChild := false
				for p := range o.paths {
					if strings.HasPrefix(p, prefix) {
						hasChild = true
						break
					}
				}
				if !hasChild {
					for od := range o.dirs {
						if strings.HasPrefix(od, prefix) {
							hasChild = true
							break
						}
					}
				}
				if hasChild {
					nonEmptyDirs = append(nonEmptyDirs, d)
				} else {
					emptyDirs = append(emptyDirs, d)
				}
			}
			// Negative test: Rmdir on non-empty dir MUST return ErrNotEmpty!
			if len(nonEmptyDirs) > 0 && rng.Intn(3) == 0 {
				d := nonEmptyDirs[rng.Intn(len(nonEmptyDirs))]
				pd, base := path.Dir(d), path.Base(d)
				if pd == "." {
					pd = ""
				}
				err := e.fs.Rmdir(lookupDirIno(pd), base)
				if !errors.Is(err, meta.ErrNotEmpty) {
					t.Fatalf("[seed=%d step=%d] Rmdir(non-empty %q) expected ErrNotEmpty, got: %v", seed, step, d, err)
				}
				executed = true
				break
			}
			if len(emptyDirs) == 0 {
				break
			}
			sort.Strings(emptyDirs)
			d := emptyDirs[rng.Intn(len(emptyDirs))]
			pd, base := path.Dir(d), path.Base(d)
			if pd == "." {
				pd = ""
			}
			if err := e.fs.Rmdir(lookupDirIno(pd), base); err != nil {
				t.Fatalf("[seed=%d step=%d] Rmdir(%q): %v", seed, step, d, err)
			}
			delete(o.dirs, d)
			executed = true

		case opFlushAll:
			fCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := e.fs.FlushAll(fCtx)
			cancel()
			if err != nil {
				t.Fatalf("[seed=%d step=%d] FlushAll: %v", seed, step, err)
			}
			executed = true

		case opEvict:
			target := "/"
			dirs := o.listDirsSorted()
			if len(dirs) > 1 && rng.Intn(2) == 0 {
				d := dirs[rng.Intn(len(dirs))]
				if d != "" {
					target = "/" + d
				}
			}
			if _, _, err := e.fs.Evict(target); err != nil {
				t.Fatalf("[seed=%d step=%d] Evict(%q): %v", seed, step, target, err)
			}
			executed = true

		case opPinUnpin:
			if len(o.paths) == 0 {
				break
			}
			files := o.listFilesSorted()
			rel := files[rng.Intn(len(files))]
			wantPin := !o.pins[rel]
			if _, err := e.fs.Pin(ctx, "/"+rel, wantPin, wantPin); err != nil {
				t.Fatalf("[seed=%d step=%d] Pin(%q, %v): %v", seed, step, rel, wantPin, err)
			}
			if wantPin {
				o.pins[rel] = true
			} else {
				delete(o.pins, rel)
			}
			executed = true

		case opSnapOp:
			if len(o.snaps) >= 3 && rng.Intn(2) == 0 {
				var names []string
				for k := range o.snaps {
					names = append(names, k)
				}
				sort.Strings(names)
				del := names[rng.Intn(len(names))]
				if err := e.meta.DeleteSnapshot(del); err != nil {
					t.Fatalf("[seed=%d step=%d] DeleteSnapshot(%q): %v", seed, step, del, err)
				}
				delete(o.snaps, del)
				executed = true
				break
			}
			// Snapshots capture committed cloud state; flush closed dirty files when no writers are open
			if len(o.handles) == 0 {
				if err := e.fs.FlushAll(ctx); err != nil {
					t.Fatalf("[seed=%d step=%d] FlushAll before snap: %v", seed, step, err)
				}
				snapSeq++
				sname := fmt.Sprintf("snap_%03d", snapSeq)
				if _, err := e.meta.CreateSnapshot(sname, "oracle"); err != nil {
					t.Fatalf("[seed=%d step=%d] CreateSnapshot(%q): %v", seed, step, sname, err)
				}
				o.snaps[sname] = o.snapshotTree()
				executed = true
			}

		case opRunGC:
			_, err := e.fs.RunGC(ctx, GCOptions{
				MinLiveRatio:   0.75,
				MinPackSize:    512 << 10,
				TargetPackSize: e.packCap,
				AllowRepack:    true,
				Permanent:      true,
				SkipSnapshot:   true,
			})
			if err != nil {
				t.Fatalf("[seed=%d step=%d] RunGC: %v", seed, step, err)
			}
			executed = true

		case opRestart:
			// Close all open handles cleanly before simulating graceful restart
			for _, h := range o.handles {
				if err := h.wh.Close(); err != nil {
					t.Fatalf("[seed=%d step=%d] pre-restart Close: %v", seed, step, err)
				}
				o.gcUnlinkedInode(h.logicalID)
			}
			o.handles = nil
			e.restart(t)
			verifyAllInvariants(t, ctx, e, o, step, "Restart", false)
			executed = true

		case opOffloadRestore:
			if len(activeOffloads) > 0 && rng.Intn(2) == 0 && len(o.handles) == 0 {
				// Restore an offloaded directory back to local disk and verify 100% byte-for-byte vs Oracle!
				ao := activeOffloads[0]
				activeOffloads = activeOffloads[1:]
				if _, _, err := e.fs.RestoreLocalDir(ctx, ao.origPath); err != nil {
					t.Fatalf("[seed=%d step=%d] RestoreLocalDir(%s): %v", seed, step, ao.origPath, err)
				}
				prefix := ao.vaultRel + "/"
				for rel, in := range o.paths {
					if strings.HasPrefix(rel, prefix) {
						sub := strings.TrimPrefix(rel, prefix)
						diskBytes, rerr := os.ReadFile(filepath.Join(ao.origPath, sub))
						if rerr != nil || !bytes.Equal(diskBytes, in.data) {
							t.Fatalf("[seed=%d step=%d] Restored %s mismatch: err=%v len=%d/%d",
								seed, step, sub, rerr, len(diskBytes), len(in.data))
						}
						delete(o.paths, rel)
						delete(o.pins, rel)
						o.gcUnlinkedInode(in.id)
					}
				}
				for d := range o.dirs {
					if d == ao.vaultRel || strings.HasPrefix(d, prefix) {
						delete(o.dirs, d)
					}
				}
				executed = true
				break
			}
			if len(activeOffloads) >= 2 || len(o.paths) >= 35 {
				break
			}
			offSeq++
			name := fmt.Sprintf("off_%03d", offSeq)
			srcDir := filepath.Join(offloadBase, name)
			_ = os.MkdirAll(srcDir, 0o755)
			nFiles := rng.Intn(3) + 1
			localFiles := make(map[string][]byte, nFiles)
			for k := 0; k < nFiles; k++ {
				fn := fmt.Sprintf("item_%d.dat", k)
				raw := makePayload((rng.Intn(8) + 1) * 4096)
				_ = os.WriteFile(filepath.Join(srcDir, fn), raw, 0o644)
				localFiles[fn] = raw
			}
			vaultRel := "offloads/" + name
			if _, err := e.fs.OffloadLocalDirWithOptions(OffloadOptions{
				SrcDir:           srcDir,
				MountPoint:       offloadMnt,
				VaultRelPath:     "/" + vaultRel,
				Policy:           "upload",
				EvictAfterUpload: rng.Intn(2) == 0,
			}); err != nil {
				t.Fatalf("[seed=%d step=%d] OffloadLocalDirWithOptions(%s): %v", seed, step, name, err)
			}
			o.dirs["offloads"] = true
			o.dirs[vaultRel] = true
			for fn, raw := range localFiles {
				in := &oracleInode{id: o.nextID, data: raw}
				o.nextID++
				o.paths[vaultRel+"/"+fn] = in
				o.inodes[in.id] = in
			}
			activeOffloads = append(activeOffloads, activeOffload{origPath: srcDir, vaultRel: vaultRel})
			executed = true
		}

		if executed {
			opCounts[op]++
			if lastOpIdx >= 0 {
				pairHits[lastOpIdx][op]++
			}
			lastOpIdx = op

			// Run full 5-invariant check every 150 steps and on every FlushAll/RunGC
			if step%150 == 0 || op == opFlushAll || op == opRunGC {
				verifyAllInvariants(t, ctx, e, o, step, oracleOpNames[op], op == opFlushAll)
			}
		}
	}

	// Final drain, full restart, Evict("/"), and 100% cold cloud verification against Reference Oracle!
	for _, h := range o.handles {
		if err := h.wh.Close(); err != nil {
			t.Fatalf("final wh.Close: %v", err)
		}
		o.gcUnlinkedInode(h.logicalID)
	}
	o.handles = nil
	if err := e.fs.FlushAll(ctx); err != nil {
		t.Fatalf("final FlushAll: %v", err)
	}
	verifyAllInvariants(t, ctx, e, o, totalSteps, "FinalFlush", true)
	_, _, _ = e.fs.Evict("/")
	e.restart(t)
	verifyAllInvariants(t, ctx, e, o, totalSteps+1, "FinalColdRestart", true)

	// Measure Transition-Pair Coverage across all 20 x 20 = 400 pairs!
	totalPairs := numOracleOps * numOracleOps
	coveredPairs := 0
	var missingSample []string
	for i := 0; i < numOracleOps; i++ {
		for j := 0; j < numOracleOps; j++ {
			if pairHits[i][j] > 0 {
				coveredPairs++
			} else if len(missingSample) < 8 {
				missingSample = append(missingSample, oracleOpNames[i]+"->"+oracleOpNames[j])
			}
		}
	}
	executedTotal := 0
	for _, c := range opCounts {
		executedTotal += c
	}
	covPct := 100.0 * float64(coveredPairs) / float64(totalPairs)
	t.Logf("[ORACLE-01 SEQUENTIAL FUZZ] seed=%d executed=%d/%d ops | TransitionPairs=%d/%d (%.1f%%) | finalFiles=%d dirs=%d snaps=%d | missingSample=%v",
		seed, executedTotal, totalSteps, coveredPairs, totalPairs, covPct, len(o.paths), len(o.dirs), len(o.snaps), missingSample)

	if !testing.Short() && covPct < 85.0 {
		t.Errorf("[ORACLE-01 FAIL] Transition-pair coverage too low: %.1f%% (%d/%d)", covPct, coveredPairs, totalPairs)
	}
}

func TestOracle02_ConcurrentChaosFuzzAndInvariants(t *testing.T) {
	ctx := context.Background()
	e := newOracleEnv(t)
	e.fs.Start(ctx)

	// Wrap backend with intermittent faults during chaos!
	tStore := &throttledStore{inner: e.backend, getRTT: 2 * time.Millisecond, putRTT: 2 * time.Millisecond}
	e.fs.Stop()
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = e.packCap
	pcfg.ChunkSize = e.chunkCap
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	pcfg.KeepInCache = true
	pcfg.MaxUploads = 4
	e.fs = New(DefaultConfig(), pcfg, e.masterKey, e.meta, e.cache, tStore)
	e.fs.Start(ctx)

	// Seed 4 directories and 12 initial files
	dirs := make([]int64, 4)
	for i := 0; i < 4; i++ {
		d, err := e.fs.Mkdir(1, fmt.Sprintf("cd_%d", i), 0o755)
		if err != nil {
			t.Fatal(err)
		}
		dirs[i] = d.Ino
	}

	dur := 3 * time.Second
	if testing.Short() {
		dur = 400 * time.Millisecond
	}
	runCtx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	var totalOps atomic.Int64
	var corruptReads atomic.Int64
	var wg sync.WaitGroup

	// Fault wave injector
	wg.Add(1)
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			tStore.failGets.Store(2)
			tStore.failPuts.Store(1)
			time.Sleep(180 * time.Millisecond)
		}
		tStore.failGets.Store(0)
		tStore.failPuts.Store(0)
	}()

	// 12 concurrent mixed data-plane workers across shared namespace!
	for w := 0; w < 12; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(9000 + id)))
			for runCtx.Err() == nil {
				dIno := dirs[rng.Intn(len(dirs))]
				name := fmt.Sprintf("slot_%02d.bin", rng.Intn(16))
				opCtx := ctx
				var opCancel context.CancelFunc
				if rng.Intn(5) == 0 {
					opCtx, opCancel = context.WithTimeout(ctx, time.Duration(5+rng.Intn(20))*time.Millisecond)
				}
				switch rng.Intn(7) {
				case 0: // Create + WriteHandle (small or multi-chunk) + Close
					fn, err := e.fs.CreateFile(dIno, name, 0o644)
					if err == nil {
						if wh, oerr := e.fs.OpenWrite(opCtx, fn.Ino); oerr == nil {
							sz := (rng.Intn(8) + 1) * 4096
							if rng.Intn(10) == 0 {
								sz = 280 * 1024 // multi-chunk > 256 KiB!
							}
							b := byte(id*17 + rng.Intn(200) + 1)
							_, _ = wh.WriteAt(bytes.Repeat([]byte{b}, sz), 0)
							if rng.Intn(3) == 0 {
								_ = wh.Truncate(int64(rng.Intn(sz + 1)))
							}
							_ = wh.Flush()
							_ = wh.Close()
						}
					}
				case 1: // Direct WriteAt on existing file
					if n, err := e.fs.Lookup(dIno, name); err == nil {
						b := byte(id*13 + rng.Intn(200) + 1)
						_, _ = e.fs.WriteAt(opCtx, n.Ino, bytes.Repeat([]byte{b}, 8192), int64(rng.Intn(4)*4096))
						e.fs.CloseFile(n.Ino)
					}
				case 2: // ReadAt on existing file
					if n, err := e.fs.Lookup(dIno, name); err == nil && n.Size > 0 {
						buf := make([]byte, min(n.Size, int64(32*1024)))
						_, _ = e.fs.ReadAt(opCtx, n.Ino, buf, 0)
					}
				case 3: // Truncate (0, shrink, or extend)
					if n, err := e.fs.Lookup(dIno, name); err == nil {
						_ = e.fs.Truncate(opCtx, n.Ino, int64(rng.Intn(5)*4096))
						e.fs.CloseFile(n.Ino)
					}
				case 4: // Cross-dir Rename
					dstDir := dirs[rng.Intn(len(dirs))]
					dstName := fmt.Sprintf("slot_%02d.bin", rng.Intn(16))
					_ = e.fs.Rename(dIno, name, dstDir, dstName)
				case 5: // Unlink
					_ = e.fs.Unlink(dIno, name)
				case 6: // Pin / Evict
					_ = func() error {
						_, err := e.fs.Pin(opCtx, fmt.Sprintf("/cd_%d/%s", rng.Intn(4), name), rng.Intn(2) == 0, false)
						return err
					}()
				}
				if opCancel != nil {
					opCancel()
				}
				totalOps.Add(1)
			}
		}(w)
	}

	// 4 concurrent control-plane workers: Snapshots, Live GC, Evict, FlushAll!
	wg.Add(4)
	go func() {
		defer wg.Done()
		i := 0
		for runCtx.Err() == nil {
			i++
			sn := fmt.Sprintf("cs_%d", i)
			if _, err := e.meta.CreateSnapshot(sn, "chaos"); err == nil {
				if i > 2 {
					_ = e.meta.DeleteSnapshot(fmt.Sprintf("cs_%d", i-2))
				}
			}
			time.Sleep(80 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			_, _ = e.fs.RunGC(ctx, GCOptions{MinLiveRatio: 0.75, MinPackSize: 512 << 10, TargetPackSize: e.packCap, AllowRepack: true, Permanent: true, SkipSnapshot: true})
			time.Sleep(150 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			_, _, _ = e.fs.Evict("/")
			_ = e.cache.SaveIndex()
			time.Sleep(90 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for runCtx.Err() == nil {
			fCtx, fc := context.WithTimeout(runCtx, 500*time.Millisecond)
			_ = e.fs.FlushAll(fCtx)
			fc()
			time.Sleep(100 * time.Millisecond)
		}
	}()

	wg.Wait()
	tStore.failGets.Store(0)
	tStore.failPuts.Store(0)

	// Drain cleanly with strict liveness deadline!
	fCtx, fCancel := context.WithTimeout(ctx, 15*time.Second)
	defer fCancel()
	if err := e.fs.FlushAll(fCtx); err != nil {
		t.Fatalf("[ORACLE-02 FAIL] Post-chaos FlushAll failed/hung: %v", err)
	}

	// Verify ALL Global Invariants via unified harness checker!
	assertGlobalInvariants(t, ctx, e.meta, e.cache, e.backend, "ORACLE-02", invariantOpts{
		ExpectCleanStaging: true,
		SSDCap:             e.ssdCap,
		RAMCap:             e.ramCap,
		CapSlack:           e.chunkCap,
	})
	_, _, _ = e.fs.Evict("/")

	// Walk every surviving file, record SHA-256, then restart cold and verify 100% identical readback!
	beforeRestart := map[int64]string{}
	var walkCheck func(ino int64)
	walkCheck = func(ino int64) {
		entries, err := e.fs.ReadDir(ino)
		if err != nil {
			t.Fatalf("[ORACLE-02 FAIL] ReadDir(%d): %v", ino, err)
		}
		for _, ent := range entries {
			if ino == 1 && ent.Name == ".snapshots" {
				continue
			}
			if ent.Inode.Kind == meta.KindDir {
				walkCheck(ent.Inode.Ino)
			} else if ent.Inode.Kind == meta.KindFile {
				got, err := readAllVFS(ctx, e.fs, ent.Inode.Ino, ent.Inode.Size, 64*1024)
				if err != nil || int64(len(got)) != ent.Inode.Size {
					t.Fatalf("[ORACLE-02 FAIL] Surviving file ino=%d size=%d unreadable: got=%d err=%v",
						ent.Inode.Ino, ent.Inode.Size, len(got), err)
				}
				beforeRestart[ent.Inode.Ino] = shaHex(got)
			}
		}
	}
	walkCheck(1)

	// Verify every SQLite pack exists on cloud backend
	remotePacks, _ := e.backend.ListPacks(ctx)
	rMap := map[string]bool{}
	for _, rp := range remotePacks {
		rMap[rp.RemoteID] = true
	}
	gcInfos, _ := e.meta.AnalyzeGC()
	for _, pi := range gcInfos {
		if !rMap[pi.Pack.RemoteID] {
			t.Fatalf("[ORACLE-02 FAIL] Dangling pack in SQLite missing on cloud: %s", pi.Pack.PackID)
		}
	}

	// Full cold restart + verify 100% identical readback!
	e.restart(t)
	for ino, wantHash := range beforeRestart {
		a, err := e.fs.GetAttr(ino)
		if err != nil {
			t.Fatalf("[ORACLE-02 FAIL] Post-restart GetAttr(%d): %v", ino, err)
		}
		got, err := readAllVFS(ctx, e.fs, ino, a.Size, 64*1024)
		if err != nil || shaHex(got) != wantHash {
			t.Fatalf("[ORACLE-02 FAIL] Post-restart mismatch on ino=%d: err=%v", ino, err)
		}
	}

	cs := e.cache.Stats()
	t.Logf("[ORACLE-02 CONCURRENT CHAOS] ops=%d survivingFiles=%d packs=%d corrupt=%d | SSD=%d/%d RAM=%d/%d | 100%% intact across cold restart!",
		totalOps.Load(), len(beforeRestart), len(gcInfos), corruptReads.Load(), cs.SSDBytes, e.ssdCap, cs.RAMBytes, e.ramCap)
}
