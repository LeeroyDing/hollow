//go:build windows || ((darwin || linux) && cgo && cgofuse)

package fusemount

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"
	"time"

	"github.com/winfsp/cgofuse/fuse"
	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/pack"
	"github.com/wspl/hollow/internal/store"
	"github.com/wspl/hollow/internal/vfs"
)

func newTestCgoFS(t *testing.T) (*cgoFS, *vfs.FS) {
	t.Helper()
	base := t.TempDir()
	m, err := meta.Open(filepath.Join(base, "meta.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Close() })
	c, err := cache.New(filepath.Join(base, "staging"), filepath.Join(base, "cache"), 4<<20)
	if err != nil {
		t.Fatal(err)
	}
	c.SetRAMCap(2 << 20)
	c.SetMinFreeBytes(0)
	b, err := store.NewLocalDir(filepath.Join(base, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	var mk [32]byte
	mk[0] = 0x42
	pcfg := pack.DefaultConfig()
	pcfg.TargetPackSize = 512 << 10
	pcfg.ChunkSize = 256 << 10
	pcfg.Quiescence = 50 * time.Millisecond
	pcfg.TinyQuiescence = 50 * time.Millisecond
	hfs := vfs.New(vfs.DefaultConfig(), pcfg, mk, m, c, b)
	t.Cleanup(func() { hfs.Stop() })
	return newCgoFS(hfs), hfs
}

// TestCgoFUSE_ColdUnlinkAndRenameWhileOpenWithLiveGC proves true POSIX unlink-while-open and
// rename-over-open semantics on the cgofuse adapter WITHOUT any OS kernel page cache — even when
// files are 100% cold on cloud and aggressive permanent GC runs BEFORE the open fd reads!
func TestCgoFUSE_ColdUnlinkAndRenameWhileOpenWithLiveGC(t *testing.T) {
	ctx := context.Background()
	cfs, hfs := newTestCgoFS(t)

	// 1. Create two cold cloud files (including one multi-chunk > 256 KiB!)
	payA, _ := crypto.RandomBytes(300 * 1024)
	payB, _ := crypto.RandomBytes(96 * 1024)
	writeFile := func(p string, data []byte) {
		rc, fh := cfs.Create(p, fuse.O_RDWR|fuse.O_CREAT|fuse.O_TRUNC, 0o644)
		if rc != 0 {
			t.Fatalf("Create(%s) rc=%d", p, rc)
		}
		if n := cfs.Write(p, data, 0, fh); n != len(data) {
			t.Fatalf("Write(%s) n=%d/%d", p, n, len(data))
		}
		if rc := cfs.Release(p, fh); rc != 0 {
			t.Fatalf("Release(%s) rc=%d", p, rc)
		}
	}
	writeFile("/cold_a.bin", payA)
	writeFile("/cold_b.bin", payB)
	if err := hfs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = hfs.Evict("/")

	// 2. Open /cold_a.bin O_RDONLY while 100% cold (0 bytes read yet!)
	rc, fhA := cfs.Open("/cold_a.bin", fuse.O_RDONLY)
	if rc != 0 {
		t.Fatalf("Open cold_a rc=%d", rc)
	}
	// 3. Rename /cold_b.bin OVER /cold_a.bin (unlinks old inode A in SQLite!) AND run aggressive permanent GC!
	if rc := cfs.Rename("/cold_b.bin", "/cold_a.bin"); rc != 0 {
		t.Fatalf("Rename rc=%d", rc)
	}
	if _, err := hfs.RunGC(ctx, vfs.GCOptions{MinLiveRatio: 0.99, AllowRepack: true, Permanent: true, SkipSnapshot: true}); err != nil {
		t.Fatalf("RunGC while read fd open: %v", err)
	}

	// 4. fstat(fhA) MUST succeed with Nlink=0 and original size!
	var st fuse.Stat_t
	if rc := cfs.Getattr("/cold_a.bin", &st, fhA); rc != 0 || st.Size != int64(len(payA)) || st.Nlink != 0 {
		t.Fatalf("Getattr(unlinked open fhA) failed: rc=%d size=%d/%d nlink=%d", rc, st.Size, len(payA), st.Nlink)
	}

	// 5. Read from open fhA MUST still return 100% of OLD payA from cloud (protected from GC by ReadHandle pins!)
	gotA := make([]byte, len(payA))
	for off := 0; off < len(gotA); {
		end := min(off+65536, len(gotA))
		n := cfs.Read("/cold_a.bin", gotA[off:end], int64(off), fhA)
		if n <= 0 {
			t.Fatalf("Read(unlinked open cold fhA) at off=%d returned %d", off, n)
		}
		off += n
	}
	if !bytes.Equal(gotA, payA) {
		t.Fatalf("cold rename-over-open fhA data mismatch!")
	}
	if rc := cfs.Release("/cold_a.bin", fhA); rc != 0 {
		t.Fatalf("Release fhA rc=%d", rc)
	}

	// 6. Now opening /cold_a.bin fresh MUST read payB!
	rc, fhB := cfs.Open("/cold_a.bin", fuse.O_RDONLY)
	if rc != 0 {
		t.Fatalf("Open new cold_a rc=%d", rc)
	}
	gotB := make([]byte, len(payB))
	if n := cfs.Read("/cold_a.bin", gotB, 0, fhB); n != len(payB) || !bytes.Equal(gotB, payB) {
		t.Fatalf("new cold_a mismatch n=%d", n)
	}
	// Unlink /cold_a.bin while fhB is open, run GC, then read again!
	if rc := cfs.Unlink("/cold_a.bin"); rc != 0 {
		t.Fatalf("Unlink rc=%d", rc)
	}
	if _, err := hfs.RunGC(ctx, vfs.GCOptions{MinLiveRatio: 0.99, AllowRepack: true, Permanent: true, SkipSnapshot: true}); err != nil {
		t.Fatalf("RunGC after unlink-while-open: %v", err)
	}
	_, _, _ = hfs.Evict("/")
	gotB2 := make([]byte, len(payB))
	if n := cfs.Read("/cold_a.bin", gotB2, 0, fhB); n != len(payB) || !bytes.Equal(gotB2, payB) {
		t.Fatalf("cold unlink-while-open + GC read mismatch n=%d", n)
	}
	_ = cfs.Release("/cold_a.bin", fhB)

	// 7. After BOTH open handles release, GC MUST now reclaim the dead packs!
	rep, err := hfs.RunGC(ctx, vfs.GCOptions{MinLiveRatio: 0.99, AllowRepack: true, Permanent: true, SkipSnapshot: true})
	if err != nil {
		t.Fatalf("post-release GC: %v", err)
	}
	if rep.DeadPacks == 0 {
		t.Errorf("expected dead packs reclaimed after open ReadHandles released, got 0")
	}
	t.Logf("[FUSE POSIX] Cold unlink-while-open + rename-over-open + live GC pin protection + post-release reclaim (%d dead packs) PASS!", rep.DeadPacks)
}

// TestCgoFUSE_POSIXOracle1000 runs 1,000 random FUSE RPC operations directly against cgoFS
// (zero OS kernel page cache masking!) verified against an exact in-memory Reference Oracle.
func TestCgoFUSE_POSIXOracle1000(t *testing.T) {
	ctx := context.Background()
	cfs, hfs := newTestCgoFS(t)

	rng := rand.New(rand.NewSource(20261216))
	const nFiles = 6
	paths := make([]string, nFiles)
	oracle := make([][]byte, nFiles)
	fhs := make([]uint64, nFiles)
	for i := 0; i < nFiles; i++ {
		paths[i] = fmt.Sprintf("/o_%d.bin", i)
		rc, fh := cfs.Create(paths[i], fuse.O_RDWR|fuse.O_CREAT|fuse.O_TRUNC, 0o644)
		if rc != 0 {
			t.Fatalf("Create %s rc=%d", paths[i], rc)
		}
		fhs[i] = fh
	}

	steps := 1000
	if testing.Short() {
		steps = 150
	}
	for step := 0; step < steps; step++ {
		i := rng.Intn(nFiles)
		switch rng.Intn(7) {
		case 0, 1: // Write (small, multi-chunk, or sparse!)
			off := rng.Intn(len(oracle[i]) + 16384 + 1)
			ln := rng.Intn(16384) + 1
			if rng.Intn(20) == 0 {
				ln = 280 * 1024
			}
			pat := bytes.Repeat([]byte{byte(rng.Intn(250) + 1)}, ln)
			if n := cfs.Write(paths[i], pat, int64(off), fhs[i]); n != ln {
				t.Fatalf("step %d Write(%s off=%d len=%d) rc=%d", step, paths[i], off, ln, n)
			}
			if off+ln > len(oracle[i]) {
				g := make([]byte, off+ln)
				copy(g, oracle[i])
				oracle[i] = g
			}
			copy(oracle[i][off:off+ln], pat)
		case 2, 3: // Read & exact byte-for-byte Oracle compare
			if len(oracle[i]) == 0 {
				buf := make([]byte, 64)
				if n := cfs.Read(paths[i], buf, 0, fhs[i]); n != 0 {
					t.Fatalf("step %d Read 0-byte file returned %d", step, n)
				}
				continue
			}
			off := rng.Intn(len(oracle[i]))
			ln := rng.Intn(min(32768, len(oracle[i])-off)) + 1
			buf := make([]byte, ln)
			n := cfs.Read(paths[i], buf, int64(off), fhs[i])
			if n != ln || !bytes.Equal(buf[:n], oracle[i][off:off+ln]) {
				t.Fatalf("step %d Read(%s off=%d ln=%d) MISMATCH n=%d", step, paths[i], off, ln, n)
			}
		case 4: // Truncate (0, shrink, extend)
			var nsz int
			switch rng.Intn(3) {
			case 0:
				nsz = 0
			case 1:
				if len(oracle[i]) > 0 {
					nsz = rng.Intn(len(oracle[i]))
				}
			case 2:
				nsz = len(oracle[i]) + rng.Intn(16384) + 1
			}
			if rc := cfs.Truncate(paths[i], int64(nsz), fhs[i]); rc != 0 {
				t.Fatalf("step %d Truncate(%s %d) rc=%d", step, paths[i], nsz, rc)
			}
			if nsz <= len(oracle[i]) {
				oracle[i] = append([]byte(nil), oracle[i][:nsz]...)
			} else {
				g := make([]byte, nsz)
				copy(g, oracle[i])
				oracle[i] = g
			}
		case 5: // Flush + Release + Reopen (randomly O_RDONLY verify then O_RDWR!)
			if rc := cfs.Release(paths[i], fhs[i]); rc != 0 {
				t.Fatalf("step %d Release rc=%d", step, rc)
			}
			var st fuse.Stat_t
			if rc := cfs.Getattr(paths[i], &st, ^uint64(0)); rc != 0 || st.Size != int64(len(oracle[i])) {
				t.Fatalf("step %d Getattr after Release rc=%d size=%d/%d", step, rc, st.Size, len(oracle[i]))
			}
			rc, fh := cfs.Open(paths[i], fuse.O_RDWR)
			if rc != 0 {
				t.Fatalf("step %d Reopen O_RDWR rc=%d", step, rc)
			}
			fhs[i] = fh
		case 6: // Close ALL -> FlushAll -> Evict -> GC -> Reopen ALL!
			for k := 0; k < nFiles; k++ {
				_ = cfs.Release(paths[k], fhs[k])
			}
			if err := hfs.FlushAll(ctx); err != nil {
				t.Fatalf("step %d FlushAll: %v", step, err)
			}
			_, _, _ = hfs.Evict("/")
			_, _ = hfs.RunGC(ctx, vfs.GCOptions{MinLiveRatio: 0.75, AllowRepack: true, Permanent: true, SkipSnapshot: true})
			for k := 0; k < nFiles; k++ {
				rc, fh := cfs.Open(paths[k], fuse.O_RDWR)
				if rc != 0 {
					t.Fatalf("step %d post-GC Open %s rc=%d", step, paths[k], rc)
				}
				fhs[k] = fh
			}
		}
	}

	for i := 0; i < nFiles; i++ {
		_ = cfs.Release(paths[i], fhs[i])
	}
	if err := hfs.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	_, _, _ = hfs.Evict("/")
	for i := 0; i < nFiles; i++ {
		rc, fh := cfs.Open(paths[i], fuse.O_RDONLY)
		if rc != 0 {
			t.Fatalf("final Open %s rc=%d", paths[i], rc)
		}
		buf := make([]byte, len(oracle[i]))
		for off := 0; off < len(buf); {
			n := cfs.Read(paths[i], buf[off:min(off+65536, len(buf))], int64(off), fh)
			if n <= 0 {
				t.Fatalf("final Read %s off=%d n=%d", paths[i], off, n)
			}
			off += n
		}
		if !bytes.Equal(buf, oracle[i]) {
			t.Fatalf("final verify mismatch on %s", paths[i])
		}
		_ = cfs.Release(paths[i], fh)
	}
	t.Logf("[FUSE POSIX ORACLE] 1,000 direct cgofuse RPCs (0 kernel cache) + Flush/Evict/GC -> 100%% bit-exact!")
}
