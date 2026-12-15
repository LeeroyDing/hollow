package cache

import (
	"bytes"
	"fmt"
	"path/filepath"
	"testing"
)

func TestS3GDSFScanResistanceAndSeqBypass(t *testing.T) {
	dir := t.TempDir()
	// 1 MiB SSD cache + 2 MiB DRAM ring
	st, err := New(filepath.Join(dir, "stg"), filepath.Join(dir, "cache"), 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	st.SetRAMCap(2 * 1024 * 1024)

	// 1. Insert 20 hot 32 KiB small blobs (640 KiB) and access each twice so they promote to Main!
	hotData := make(map[string][]byte)
	for i := 0; i < 20; i++ {
		h := fmt.Sprintf("%02x%062d", i%16, i)
		d := bytes.Repeat([]byte{byte(i + 1)}, 32*1024)
		hotData[h] = d
		if err := st.PutBlobWithKind(h, d, KindNormal); err != nil {
			t.Fatal(err)
		}
		// 2nd access bumps freq in Small so it promotes when S evicts!
		buf := make([]byte, len(d))
		if _, hit, _ := st.ReadBlob(h, 0, buf); !hit {
			t.Fatalf("expected immediate hit on hot blob %d", i)
		}
	}
	// Also insert 4 Head/Tail frames (64 KiB each = 256 KiB -> fast-tracked into Main!)
	htHashes := make([]string, 4)
	for i := 0; i < 4; i++ {
		h := fmt.Sprintf("aa%062d", i)
		htHashes[i] = h
		d := bytes.Repeat([]byte{byte(0xA0 + i)}, 64*1024)
		if err := st.PutFramesWithKind(h, 0, d, KindHeadTail); err != nil {
			t.Fatal(err)
		}
	}

	ssdWritesBeforeMovie := st.Stats().SSDWriteBytes

	// 2. Stream a 12 MiB movie (24 x 512 KiB sequential chunks = 12x SSD cache!) via KindSeqStream.
	for i := 0; i < 24; i++ {
		h := fmt.Sprintf("ff%062d", i)
		d := bytes.Repeat([]byte{byte(0xF0)}, 512*1024)
		if err := st.PutBlobWithKind(h, d, KindSeqStream); err != nil {
			t.Fatal(err)
		}
		// Immediately read back -> MUST hit DRAM ring!
		buf := make([]byte, 4096)
		if _, hit, _ := st.ReadBlob(h, 0, buf); !hit {
			t.Fatalf("seq chunk %d missed DRAM ring!", i)
		}
	}
	// Movie streaming MUST write 0 bytes to SSD!
	if st.Stats().SSDWriteBytes != ssdWritesBeforeMovie {
		t.Fatalf("sequential stream leaked %d bytes to SSD!", st.Stats().SSDWriteBytes-ssdWritesBeforeMovie)
	}
	if st.Stats().SeqBypasses < 24 {
		t.Fatalf("expected >=24 seq bypasses, got %d", st.Stats().SeqBypasses)
	}

	// 3. Now run a 4 MiB one-hit-wonder cold grep scan (128 x 32 KiB normal files = 4x SSD cache!).
	for i := 0; i < 128; i++ {
		h := fmt.Sprintf("cc%062d", i)
		d := bytes.Repeat([]byte{byte(0xC0)}, 32*1024)
		if err := st.PutBlobWithKind(h, d, KindNormal); err != nil {
			t.Fatal(err)
		}
	}

	// 4. Verify hot working set + ALL 4 Head/Tail frames SURVIVED BOTH the 12 MiB movie AND 4 MiB grep scan!
	survived := 0
	for h, want := range hotData {
		buf := make([]byte, len(want))
		if _, hit, _ := st.ReadBlob(h, 0, buf); hit && bytes.Equal(buf, want) {
			survived++
		}
	}
	if survived < 18 {
		t.Fatalf("hot working set destroyed by scan! only %d/20 survived (stats=%+v)", survived, st.Stats())
	}
	for i, h := range htHashes {
		buf := make([]byte, 64*1024)
		if _, hit, _ := st.ReadFrames(h, 0, buf); !hit {
			t.Fatalf("Head/Tail frame %d evicted during scan!", i)
		}
	}

	// 5. Persist index across simulated daemon restart and verify Main/Ghost hotness survives!
	if err := st.SaveIndex(); err != nil {
		t.Fatal(err)
	}
	st2, err := New(filepath.Join(dir, "stg"), filepath.Join(dir, "cache"), 1024*1024)
	if err != nil {
		t.Fatal(err)
	}
	if st2.Stats().MainCount < 15 || st2.Stats().GhostCount == 0 {
		t.Fatalf("restart failed to restore S3-GDSF index: %+v", st2.Stats())
	}
	for i, h := range htHashes {
		buf := make([]byte, 64*1024)
		if _, hit, _ := st2.ReadFrames(h, 0, buf); !hit {
			t.Fatalf("Head/Tail frame %d lost after restart!", i)
		}
	}
}

func TestPinnedNeverEvictedInS3GDSF(t *testing.T) {
	dir := t.TempDir()
	st, err := New(filepath.Join(dir, "stg"), filepath.Join(dir, "cache"), 128*1024)
	if err != nil {
		t.Fatal(err)
	}
	st.SetRAMCap(0) // pure SSD test

	pinnedHash := fmt.Sprintf("11%062d", 1)
	st.SetPinChecker(func(h string) bool { return h == pinnedHash })

	pinData := bytes.Repeat([]byte{0x77}, 96*1024)
	if err := st.PutBlobWithKind(pinnedHash, pinData, KindNormal); err != nil {
		t.Fatal(err)
	}
	// Flood cache with 2 MiB of unpinned data
	for i := 0; i < 64; i++ {
		h := fmt.Sprintf("22%062d", i)
		_ = st.PutBlobWithKind(h, bytes.Repeat([]byte{byte(i)}, 32*1024), KindNormal)
	}
	buf := make([]byte, len(pinData))
	if _, hit, err := st.ReadBlob(pinnedHash, 0, buf); err != nil || !hit || !bytes.Equal(buf, pinData) {
		t.Fatalf("pinned blob was evicted! hit=%v err=%v", hit, err)
	}
}
