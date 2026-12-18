package hsync

import (
	"context"
	"crypto/rand"
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wspl/hollow/internal/store"
)

type countingStore struct {
	ObjectStore
	getJournals atomic.Int64
	getCPs      atomic.Int64
}

func (c *countingStore) GetObject(ctx context.Context, remoteID string) ([]byte, error) {
	// LocalDir remoteIDs contain the relative path (e.g. sync/journals/... or sync/checkpoints/...).
	if len(remoteID) > 0 {
		switch {
		case containsSub(remoteID, "journals/"):
			c.getJournals.Add(1)
		case containsSub(remoteID, "checkpoints/"):
			c.getCPs.Add(1)
		}
	}
	return c.ObjectStore.GetObject(ctx, remoteID)
}

func containsSub(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

func TestCheckpointSkipsCoveredJournalsAndPrunesObsolete(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	var key [32]byte
	_, _ = rand.Read(key[:])

	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	rawStore, err := NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}

	engA := NewEngine(EngineConfig{DeviceID: "dev-A", MasterKey: key}, rawStore)

	pushFiles := func(start, count int) {
		for i := start; i < start+count; i++ {
			name := fmt.Sprintf("f_%03d.txt", i)
			h := fmt.Sprintf("hash_%03d", i)
			engA.RegisterLocalPack(PackRecord{
				PackID: fmt.Sprintf("p_%03d", i), RemoteID: fmt.Sprintf("r_%03d", i), Size: 100, BlobCount: 1,
				Blobs: []BlobRecord{{Hash: h, PackID: fmt.Sprintf("p_%03d", i), RemoteID: fmt.Sprintf("r_%03d", i), EncLen: 100, RawLen: 64}},
			})
			_, _, _ = engA.LocalCreateAndPutFile(RootObjID, name, 0o644, 64, time.Now().UnixNano(), []ExtentRef{{FileOffset: 0, Length: 64, BlobHash: h}})
			if _, err := engA.Push(ctx, nil); err != nil {
				t.Fatalf("push %d: %v", i, err)
			}
		}
	}

	// 10 journals -> CP1 -> 5 journals -> CP2 -> 5 journals -> CP3 -> 2 post-checkpoint journals!
	pushFiles(1, 10)
	if _, err := engA.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	pushFiles(11, 5)
	if _, err := engA.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	pushFiles(16, 5)
	if _, err := engA.WriteCheckpoint(ctx); err != nil {
		t.Fatal(err)
	}
	pushFiles(21, 2) // seq 21, 22 AFTER CP3

	// Brand-new Device B joins from scratch -> MUST download ONLY 1 Checkpoint + 2 post-checkpoint journals (0 old journals!).
	csB := &countingStore{ObjectStore: rawStore}
	engB := NewEngine(EngineConfig{DeviceID: "dev-B", MasterKey: key}, csB)
	if _, err := engB.Pull(ctx); err != nil {
		t.Fatalf("dev-B Pull: %v", err)
	}
	if csB.getCPs.Load() != 1 {
		t.Fatalf("dev-B expected 1 checkpoint GET, got %d", csB.getCPs.Load())
	}
	if csB.getJournals.Load() != 2 {
		t.Fatalf("dev-B expected ONLY 2 post-checkpoint journal GETs (skipping seq 1..20), got %d", csB.getJournals.Load())
	}
	projA := engA.Project()
	projB := engB.Project()
	if len(projB.ByPath) != len(projA.ByPath) {
		t.Fatalf("dev-B projection mismatch: got %d want %d", len(projB.ByPath), len(projA.ByPath))
	}

	// Prune obsolete journals & old checkpoints (grace=0):
	// Should delete journals 1..20 (20 deleted, keeping 21..22) and delete oldest 1 checkpoint (keeping newest 2)!
	delJ, delCP, err := engA.PruneObsoleteJournals(ctx, 0)
	if err != nil {
		t.Fatalf("PruneObsoleteJournals: %v", err)
	}
	if delJ != 20 {
		t.Fatalf("expected 20 obsolete journals pruned, got %d", delJ)
	}
	if delCP != 1 {
		t.Fatalf("expected 1 old checkpoint pruned (retaining newest 2), got %d", delCP)
	}

	// Brand-new Device C joins AFTER pruning -> MUST still converge bit-for-bit to all 22 files!
	engC := NewEngine(EngineConfig{DeviceID: "dev-C", MasterKey: key}, rawStore)
	if _, err := engC.Pull(ctx); err != nil {
		t.Fatalf("dev-C Pull after prune: %v", err)
	}
	if len(engC.Project().ByPath) != len(projA.ByPath) {
		t.Fatalf("dev-C projection mismatch after prune: got %d want %d", len(engC.Project().ByPath), len(projA.ByPath))
	}
}

func TestCheckpointCoveredJournalsStopsAtGap(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	var key [32]byte
	_, _ = rand.Read(key[:])
	mb, err := store.NewLocalDir(filepath.Join(tmp, "cloud"), 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := NewBackendObjectStore(mb)
	if err != nil {
		t.Fatal(err)
	}
	eng := NewEngine(EngineConfig{DeviceID: "dev-gap", MasterKey: key}, st)
	// Simulate seq_1 and seq_3 applied, seq_2 missing (gap!).
	eng.mu.Lock()
	eng.appliedObjects[JournalObjectPath("peer", 1)] = true
	eng.appliedObjects[JournalObjectPath("peer", 3)] = true
	eng.mu.Unlock()

	cpPath, err := eng.WriteCheckpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	objs, err := st.ListObjects(ctx, PrefixCheckpoints)
	if err != nil || len(objs) != 1 {
		t.Fatalf("expected 1 checkpoint (%s), got %d err=%v", cpPath, len(objs), err)
	}
	enc, err := st.GetObject(ctx, objs[0].RemoteID)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := DecodeCheckpoint(key, enc)
	if err != nil {
		t.Fatal(err)
	}
	if got := cp.CoveredJournals["peer"]; got != 1 {
		t.Fatalf("expected CoveredJournals[peer]=1 (stopping before gap at seq 2), got %d", got)
	}
}
