package vfs

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/wspl/hollow/internal/cache"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/store"
)

// =============================================================================
// UNIFIED VFS TEST HARNESS & GLOBAL STORAGE INVARIANTS
//
// Single source of truth for the 5 universal Hollow invariants checked across
// unit tests, chaos fuzzers, and crash-recovery sweeps, plus Tier-0 (-short)
// vs Tier-1 (full gate) execution controls.
// =============================================================================

type invariantOpts struct {
	ExpectCleanStaging bool  // require 0 staging bytes and 0 dirty inodes (e.g. after FlushAll with 0 open handles)
	SSDCap             int64 // >0 enforces cache.Stats().SSDBytes <= SSDCap + CapSlack
	RAMCap             int64 // >0 enforces cache.Stats().RAMBytes <= RAMCap + CapSlack
	CapSlack           int64 // optional 1-blob admission slack
}

// assertGlobalInvariants verifies storage-wide invariants independent of any specific test scenario:
//  - INV-2a: SQLite PRAGMA integrity_check passes.
//  - INV-2b: Every pack referenced by SQLite exists on the cloud backend with >= expected byte length.
//  - INV-2c: When ExpectCleanStaging is set, staging dir has 0 bytes and SQLite has 0 dirty files.
//  - INV-3:  SSD and RAM cache residency strictly respect configured caps.
func assertGlobalInvariants(t *testing.T, ctx context.Context, m *meta.Store, c *cache.Store, backend store.Backend, tag string, opt invariantOpts) {
	t.Helper()

	if err := m.IntegrityCheck(); err != nil {
		t.Fatalf("[%s] INV-2 SQLite IntegrityCheck failed: %v", tag, err)
	}
	remotePacks, err := backend.ListPacks(ctx)
	if err != nil {
		t.Fatalf("[%s] INV-2 backend.ListPacks: %v", tag, err)
	}
	remoteByID := make(map[string]int64, len(remotePacks))
	for _, rp := range remotePacks {
		remoteByID[rp.RemoteID] = rp.Size
	}
	gcInfos, err := m.AnalyzeGC()
	if err != nil {
		t.Fatalf("[%s] INV-2 AnalyzeGC: %v", tag, err)
	}
	for _, pi := range gcInfos {
		rsz, ok := remoteByID[pi.Pack.RemoteID]
		if !ok {
			t.Fatalf("[%s] INV-2 DANGLING PACK in SQLite missing on cloud: pack=%s remote=%s",
				tag, pi.Pack.PackID, pi.Pack.RemoteID)
		}
		if rsz < pi.Pack.Size {
			t.Fatalf("[%s] INV-2 TRUNCATED CLOUD PACK %s: cloud=%d meta=%d",
				tag, pi.Pack.PackID, rsz, pi.Pack.Size)
		}
	}
	if opt.ExpectCleanStaging {
		if sb := dirBytes(c.StagingDir()); sb != 0 {
			var leaked []string
			_ = filepath.Walk(c.StagingDir(), func(p string, info os.FileInfo, err error) error {
				if err == nil && !info.IsDir() && info.Size() > 0 {
					rel, _ := filepath.Rel(c.StagingDir(), p)
					leaked = append(leaked, fmt.Sprintf("%s(%dB)", rel, info.Size()))
				}
				return nil
			})
			t.Fatalf("[%s] INV-2 LEAKED STAGING BYTES after FlushAll: %d bytes files=%v", tag, sb, leaked)
		}
		if st, err := m.Stats(); err == nil && st.DirtyFiles != 0 {
			t.Fatalf("[%s] INV-2 DIRTY FILES REMAIN after FlushAll: %d", tag, st.DirtyFiles)
		}
	}
	cs := c.Stats()
	if opt.SSDCap > 0 && cs.SSDBytes > opt.SSDCap+opt.CapSlack {
		t.Fatalf("[%s] INV-3 SSD CAP BREACH: SSDBytes=%d > cap=%d (+slack %d)", tag, cs.SSDBytes, opt.SSDCap, opt.CapSlack)
	}
	if opt.RAMCap > 0 && cs.RAMBytes > opt.RAMCap+opt.CapSlack {
		t.Fatalf("[%s] INV-3 RAM CAP BREACH: RAMBytes=%d > cap=%d (+slack %d)", tag, cs.RAMBytes, opt.RAMCap, opt.CapSlack)
	}
}

// skipInShort skips heavy multi-second Tier-1 torture tests during fast Tier-0 (-short) runs.
func skipInShort(t *testing.T, tierLabel string) {
	t.Helper()
	if testing.Short() {
		t.Skipf("skipping heavy %s suite in -short (Tier-0) mode; run 'make test-gate' for full verification", tierLabel)
	}
}
