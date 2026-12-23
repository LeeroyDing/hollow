package dirsync

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/wspl/hollow/internal/meta"
	hsync "github.com/wspl/hollow/internal/sync"
)

// randomTree puts some of the objects 0..n-1 in a random tree with few names. Odd ones are files.
func randomTree(r *rand.Rand, n int) map[string]int {
	tree := make(map[string]int)
	dirs := []string{""}
	for _, id := range r.Perm(n) {
		p := strings.TrimPrefix(fmt.Sprintf("%s/n%d", dirs[r.IntN(len(dirs))], r.IntN(4)), "/")
		if _, taken := tree[p]; taken || r.IntN(5) == 0 {
			continue
		}
		tree[p] = id
		if id%2 == 0 {
			dirs = append(dirs, p)
		}
	}
	return tree
}

func objKind(id int) meta.InodeKind {
	if id%2 == 0 {
		return meta.KindDir
	}
	return meta.KindFile
}

// Any tree becomes any other: everything that is in both ends up in its place, without ever being
// put on top of something, and only deleted content is left to delete.
func TestRelocationReachesAnyTree(t *testing.T) {
	for seed := range uint64(30_000) {
		r := rand.New(rand.NewPCG(seed, 3))
		n := 2 + r.IntN(14)
		before, after := randomTree(r, n), randomTree(r, n)
		baseline := make(map[string]*BaselineEntry)
		for p, id := range before {
			baseline[p] = &BaselineEntry{RelPath: p, Kind: objKind(id), ObjID: fmt.Sprint(id)}
		}
		remote := make(map[string]*hsync.ProjectedEntry)
		at := make(map[string]string)
		for p, id := range after {
			remote[p] = &hsync.ProjectedEntry{Path: p, Kind: objKind(id), ObjID: fmt.Sprint(id)}
			at[fmt.Sprint(id)] = p
		}
		rel := planRelocation(baseline, remote, at)
		fail := func(format string, args ...any) {
			t.Helper()
			t.Fatalf("seed %d: %s\nbefore %v\nafter  %v\nplan   %+v", seed, fmt.Sprintf(format, args...), before, after, rel)
		}

		disk := maps.Clone(before)
		below := func(p string) (out []string) {
			for q := range disk {
				if strings.HasPrefix(q, p+"/") {
					out = append(out, q)
				}
			}
			return out
		}
		staged := make(map[string]map[string]int) // by new path
		take := func(mv relocated) {
			id, ok := disk[mv.From]
			if !ok {
				fail("%v is not there", mv)
			}
			got := map[string]int{"": id}
			for _, q := range below(mv.From) {
				got[q[len(mv.From):]] = disk[q]
				delete(disk, q)
			}
			delete(disk, mv.From)
			staged[mv.To] = got
		}
		for _, mv := range rel.leaves {
			take(mv)
		}
		for _, p := range rel.staleLeaves {
			if _, ok := at[fmt.Sprint(disk[p])]; ok {
				fail("deletes %s, which has a place", p)
			}
			delete(disk, p)
		}
		for _, d := range rel.dirs {
			if d.To != "" {
				take(d)
			} else if left := below(d.From); len(left) > 0 {
				fail("%s is not empty: %v", d.From, left)
			} else {
				delete(disk, d.From)
			}
		}
		for _, to := range slices.SortedFunc(maps.Keys(staged), func(a, b string) int { return pathDepth(a) - pathDepth(b) }) {
			if _, ok := disk[to]; ok {
				fail("%s is taken", to)
			}
			for sub, id := range staged[to] {
				disk[to+sub] = id
			}
		}
		for p, id := range disk {
			want, ok := after[p]
			switch {
			case !ok || objKind(want) != objKind(id):
				fail("%s is left", p)
			case want != id:
				if q, ok := at[fmt.Sprint(id)]; ok {
					fail("object %d is at %s instead of %s", id, p, q)
				}
			case objKind(id) == meta.KindDir && !rel.kept[p]:
				fail("%s is not in kept", p)
			}
		}
		for p := range rel.kept {
			if _, ok := disk[p]; !ok {
				fail("%s is in kept but not there", p)
			}
		}
		placed := make(map[int]bool)
		for _, id := range disk {
			placed[id] = true
		}
		for _, id := range before {
			if _, ok := at[fmt.Sprint(id)]; ok && !placed[id] {
				fail("object %d is lost", id)
			}
		}
	}
}
