package store

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// A directory whose modification time stands still for this long has no further entry hiding
	// behind a coarse timestamp (FAT stores 2 s steps).
	feedSettle = 2 * time.Second
	// Some filesystems never touch the modification time of a directory, so names are re-read at
	// this rate no matter what it says.
	feedRelist = 5 * time.Second
	// Cursors older than this many changes are forgotten; their owner then lists everything once.
	feedMaxCursors = 64
)

// localFeed answers PollSyncChanges from directory names alone, so that polling an unchanged vault
// costs one stat per device instead of a walk over every journal ever written.
type localFeed struct {
	mu      sync.Mutex
	dirs    map[string]*feedDir            // directory below sync/ -> what was last read there
	cursors map[string]map[string][]string // cursor -> names per directory at that point
	order   []string
	next    uint64
}

type feedDir struct {
	mtime     time.Time
	firstSeen time.Time // when mtime was first observed, on this machine's clock
	readAt    time.Time
	files     []string // sorted; replaced, never modified
	subdirs   []string
}

// PollIsLocal reports that polling costs no network round trip, so callers may do it often.
func (l *LocalDir) PollIsLocal() bool { return l.latency <= 0 }

// PollSyncChanges implements SyncChangeFeed. Cursors live in memory: one from an earlier process
// is answered with a full reset.
func (l *LocalDir) PollSyncChanges(ctx context.Context, pageToken string) (string, []SnapshotInfo, bool, error) {
	if err := l.sleep(ctx); err != nil {
		return "", nil, false, err
	}
	f := &l.feed
	f.mu.Lock()
	defer f.mu.Unlock()

	prev, known := f.cursors[pageToken]
	if pageToken != "" && !known {
		return "", nil, true, nil
	}
	cur := make(map[string][]string)
	if err := l.readFeedDir("", cur); err != nil {
		return "", nil, false, err
	}
	if pageToken == "" {
		return f.addCursor(cur), nil, false, nil
	}

	var out []SnapshotInfo
	changed := len(cur) != len(prev)
	for dir, files := range cur {
		old := prev[dir]
		if len(files) == len(old) && (len(files) == 0 || &files[0] == &old[0] || slices.Equal(files, old)) {
			continue
		}
		changed = true
		for _, name := range files {
			if _, found := slices.BinarySearch(old, name); found {
				continue
			}
			rel := name
			if dir != "" {
				rel = dir + "/" + name
			}
			fi, err := os.Lstat(filepath.Join(l.root, "sync", filepath.FromSlash(rel)))
			if err != nil {
				continue // deleted again in the meantime
			}
			out = append(out, SnapshotInfo{Name: rel, RemoteID: "sync/" + rel, Size: fi.Size(), ModTime: fi.ModTime()})
		}
	}
	if !changed {
		return pageToken, nil, false, nil
	}
	return f.addCursor(cur), out, false, nil
}

func (f *localFeed) addCursor(names map[string][]string) string {
	if f.cursors == nil {
		f.cursors = make(map[string]map[string][]string)
	}
	f.next++
	tok := fmt.Sprintf("local-%d-%d", os.Getpid(), f.next)
	f.cursors[tok] = names
	f.order = append(f.order, tok)
	if len(f.order) > feedMaxCursors {
		delete(f.cursors, f.order[0])
		f.order = f.order[1:]
	}
	return tok
}

func (l *LocalDir) readFeedDir(rel string, out map[string][]string) error {
	f := &l.feed
	abs := filepath.Join(l.root, "sync", filepath.FromSlash(rel))
	now := time.Now()
	fi, err := os.Stat(abs)
	if err != nil {
		if os.IsNotExist(err) {
			delete(f.dirs, rel)
			return nil
		}
		return err
	}
	d := f.dirs[rel]
	if d == nil || !d.mtime.Equal(fi.ModTime()) {
		d = &feedDir{mtime: fi.ModTime(), firstSeen: now}
	}
	if d.readAt.Sub(d.firstSeen) < feedSettle || now.Sub(d.readAt) >= feedRelist {
		entries, err := os.ReadDir(abs) // sorted by name, without a stat per file
		if err != nil {
			if os.IsNotExist(err) {
				delete(f.dirs, rel)
				return nil
			}
			return err
		}
		var files, subdirs []string
		for _, e := range entries {
			switch {
			case e.Type()&fs.ModeDir != 0:
				subdirs = append(subdirs, e.Name())
			case !strings.HasSuffix(e.Name(), ".tmp"):
				files = append(files, e.Name())
			}
		}
		if old := f.dirs[rel]; old != nil && slices.Equal(old.files, files) {
			files = old.files
		}
		d.readAt, d.files, d.subdirs = now, files, subdirs
		if f.dirs == nil {
			f.dirs = make(map[string]*feedDir)
		}
		f.dirs[rel] = d
	}
	out[rel] = d.files
	for _, sub := range d.subdirs {
		child := sub
		if rel != "" {
			child = rel + "/" + sub
		}
		if err := l.readFeedDir(child, out); err != nil {
			return err
		}
	}
	return nil
}
