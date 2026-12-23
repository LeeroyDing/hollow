package store

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// LocalDir implements Backend on a local filesystem directory (for tests and local dev).
type LocalDir struct {
	root    string
	latency time.Duration // optional artificial latency per request for testing
	stats   Stats
	feed    localFeed
}

func NewLocalDir(root string, latency time.Duration) (*LocalDir, error) {
	if err := os.MkdirAll(filepath.Join(root, "packs"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "meta"), 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Join(root, "trash"), 0o700); err != nil {
		return nil, err
	}
	return &LocalDir{root: root, latency: latency}, nil
}

func (l *LocalDir) sleep(ctx context.Context) error {
	if l.latency <= 0 {
		return nil
	}
	t := time.NewTimer(l.latency)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (l *LocalDir) packPath(packID string) string {
	shard := "00"
	if len(packID) >= 2 {
		shard = packID[len(packID)-2:]
	}
	return filepath.Join(l.root, "packs", shard, packID+".hpk")
}

func (l *LocalDir) PutPack(ctx context.Context, packID string, data []byte) (string, error) {
	if err := l.sleep(ctx); err != nil {
		return "", err
	}
	p := l.packPath(packID)
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return "", err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	l.stats.PutRequests.Add(1)
	l.stats.PutBytes.Add(int64(len(data)))
	rel, err := filepath.Rel(l.root, p)
	if err != nil {
		return p, nil
	}
	return rel, nil
}

func (l *LocalDir) GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	p := filepath.Join(l.root, remoteID)
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if length < 0 {
		b, err := io.ReadAll(f)
		if err != nil {
			return nil, err
		}
		l.stats.GetRequests.Add(1)
		l.stats.GetBytes.Add(int64(len(b)))
		return b, nil
	}
	buf := make([]byte, length)
	n, err := f.ReadAt(buf, offset)
	if err != nil && err != io.EOF {
		return nil, fmt.Errorf("readAt %s off=%d len=%d: %w", remoteID, offset, length, err)
	}
	buf = buf[:n]
	l.stats.GetRequests.Add(1)
	l.stats.GetBytes.Add(int64(n))
	return buf, nil
}

func (l *LocalDir) Trash(ctx context.Context, remoteID string) error {
	if err := l.sleep(ctx); err != nil {
		return err
	}
	src := filepath.Join(l.root, remoteID)
	dst := filepath.Join(l.root, "trash", filepath.Base(remoteID))
	if err := os.Rename(src, dst); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (l *LocalDir) Delete(ctx context.Context, remoteID string) error {
	if err := l.sleep(ctx); err != nil {
		return err
	}
	err := os.Remove(filepath.Join(l.root, remoteID))
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func (l *LocalDir) PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (string, error) {
	if err := l.sleep(ctx); err != nil {
		return "", err
	}
	p := filepath.Join(l.root, "meta", name)
	tmp := p + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return "", err
	}
	n, err := io.Copy(f, r)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	l.stats.PutRequests.Add(1)
	l.stats.PutBytes.Add(n)
	return filepath.Join("meta", name), nil
}

func (l *LocalDir) ListSnapshots(ctx context.Context) ([]SnapshotInfo, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(filepath.Join(l.root, "meta"))
	if err != nil {
		return nil, err
	}
	var out []SnapshotInfo
	for _, e := range entries {
		if e.IsDir() || strings.HasSuffix(e.Name(), ".tmp") {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			continue
		}
		out = append(out, SnapshotInfo{
			Name:     e.Name(),
			RemoteID: filepath.Join("meta", e.Name()),
			Size:     fi.Size(),
			ModTime:  fi.ModTime(),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].ModTime.Equal(out[j].ModTime) {
			return out[i].ModTime.After(out[j].ModTime)
		}
		return out[i].Name > out[j].Name
	})
	return out, nil
}

func (l *LocalDir) ListPacks(ctx context.Context) ([]SnapshotInfo, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	var out []SnapshotInfo
	base := filepath.Join(l.root, "packs")
	_ = filepath.WalkDir(base, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".hpk") {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return nil
		}
		rel, err := filepath.Rel(l.root, p)
		if err != nil {
			return nil
		}
		out = append(out, SnapshotInfo{
			Name:     d.Name(),
			RemoteID: rel,
			Size:     fi.Size(),
			ModTime:  fi.ModTime(),
		})
		return nil
	})
	return out, nil
}

func (l *LocalDir) PutObject(ctx context.Context, objPath string, data []byte) (string, error) {
	if err := l.sleep(ctx); err != nil {
		return "", err
	}
	clean := strings.TrimPrefix(filepath.ToSlash(objPath), "/")
	p := filepath.Join(l.root, "sync", filepath.FromSlash(clean))
	if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
		return "", err
	}
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	l.stats.PutRequests.Add(1)
	l.stats.PutBytes.Add(int64(len(data)))
	return filepath.ToSlash(filepath.Join("sync", filepath.FromSlash(clean))), nil
}

func (l *LocalDir) ListObjects(ctx context.Context, prefix string) ([]SnapshotInfo, error) {
	if err := l.sleep(ctx); err != nil {
		return nil, err
	}
	syncRoot := filepath.Join(l.root, "sync")
	cleanPfx := strings.TrimPrefix(filepath.ToSlash(prefix), "/")
	var out []SnapshotInfo
	// Only the directory the prefix names can hold matches.
	start := filepath.Join(syncRoot, filepath.FromSlash(cleanPfx[:strings.LastIndexByte(cleanPfx, '/')+1]))
	_ = filepath.WalkDir(start, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(d.Name(), ".tmp") {
			return nil
		}
		rel, rerr := filepath.Rel(syncRoot, p)
		if rerr != nil {
			return nil
		}
		relSlash := filepath.ToSlash(rel)
		if cleanPfx != "" && !strings.HasPrefix(relSlash, cleanPfx) {
			return nil
		}
		fi, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		out = append(out, SnapshotInfo{
			Name:     relSlash,
			RemoteID: "sync/" + relSlash,
			Size:     fi.Size(),
			ModTime:  fi.ModTime(),
		})
		return nil
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func (l *LocalDir) Stats() *Stats { return &l.stats }
