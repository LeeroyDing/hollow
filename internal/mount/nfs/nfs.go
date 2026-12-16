package nfsmount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path"
	"runtime"
	"strings"
	"sync"
	"time"

	billy "github.com/go-git/go-billy/v5"
	nfs "github.com/willscott/go-nfs"
	nfshelper "github.com/willscott/go-nfs/helpers"
	"github.com/wspl/hollow/internal/meta"
	"github.com/wspl/hollow/internal/vfs"
)

type Server struct {
	ln         net.Listener
	mountPoint string
	mounted    bool
	doneCh     chan struct{}
}

// Mount serves hfs via a local loopback NFSv3 server and (on macOS) invokes mount_nfs.
func Mount(mountPoint string, hfs *vfs.FS) (*Server, error) {
	if err := os.MkdirAll(mountPoint, 0o755); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	bfs := &billyAdapter{hfs: hfs, root: "/"}
	handler := nfshelper.NewNullAuthHandler(bfs)
	cacheHandler := nfshelper.NewCachingHandler(handler, 8192)

	s := &Server{
		ln:         ln,
		mountPoint: mountPoint,
		doneCh:     make(chan struct{}),
	}
	go func() {
		defer close(s.doneCh)
		_ = nfs.Serve(ln, cacheHandler)
	}()

	port := ln.Addr().(*net.TCPAddr).Port
	if runtime.GOOS == "darwin" {
		opts := fmt.Sprintf("nolocks,vers=3,tcp,async,rsize=1048576,wsize=1048576,port=%d,mountport=%d", port, port)
		cmd := exec.Command("mount_nfs", "-o", opts, "localhost:/", mountPoint)
		if out, err := cmd.CombinedOutput(); err != nil {
			_ = ln.Close()
			return nil, fmt.Errorf("mount_nfs failed: %w: %s", err, strings.TrimSpace(string(out)))
		}
		s.mounted = true
	} else {
		fmt.Printf("hollow NFSv3 server listening on 127.0.0.1:%d (mount manually on %s)\n", port, runtime.GOOS)
	}
	return s, nil
}

func (s *Server) Addr() string { return s.ln.Addr().String() }

func (s *Server) Unmount() error {
	var err error
	if s.mounted && runtime.GOOS == "darwin" {
		out, uerr := exec.Command("umount", s.mountPoint).CombinedOutput()
		if uerr != nil {
			err = fmt.Errorf("umount %s: %w: %s", s.mountPoint, uerr, strings.TrimSpace(string(out)))
		}
		s.mounted = false
	}
	_ = s.ln.Close()
	return err
}

func (s *Server) Wait() { <-s.doneCh }

// billyAdapter adapts *vfs.FS to billy.Filesystem + billy.Change for go-nfs.
type billyAdapter struct {
	hfs  *vfs.FS
	root string
}

var (
	_ billy.Filesystem = (*billyAdapter)(nil)
	_ billy.Change     = (*billyAdapter)(nil)
)

func (b *billyAdapter) resolve(p string) string {
	cleaned := path.Clean("/" + strings.TrimPrefix(p, "/"))
	if b.root == "/" || b.root == "" {
		return cleaned
	}
	return path.Join(b.root, cleaned)
}

func (b *billyAdapter) parentAndName(p string) (parentIno int64, name string, err error) {
	full := b.resolve(p)
	if full == "/" {
		return 1, "", errors.New("cannot operate on root")
	}
	dir := path.Dir(full)
	base := path.Base(full)
	pn, err := b.hfs.LookupPath(dir)
	if err != nil {
		return 0, "", mapErr(err)
	}
	return pn.Ino, base, nil
}

func mapErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, meta.ErrNotFound):
		return os.ErrNotExist
	case errors.Is(err, meta.ErrExists):
		return os.ErrExist
	case errors.Is(err, meta.ErrReadOnly):
		return os.ErrPermission
	default:
		return err
	}
}

func (b *billyAdapter) Join(elem ...string) string { return path.Join(elem...) }
func (b *billyAdapter) Root() string               { return b.root }
func (b *billyAdapter) Chroot(p string) (billy.Filesystem, error) {
	return &billyAdapter{hfs: b.hfs, root: b.resolve(p)}, nil
}

func (b *billyAdapter) Create(filename string) (billy.File, error) {
	return b.OpenFile(filename, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
}

func (b *billyAdapter) Open(filename string) (billy.File, error) {
	return b.OpenFile(filename, os.O_RDONLY, 0)
}

func (b *billyAdapter) OpenFile(filename string, flag int, perm os.FileMode) (billy.File, error) {
	full := b.resolve(filename)
	node, err := b.hfs.LookupPath(full)
	if errors.Is(err, meta.ErrNotFound) {
		if flag&os.O_CREATE == 0 {
			return nil, os.ErrNotExist
		}
		pIno, name, perr := b.parentAndName(filename)
		if perr != nil {
			return nil, perr
		}
		node, err = b.hfs.CreateFile(pIno, name, uint32(perm.Perm()))
		if err != nil {
			return nil, mapErr(err)
		}
	} else if err != nil {
		return nil, mapErr(err)
	}
	writable := (flag & (os.O_WRONLY | os.O_RDWR | os.O_APPEND | os.O_TRUNC | os.O_CREATE)) != 0
	if flag&os.O_TRUNC != 0 {
		if err := b.hfs.Truncate(context.Background(), node.Ino, 0); err != nil {
			return nil, mapErr(err)
		}
		node.Size = 0
	}
	off := int64(0)
	if flag&os.O_APPEND != 0 {
		off = node.Size
	}
	bf := &billyFile{hfs: b.hfs, ino: node.Ino, name: full, offset: off, writable: writable}
	if writable {
		wh, err := b.hfs.OpenWrite(context.Background(), node.Ino)
		if err != nil {
			return nil, mapErr(err)
		}
		bf.wh = wh
	}
	return bf, nil
}

func (b *billyAdapter) Stat(filename string) (os.FileInfo, error) {
	return b.Lstat(filename)
}

func (b *billyAdapter) Lstat(filename string) (os.FileInfo, error) {
	full := b.resolve(filename)
	n, err := b.hfs.LookupPath(full)
	if err != nil {
		return nil, mapErr(err)
	}
	name := path.Base(full)
	if full == "/" {
		name = "/"
	}
	return &fileInfo{name: name, node: *n}, nil
}

func (b *billyAdapter) ReadDir(p string) ([]os.FileInfo, error) {
	n, err := b.hfs.LookupPath(b.resolve(p))
	if err != nil {
		return nil, mapErr(err)
	}
	entries, err := b.hfs.ReadDir(n.Ino)
	if err != nil {
		return nil, mapErr(err)
	}
	out := make([]os.FileInfo, 0, len(entries))
	for _, e := range entries {
		out = append(out, &fileInfo{name: e.Name, node: e.Inode})
	}
	return out, nil
}

func (b *billyAdapter) MkdirAll(filename string, perm os.FileMode) error {
	_, err := b.hfs.MkdirAll(b.resolve(filename), uint32(perm.Perm()))
	return mapErr(err)
}

func (b *billyAdapter) Rename(oldpath, newpath string) error {
	op, on, err := b.parentAndName(oldpath)
	if err != nil {
		return err
	}
	np, nn, err := b.parentAndName(newpath)
	if err != nil {
		return err
	}
	return mapErr(b.hfs.Rename(op, on, np, nn))
}

func (b *billyAdapter) Remove(filename string) error {
	pIno, name, err := b.parentAndName(filename)
	if err != nil {
		return err
	}
	err = b.hfs.Unlink(pIno, name)
	if errors.Is(err, meta.ErrIsDir) {
		err = b.hfs.Rmdir(pIno, name)
	}
	return mapErr(err)
}

func (b *billyAdapter) Symlink(target, link string) error {
	pIno, name, err := b.parentAndName(link)
	if err != nil {
		return err
	}
	_, err = b.hfs.Symlink(pIno, name, target)
	return mapErr(err)
}

func (b *billyAdapter) Readlink(link string) (string, error) {
	n, err := b.hfs.LookupPath(b.resolve(link))
	if err != nil {
		return "", mapErr(err)
	}
	return n.Target, nil
}

func (b *billyAdapter) TempFile(dir, prefix string) (billy.File, error) {
	if dir == "" {
		dir = "/"
	}
	name := fmt.Sprintf("%s%d", prefix, time.Now().UnixNano())
	return b.Create(path.Join(dir, name))
}

func (b *billyAdapter) Chmod(name string, mode os.FileMode) error {
	n, err := b.hfs.LookupPath(b.resolve(name))
	if err != nil {
		return mapErr(err)
	}
	m := uint32(mode.Perm())
	return mapErr(b.hfs.SetAttr(n.Ino, &m, nil))
}

func (b *billyAdapter) Lchown(name string, uid, gid int) error { return nil }
func (b *billyAdapter) Chown(name string, uid, gid int) error  { return nil }
func (b *billyAdapter) Chtimes(name string, atime, mtime time.Time) error {
	n, err := b.hfs.LookupPath(b.resolve(name))
	if err != nil {
		return mapErr(err)
	}
	mt := mtime.UnixNano()
	return mapErr(b.hfs.SetAttr(n.Ino, nil, &mt))
}

type fileInfo struct {
	name string
	node meta.Inode
}

func (fi *fileInfo) Name() string { return fi.name }
func (fi *fileInfo) Size() int64  { return fi.node.Size }
func (fi *fileInfo) Mode() os.FileMode {
	m := os.FileMode(fi.node.Mode & 0o7777)
	switch fi.node.Kind {
	case meta.KindDir:
		return m | os.ModeDir
	case meta.KindSymlink:
		return m | os.ModeSymlink
	default:
		return m
	}
}
func (fi *fileInfo) ModTime() time.Time { return time.Unix(0, fi.node.MtimeNS) }
func (fi *fileInfo) IsDir() bool        { return fi.node.Kind == meta.KindDir }
func (fi *fileInfo) Sys() any           { return nil }

type billyFile struct {
	hfs      *vfs.FS
	ino      int64
	name     string
	mu       sync.Mutex
	offset   int64
	writable bool
	wh       *vfs.WriteHandle
}

func (f *billyFile) Name() string { return f.name }

func (f *billyFile) Read(p []byte) (int, error) {
	f.mu.Lock()
	off := f.offset
	wh := f.wh
	f.mu.Unlock()
	var n int
	var err error
	if wh != nil {
		n, err = wh.ReadAt(p, off)
	} else {
		n, err = f.hfs.ReadAt(context.Background(), f.ino, p, off)
	}
	f.mu.Lock()
	f.offset += int64(n)
	f.mu.Unlock()
	return n, err
}

func (f *billyFile) ReadAt(p []byte, off int64) (int, error) {
	if f.wh != nil {
		return f.wh.ReadAt(p, off)
	}
	return f.hfs.ReadAt(context.Background(), f.ino, p, off)
}

func (f *billyFile) Write(p []byte) (int, error) {
	f.mu.Lock()
	off := f.offset
	wh := f.wh
	f.mu.Unlock()
	var n int
	var err error
	if wh != nil {
		n, err = wh.WriteAt(p, off)
	} else {
		n, err = f.hfs.WriteAt(context.Background(), f.ino, p, off)
	}
	f.mu.Lock()
	f.offset += int64(n)
	f.mu.Unlock()
	return n, err
}

func (f *billyFile) Seek(offset int64, whence int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var base int64
	switch whence {
	case io.SeekStart:
		base = 0
	case io.SeekCurrent:
		base = f.offset
	case io.SeekEnd:
		n, err := f.hfs.GetAttr(f.ino)
		if err != nil {
			return 0, mapErr(err)
		}
		base = n.Size
	default:
		return 0, errors.New("invalid whence")
	}
	next := base + offset
	if next < 0 {
		return 0, errors.New("negative seek offset")
	}
	f.offset = next
	return next, nil
}

func (f *billyFile) Close() error {
	f.mu.Lock()
	wh := f.wh
	f.wh = nil
	f.mu.Unlock()
	if wh != nil {
		return mapErr(wh.Close())
	}
	return nil
}

func (f *billyFile) Lock() error   { return nil }
func (f *billyFile) Unlock() error { return nil }
func (f *billyFile) Truncate(size int64) error {
	if f.wh != nil {
		return mapErr(f.wh.Truncate(size))
	}
	return mapErr(f.hfs.Truncate(context.Background(), f.ino, size))
}
