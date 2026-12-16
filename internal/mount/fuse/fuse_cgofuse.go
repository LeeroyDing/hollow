//go:build windows || ((darwin || linux) && cgo && cgofuse)

package fusemount

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/winfsp/cgofuse/fuse"
	"github.com/zan/hollow/internal/meta"
	"github.com/zan/hollow/internal/vfs"
)

type Server struct {
	host   *fuse.FileSystemHost
	doneCh chan struct{}
}

func detectRuntimeLib() (libKind string, ok bool) {
	switch runtime.GOOS {
	case "darwin":
		if _, err := os.Stat("/usr/local/lib/libfuse.2.dylib"); err == nil {
			return "macfuse", true
		}
		if _, err := os.Stat("/usr/local/lib/libosxfuse.2.dylib"); err == nil {
			return "macfuse", true
		}
		if _, err := os.Stat("/usr/local/lib/libfuse-t.dylib"); err == nil {
			return "fuse-t", true
		}
		return "", false
	case "windows":
		for _, p := range []string{
			filepath.Join(os.Getenv("ProgramFiles(x86)"), "WinFsp", "bin", "winfsp-x64.dll"),
			filepath.Join(os.Getenv("ProgramFiles"), "WinFsp", "bin", "winfsp-x64.dll"),
			filepath.Join(os.Getenv("ProgramFiles(x86)"), "WinFsp", "bin", "winfsp-a64.dll"),
			filepath.Join(os.Getenv("ProgramFiles"), "WinFsp", "bin", "winfsp-a64.dll"),
		} {
			if p != "" {
				if _, err := os.Stat(p); err == nil {
					return "winfsp", true
				}
			}
		}
		return "", false
	default:
		return "libfuse", true
	}
}

func Available() bool {
	_, ok := detectRuntimeLib()
	return ok
}

func Mount(mountPoint string, hfs *vfs.FS, opt Options) (*Server, error) {
	libKind, ok := detectRuntimeLib()
	if !ok {
		if runtime.GOOS == "windows" {
			return nil, errors.New("WinFsp not found; install with 'winget install WinFsp.WinFsp'")
		}
		return nil, errors.New("neither macFUSE nor FUSE-T found; install 'brew install --cask macfuse' (FSKit) or 'brew install --cask fuse-t', or use '--mode nfs'")
	}

	if runtime.GOOS != "windows" {
		var perr error
		mountPoint, perr = prepareMountPoint(mountPoint)
		if perr != nil {
			return nil, perr
		}
	}

	fsImpl := newCgoFS(hfs)
	host := fuse.NewFileSystemHost(fsImpl)
	host.SetCapReaddirPlus(true)
	host.SetCapOpenTrunc(true)
	host.SetUseIno(true)
	if runtime.GOOS == "windows" {
		host.SetCapCaseInsensitive(false)
	}

	volName := opt.VolName
	if volName == "" {
		volName = "Hollow"
	}

	var opts []string
	opts = append(opts, "-o", "fsname=hollow")
	if opt.AllowOther {
		opts = append(opts, "-o", "allow_other")
	}

	switch runtime.GOOS {
	case "darwin":
		opts = append(opts, "-o", "volname="+volName)
		opts = append(opts, "-o", "noappledouble")
		opts = append(opts, "-o", "noapplexattr")
		opts = append(opts, "-o", "attr_timeout=5", "-o", "entry_timeout=5")
		backend := opt.Backend
		if backend == "" || backend == "auto" {
			if libKind == "macfuse" {
				backend = "fskit"
			}
		}
		if backend != "" && backend != "auto" {
			opts = append(opts, "-o", "backend="+backend)
		}
	case "windows":
		opts = append(opts, "-o", "volname="+volName)
		opts = append(opts, "-o", "uid=-1,gid=-1")
		opts = append(opts, "-o", "FileInfoTimeout=5000")
	}
	for _, extra := range opt.ExtraOpts {
		if extra != "" {
			opts = append(opts, "-o", extra)
		}
	}

	s := &Server{
		host:   host,
		doneCh: make(chan struct{}),
	}
	readyCh := make(chan bool, 1)
	fsImpl.onInit = func() {
		select {
		case readyCh <- true:
		default:
		}
	}

	go func() {
		defer close(s.doneCh)
		ok := host.Mount(mountPoint, opts)
		if !ok {
			select {
			case readyCh <- false:
			default:
			}
		}
	}()

	select {
	case ok := <-readyCh:
		if !ok {
			return nil, fmt.Errorf("cgofuse mount failed at %s (backend=%s, opts=%v)", mountPoint, libKind, opts)
		}
	case <-time.After(15 * time.Second):
		_ = host.Unmount()
		return nil, fmt.Errorf("timed out waiting for FUSE mount at %s", mountPoint)
	}
	waitMountVisible(mountPoint, 5*time.Second)
	return s, nil
}

func (s *Server) Wait() { <-s.doneCh }

func (s *Server) Unmount() error {
	if s.host != nil {
		s.host.Unmount()
	}
	return nil
}

type openHandle struct {
	ino      int64
	writable bool
	wh       *vfs.WriteHandle
	rh       *vfs.ReadHandle
}

type cgoFS struct {
	fuse.FileSystemBase
	hfs    *vfs.FS
	uid    uint32
	gid    uint32
	onInit func()

	mu      sync.RWMutex
	handles map[uint64]*openHandle
	nextFH  atomic.Uint64
}

func newCgoFS(hfs *vfs.FS) *cgoFS {
	uid := uint32(0)
	gid := uint32(0)
	if u := os.Getuid(); u >= 0 {
		uid = uint32(u)
	}
	if g := os.Getgid(); g >= 0 {
		gid = uint32(g)
	}
	return &cgoFS{
		hfs:     hfs,
		uid:     uid,
		gid:     gid,
		handles: make(map[uint64]*openHandle),
	}
}

func (f *cgoFS) Init() {
	if f.onInit != nil {
		f.onInit()
	}
}

func (f *cgoFS) allocHandle(h *openHandle) uint64 {
	fh := f.nextFH.Add(1)
	f.mu.Lock()
	f.handles[fh] = h
	f.mu.Unlock()
	return fh
}

func (f *cgoFS) getHandle(fh uint64) *openHandle {
	if fh == 0 || fh == ^uint64(0) {
		return nil
	}
	f.mu.RLock()
	h := f.handles[fh]
	f.mu.RUnlock()
	return h
}

func (f *cgoFS) delHandle(fh uint64) *openHandle {
	f.mu.Lock()
	h := f.handles[fh]
	delete(f.handles, fh)
	f.mu.Unlock()
	return h
}

func cgoErr(err error) int {
	if err == nil {
		return 0
	}
	switch {
	case errors.Is(err, meta.ErrNotFound), errors.Is(err, os.ErrNotExist):
		return -fuse.ENOENT
	case errors.Is(err, meta.ErrExists), errors.Is(err, os.ErrExist):
		return -fuse.EEXIST
	case errors.Is(err, meta.ErrNotEmpty):
		return -fuse.ENOTEMPTY
	case errors.Is(err, meta.ErrNotDir):
		return -fuse.ENOTDIR
	case errors.Is(err, meta.ErrIsDir):
		return -fuse.EISDIR
	case errors.Is(err, meta.ErrReadOnly):
		return -fuse.EROFS
	default:
		return -fuse.EIO
	}
}

func (f *cgoFS) fillStat(n *meta.Inode, st *fuse.Stat_t) {
	st.Ino = uint64(n.Ino)
	st.Size = n.Size
	st.Blocks = (n.Size + 511) / 512
	st.Blksize = 65536
	st.Uid = f.uid
	st.Gid = f.gid
	mt := fuse.NewTimespec(time.Unix(0, n.MtimeNS))
	ct := fuse.NewTimespec(time.Unix(0, n.CtimeNS))
	st.Atim = mt
	st.Mtim = mt
	st.Ctim = ct
	st.Birthtim = ct
	switch n.Kind {
	case meta.KindDir:
		st.Mode = fuse.S_IFDIR | (n.Mode & 0o7777)
		st.Nlink = 2
	case meta.KindSymlink:
		st.Mode = fuse.S_IFLNK | 0o777
		st.Nlink = 1
	default:
		st.Mode = fuse.S_IFREG | (n.Mode & 0o7777)
		st.Nlink = 1
	}
}

func (f *cgoFS) parentAndName(p string) (int64, string, error) {
	clean := path.Clean("/" + strings.TrimPrefix(p, "/"))
	if clean == "/" {
		return 1, "", errors.New("cannot operate on root")
	}
	dir := path.Dir(clean)
	base := path.Base(clean)
	pn, err := f.hfs.LookupPath(dir)
	if err != nil {
		return 0, "", err
	}
	return pn.Ino, base, nil
}

func (f *cgoFS) Statfs(p string, st *fuse.Statfs_t) int {
	const blockSize = 65536
	const totalBytes = 30 * 1024 * 1024 * 1024 * 1024 // 30 TiB virtual capacity
	st.Bsize = blockSize
	st.Frsize = blockSize
	st.Blocks = totalBytes / blockSize
	st.Bfree = (26 * 1024 * 1024 * 1024 * 1024) / blockSize
	st.Bavail = st.Bfree
	st.Files = 1_000_000_000
	st.Ffree = 999_000_000
	st.Favail = 999_000_000
	st.Namemax = 255
	return 0
}

func (f *cgoFS) Access(p string, mask uint32) int {
	if _, err := f.hfs.LookupPath(p); err != nil {
		return cgoErr(err)
	}
	return 0
}

func (f *cgoFS) Getattr(p string, st *fuse.Stat_t, fh uint64) int {
	var n *meta.Inode
	var err error
	unlinkedOpen := false
	if h := f.getHandle(fh); h != nil {
		n, err = f.hfs.GetAttr(h.ino)
		if errors.Is(err, meta.ErrNotFound) {
			if h.wh != nil {
				if sn := h.wh.Stat(); sn != nil {
					n, err = sn, nil
					unlinkedOpen = true
				}
			} else if h.rh != nil {
				if sn := h.rh.Stat(); sn != nil {
					n, err = sn, nil
					unlinkedOpen = true
				}
			}
		}
	} else {
		n, err = f.hfs.LookupPath(p)
		if err == nil {
			if live, gerr := f.hfs.GetAttr(n.Ino); gerr == nil {
				n = live
			}
		}
	}
	if err != nil {
		return cgoErr(err)
	}
	f.fillStat(n, st)
	if unlinkedOpen {
		st.Nlink = 0
	}
	return 0
}

func (f *cgoFS) Opendir(p string) (int, uint64) {
	n, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err), ^uint64(0)
	}
	if n.Kind != meta.KindDir {
		return -fuse.ENOTDIR, ^uint64(0)
	}
	return 0, f.allocHandle(&openHandle{ino: n.Ino})
}

func (f *cgoFS) Readdir(p string, fill func(name string, stat *fuse.Stat_t, ofst int64) bool, ofst int64, fh uint64) int {
	var dirIno int64
	if h := f.getHandle(fh); h != nil {
		dirIno = h.ino
	} else {
		n, err := f.hfs.LookupPath(p)
		if err != nil {
			return cgoErr(err)
		}
		dirIno = n.Ino
	}
	dirNode, err := f.hfs.GetAttr(dirIno)
	if err != nil {
		return cgoErr(err)
	}
	var dotStat fuse.Stat_t
	f.fillStat(dirNode, &dotStat)
	if !fill(".", &dotStat, 0) {
		return 0
	}
	if !fill("..", &dotStat, 0) {
		return 0
	}
	entries, err := f.hfs.ReadDir(dirIno)
	if err != nil {
		return cgoErr(err)
	}
	for _, e := range entries {
		var st fuse.Stat_t
		node := e.Inode
		f.fillStat(&node, &st)
		if !fill(e.Name, &st, 0) {
			break
		}
	}
	return 0
}

func (f *cgoFS) Releasedir(p string, fh uint64) int {
	f.delHandle(fh)
	return 0
}

func (f *cgoFS) Open(p string, flags int) (int, uint64) {
	n, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err), ^uint64(0)
	}
	if n.Kind == meta.KindDir {
		return -fuse.EISDIR, ^uint64(0)
	}
	writable := (flags & (fuse.O_WRONLY | fuse.O_RDWR | fuse.O_APPEND | fuse.O_TRUNC)) != 0
	if flags&fuse.O_TRUNC != 0 {
		if err := f.hfs.Truncate(context.Background(), n.Ino, 0); err != nil {
			return cgoErr(err), ^uint64(0)
		}
	}
	if !writable {
		f.hfs.RecordOpenAccess(n.Ino)
	}
	oh := &openHandle{ino: n.Ino, writable: writable}
	if writable {
		wh, err := f.hfs.OpenWrite(context.Background(), n.Ino)
		if err != nil {
			return cgoErr(err), ^uint64(0)
		}
		oh.wh = wh
	} else {
		rh, err := f.hfs.OpenRead(n.Ino)
		if err != nil {
			return cgoErr(err), ^uint64(0)
		}
		oh.rh = rh
	}
	return 0, f.allocHandle(oh)
}

func (f *cgoFS) Create(p string, flags int, mode uint32) (int, uint64) {
	pIno, name, err := f.parentAndName(p)
	if err != nil {
		return cgoErr(err), ^uint64(0)
	}
	n, err := f.hfs.CreateFile(pIno, name, mode&0o7777)
	if errors.Is(err, meta.ErrExists) && flags&fuse.O_EXCL == 0 {
		n, err = f.hfs.Lookup(pIno, name)
		if err == nil && flags&fuse.O_TRUNC != 0 {
			_ = f.hfs.Truncate(context.Background(), n.Ino, 0)
		}
	}
	if err != nil {
		return cgoErr(err), ^uint64(0)
	}
	wh, err := f.hfs.OpenWrite(context.Background(), n.Ino)
	if err != nil {
		return cgoErr(err), ^uint64(0)
	}
	return 0, f.allocHandle(&openHandle{ino: n.Ino, writable: true, wh: wh})
}

func (f *cgoFS) Read(p string, buff []byte, ofst int64, fh uint64) int {
	if h := f.getHandle(fh); h != nil {
		if h.wh != nil {
			n, err := h.wh.ReadAt(buff, ofst)
			if err != nil && !errors.Is(err, io.EOF) {
				return cgoErr(err)
			}
			return n
		}
		if h.rh != nil {
			n, err := h.rh.ReadAt(context.Background(), buff, ofst)
			if err != nil && !errors.Is(err, io.EOF) {
				return cgoErr(err)
			}
			return n
		}
		n, err := f.hfs.ReadAt(context.Background(), h.ino, buff, ofst)
		if err != nil && !errors.Is(err, io.EOF) {
			return cgoErr(err)
		}
		return n
	}
	node, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err)
	}
	n, err := f.hfs.ReadAt(context.Background(), node.Ino, buff, ofst)
	if err != nil && !errors.Is(err, io.EOF) {
		return cgoErr(err)
	}
	return n
}

func (f *cgoFS) Write(p string, buff []byte, ofst int64, fh uint64) int {
	if h := f.getHandle(fh); h != nil && h.wh != nil {
		n, err := h.wh.WriteAt(buff, ofst)
		if err != nil {
			return cgoErr(err)
		}
		return n
	}
	node, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err)
	}
	n, err := f.hfs.WriteAt(context.Background(), node.Ino, buff, ofst)
	if err != nil {
		return cgoErr(err)
	}
	return n
}

func (f *cgoFS) Truncate(p string, size int64, fh uint64) int {
	if h := f.getHandle(fh); h != nil && h.wh != nil {
		return cgoErr(h.wh.Truncate(size))
	}
	node, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err)
	}
	return cgoErr(f.hfs.Truncate(context.Background(), node.Ino, size))
}

func (f *cgoFS) Flush(p string, fh uint64) int {
	if h := f.getHandle(fh); h != nil && h.wh != nil {
		return cgoErr(h.wh.Flush())
	}
	return 0
}

func (f *cgoFS) Fsync(p string, datasync bool, fh uint64) int {
	return f.Flush(p, fh)
}

func (f *cgoFS) Release(p string, fh uint64) int {
	if h := f.delHandle(fh); h != nil {
		if h.wh != nil {
			return cgoErr(h.wh.Close())
		}
		if h.rh != nil {
			return cgoErr(h.rh.Close())
		}
	}
	return 0
}

func (f *cgoFS) Mkdir(p string, mode uint32) int {
	pIno, name, err := f.parentAndName(p)
	if err != nil {
		return cgoErr(err)
	}
	_, err = f.hfs.Mkdir(pIno, name, mode&0o7777)
	return cgoErr(err)
}

func (f *cgoFS) Unlink(p string) int {
	pIno, name, err := f.parentAndName(p)
	if err != nil {
		return cgoErr(err)
	}
	return cgoErr(f.hfs.Unlink(pIno, name))
}

func (f *cgoFS) Rmdir(p string) int {
	pIno, name, err := f.parentAndName(p)
	if err != nil {
		return cgoErr(err)
	}
	return cgoErr(f.hfs.Rmdir(pIno, name))
}

func (f *cgoFS) Rename(oldpath, newpath string) int {
	op, on, err := f.parentAndName(oldpath)
	if err != nil {
		return cgoErr(err)
	}
	np, nn, err := f.parentAndName(newpath)
	if err != nil {
		return cgoErr(err)
	}
	return cgoErr(f.hfs.Rename(op, on, np, nn))
}

func (f *cgoFS) Symlink(target, newpath string) int {
	pIno, name, err := f.parentAndName(newpath)
	if err != nil {
		return cgoErr(err)
	}
	_, err = f.hfs.Symlink(pIno, name, target)
	return cgoErr(err)
}

func (f *cgoFS) Readlink(p string) (int, string) {
	n, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err), ""
	}
	return 0, n.Target
}

func (f *cgoFS) Chmod(p string, mode uint32) int {
	n, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err)
	}
	m := mode & 0o7777
	return cgoErr(f.hfs.SetAttr(n.Ino, &m, nil))
}

func (f *cgoFS) Chown(p string, uid, gid uint32) int { return 0 }

func (f *cgoFS) Utimens(p string, tmsp []fuse.Timespec) int {
	n, err := f.hfs.LookupPath(p)
	if err != nil {
		return cgoErr(err)
	}
	var mtimeNS int64
	if len(tmsp) >= 2 {
		mtimeNS = tmsp[1].Time().UnixNano()
	} else {
		mtimeNS = time.Now().UnixNano()
	}
	return cgoErr(f.hfs.SetAttr(n.Ino, nil, &mtimeNS))
}
