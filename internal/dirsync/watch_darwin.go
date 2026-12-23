//go:build darwin && cgo

package dirsync

/*
#cgo LDFLAGS: -framework CoreServices
#include <CoreServices/CoreServices.h>
#include <dispatch/dispatch.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/attr.h>
#include <sys/mount.h>
#include <sys/param.h>
#include <unistd.h>

extern void hollowFSEvents(uintptr_t handle, size_t n, char **paths, FSEventStreamEventFlags *flags);

static void hollowFSEventsCallback(ConstFSEventStreamRef stream, void *info, size_t n, void *paths,
                                   const FSEventStreamEventFlags flags[], const FSEventStreamEventId ids[]) {
	hollowFSEvents((uintptr_t)info, n, (char **)paths, (FSEventStreamEventFlags *)flags);
}

typedef struct {
	FSEventStreamRef stream;
	dispatch_queue_t queue;
} hollowWatch;

static int hollowWatchStart(const char *path, uintptr_t handle, hollowWatch *w) {
	CFStringRef s = CFStringCreateWithFileSystemRepresentation(NULL, path);
	if (s == NULL) return 0;
	CFArrayRef paths = CFArrayCreate(NULL, (const void **)&s, 1, &kCFTypeArrayCallBacks);
	CFRelease(s);
	FSEventStreamContext ctx = {0, (void *)handle, NULL, NULL, NULL};
	w->stream = FSEventStreamCreate(NULL, hollowFSEventsCallback, &ctx, paths, kFSEventStreamEventIdSinceNow, 0.05,
		kFSEventStreamCreateFlagFileEvents | kFSEventStreamCreateFlagNoDefer | kFSEventStreamCreateFlagWatchRoot);
	CFRelease(paths);
	if (w->stream == NULL) return 0;
	w->queue = dispatch_queue_create("hollow.dirsync.watch", DISPATCH_QUEUE_SERIAL);
	FSEventStreamSetDispatchQueue(w->stream, w->queue);
	if (!FSEventStreamStart(w->stream)) {
		FSEventStreamInvalidate(w->stream);
		FSEventStreamRelease(w->stream);
		dispatch_release(w->queue);
		return 0;
	}
	return 1;
}

static void hollowNoop(void *unused) {}

static void hollowWatchStop(hollowWatch w) {
	FSEventStreamStop(w.stream);
	FSEventStreamInvalidate(w.stream);
	dispatch_sync_f(w.queue, NULL, hollowNoop); // a callback that already started ends first
	FSEventStreamRelease(w.stream);
	dispatch_release(w.queue);
}

// Resolves links and spelling the way FSEvents reports paths. The result needs PATH_MAX bytes.
static int hollowRealPath(const char *path, char *out) {
	int fd = open(path, O_RDONLY | O_CLOEXEC);
	if (fd < 0) return 0;
	int ok = fcntl(fd, F_GETPATH, out) == 0;
	close(fd);
	return ok;
}

static int hollowIsLocal(const char *path) {
	struct statfs st;
	return statfs(path, &st) == 0 && (st.f_flags & MNT_LOCAL) != 0 && strstr(st.f_fstypename, "fuse") == NULL;
}

// Returns 1 if name is the spelling stored on disk, 0 if it differs, -1 if that cannot be read.
static int hollowExactName(const char *path, const char *name) {
	struct attrlist al = {0};
	al.bitmapcount = ATTR_BIT_MAP_COUNT;
	al.commonattr = ATTR_CMN_NAME;
	struct {
		uint32_t len;
		attrreference_t ref;
		char data[NAME_MAX * 3 + 1];
	} __attribute__((aligned(4), packed)) buf;
	if (getattrlist(path, &al, &buf, sizeof(buf), FSOPT_NOFOLLOW) != 0) return -1;
	return strcmp((char *)&buf.ref + buf.ref.attr_dataoffset, name) == 0;
}
*/
import "C"

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime/cgo"
	"strings"
	"sync"
	"unsafe"
)

type fsEventsWatch struct {
	root   string
	h      watchHandler
	w      C.hollowWatch
	handle cgo.Handle
	stop   sync.Once
	failed sync.Once
}

func watchDir(root string, h watchHandler) (io.Closer, error) {
	cRoot := C.CString(root)
	defer C.free(unsafe.Pointer(cRoot))
	if C.hollowIsLocal(cRoot) == 0 {
		return nil, fmt.Errorf("%w on network and FUSE volumes", errNoFileEvents)
	}
	real := (*C.char)(C.malloc(C.PATH_MAX))
	defer C.free(unsafe.Pointer(real))
	if C.hollowRealPath(cRoot, real) == 0 {
		return nil, fmt.Errorf("fsevents: cannot resolve %s", root)
	}
	w := &fsEventsWatch{root: C.GoString(real), h: h}
	w.handle = cgo.NewHandle(w)
	if C.hollowWatchStart(real, C.uintptr_t(w.handle), &w.w) == 0 {
		w.handle.Delete()
		return nil, fmt.Errorf("fsevents: cannot watch %s", w.root)
	}
	return w, nil
}

func (w *fsEventsWatch) Close() error {
	w.stop.Do(func() {
		C.hollowWatchStop(w.w)
		w.handle.Delete()
	})
	return nil
}

//export hollowFSEvents
func hollowFSEvents(handle C.uintptr_t, n C.size_t, paths **C.char, flags *C.FSEventStreamEventFlags) {
	w := cgo.Handle(handle).Value().(*fsEventsWatch)
	ps := unsafe.Slice(paths, int(n))
	fs := unsafe.Slice(flags, int(n))
	for i, p := range ps {
		w.event(C.GoString(p), uint32(fs[i]))
	}
}

func (w *fsEventsWatch) event(path string, flags uint32) {
	if flags&C.kFSEventStreamEventFlagRootChanged != 0 {
		w.failed.Do(func() { w.h.lost(errors.New("fsevents: the synced folder was moved or deleted")) })
		return
	}
	path = strings.TrimSuffix(path, "/")
	rel := ""
	if path != w.root {
		var inside bool
		if rel, inside = strings.CutPrefix(path, strings.TrimSuffix(w.root, "/")+"/"); !inside {
			w.h.changed("", true)
			return
		}
	}
	if rel == FolderMarkerName || rel == stagingDirName || strings.HasPrefix(rel, stagingDirName+"/") {
		return
	}
	const rescan = C.kFSEventStreamEventFlagMustScanSubDirs | C.kFSEventStreamEventFlagUserDropped |
		C.kFSEventStreamEventFlagKernelDropped | C.kFSEventStreamEventFlagMount | C.kFSEventStreamEventFlagUnmount
	const arrived = C.kFSEventStreamEventFlagItemCreated | C.kFSEventStreamEventFlagItemRenamed
	w.h.changed(rel, flags&rescan != 0 || flags&C.kFSEventStreamEventFlagItemIsDir != 0 && flags&arrived != 0)
}

// hasExactName reports whether the last element of path is spelled as on disk. APFS usually finds
// a file under any case, so after a rename from a.txt to A.txt both paths seem to exist.
func hasExactName(path string) bool {
	cPath, cName := C.CString(path), C.CString(filepath.Base(path))
	defer C.free(unsafe.Pointer(cPath))
	defer C.free(unsafe.Pointer(cName))
	return C.hollowExactName(cPath, cName) != 0
}
