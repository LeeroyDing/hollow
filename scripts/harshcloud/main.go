// harshcloud is a deterministic local high-latency, rate-limited, bandwidth-shaped
// cloud object storage emulator for reproducible Hollow vs rclone benchmarking.
//
// Both protocol endpoints (/drive/v3/... for Hollow's GDrive client and /webdav/...
// for rclone mount + crypt) pass through the EXACT same RTT, RPS quota, and bandwidth
// token-bucket shaper, with zero external network variance.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"flag"
	"fmt"
	"io"
	"log"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
)

type shaper struct {
	rtt    time.Duration
	rpsLim *rate.Limiter
	bwLim  *rate.Limiter

	requests atomic.Int64
	getReqs  atomic.Int64
	putReqs  atomic.Int64
	delReqs  atomic.Int64
	listReqs atomic.Int64
	rxBytes  atomic.Int64
	txBytes  atomic.Int64
}

func newShaper(rtt time.Duration, rps float64, bwMbps float64) *shaper {
	var rpsLim *rate.Limiter
	if rps > 0 {
		burst := int(rps)
		if burst < 1 {
			burst = 1
		}
		rpsLim = rate.NewLimiter(rate.Limit(rps), burst)
	}
	var bwLim *rate.Limiter
	if bwMbps > 0 {
		bps := (bwMbps * 1000 * 1000) / 8.0
		burst := max(int(bps/4), 256*1024)
		bwLim = rate.NewLimiter(rate.Limit(bps), burst)
	}
	return &shaper{rtt: rtt, rpsLim: rpsLim, bwLim: bwLim}
}

func (s *shaper) throttleBytes(ctx context.Context, n int) error {
	if s.bwLim == nil || n <= 0 {
		return nil
	}
	const step = 64 * 1024
	for rem := n; rem > 0; {
		take := min(rem, step)
		if err := s.bwLim.WaitN(ctx, take); err != nil {
			return err
		}
		rem -= take
	}
	return nil
}

type shapedBody struct {
	ctx    context.Context
	rc     io.ReadCloser
	shaper *shaper
}

func (b *shapedBody) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if n > 0 {
		b.shaper.rxBytes.Add(int64(n))
		_ = b.shaper.throttleBytes(b.ctx, n)
	}
	return n, err
}

func (b *shapedBody) Close() error { return b.rc.Close() }

type shapedResponseWriter struct {
	http.ResponseWriter
	ctx    context.Context
	shaper *shaper
}

func (w *shapedResponseWriter) Write(p []byte) (int, error) {
	if err := w.shaper.throttleBytes(w.ctx, len(p)); err != nil {
		return 0, err
	}
	n, err := w.ResponseWriter.Write(p)
	if n > 0 {
		w.shaper.txBytes.Add(int64(n))
	}
	return n, err
}

func (s *shaper) wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/_") {
			next.ServeHTTP(w, r)
			return
		}
		if r.Method == "OPTIONS" {
			next.ServeHTTP(w, r)
			return
		}
		s.requests.Add(1)
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			if strings.Contains(r.URL.RawQuery, "q=") {
				s.listReqs.Add(1)
			} else {
				s.getReqs.Add(1)
			}
		case http.MethodPost, http.MethodPut:
			s.putReqs.Add(1)
		case http.MethodDelete, http.MethodPatch:
			s.delReqs.Add(1)
		case "PROPFIND":
			s.listReqs.Add(1)
		case "MKCOL", "MOVE":
			s.putReqs.Add(1)
		}

		if s.rpsLim != nil {
			if err := s.rpsLim.Wait(r.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusRequestTimeout)
				return
			}
		}
		if s.rtt > 0 {
			timer := time.NewTimer(s.rtt)
			select {
			case <-r.Context().Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if r.Body != nil {
			r.Body = &shapedBody{ctx: r.Context(), rc: r.Body, shaper: s}
		}
		sw := &shapedResponseWriter{ResponseWriter: w, ctx: r.Context(), shaper: s}
		next.ServeHTTP(sw, r)
	})
}

func (s *shaper) statsJSON() map[string]int64 {
	return map[string]int64{
		"requests":  s.requests.Load(),
		"get_reqs":  s.getReqs.Load(),
		"put_reqs":  s.putReqs.Load(),
		"del_reqs":  s.delReqs.Load(),
		"list_reqs": s.listReqs.Load(),
		"rx_bytes":  s.rxBytes.Load(),
		"tx_bytes":  s.txBytes.Load(),
	}
}

func (s *shaper) reset() {
	s.requests.Store(0)
	s.getReqs.Store(0)
	s.putReqs.Store(0)
	s.delReqs.Store(0)
	s.listReqs.Store(0)
	s.rxBytes.Store(0)
	s.txBytes.Store(0)
}

type driveItem struct {
	ID       string
	Name     string
	MimeType string
	Parent   string
	Trashed  bool
	Size     int64
	ModTime  time.Time
	DataPath string
}

type driveSession struct {
	Name   string
	Parent string
	Buf    bytes.Buffer
}

type driveServer struct {
	mu       sync.RWMutex
	rootDir  string
	items    map[string]*driveItem
	sessions map[string]*driveSession
}

func newDriveServer(rootDir string) *driveServer {
	_ = os.MkdirAll(rootDir, 0o700)
	return &driveServer{
		rootDir:  rootDir,
		items:    make(map[string]*driveItem),
		sessions: make(map[string]*driveSession),
	}
}

func randID() string {
	var b [10]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

var (
	reNameEq   = regexp.MustCompile(`name='([^']+)'`)
	reParentIn = regexp.MustCompile(`'([^']+)' in parents`)
	reFolder   = regexp.MustCompile(`mimeType='application/vnd\.google-apps\.folder'`)
)

func (d *driveServer) handleUpload(w http.ResponseWriter, r *http.Request) {
	if sid := r.URL.Query().Get("upload_id"); sid != "" && r.Method == http.MethodPut {
		chunk, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		d.mu.Lock()
		sess, ok := d.sessions[sid]
		if !ok {
			d.mu.Unlock()
			http.Error(w, "unknown session", 404)
			return
		}
		sess.Buf.Write(chunk)
		cr := r.Header.Get("Content-Range")
		done := true
		if strings.HasPrefix(cr, "bytes ") {
			spec := strings.TrimPrefix(cr, "bytes ")
			parts := strings.Split(spec, "/")
			if len(parts) == 2 && parts[1] != "*" {
				rng := strings.Split(parts[0], "-")
				if len(rng) == 2 {
					var end, total int64
					fmt.Sscanf(rng[1], "%d", &end)
					fmt.Sscanf(parts[1], "%d", &total)
					if end+1 < total {
						done = false
					}
				}
			}
		}
		if !done {
			d.mu.Unlock()
			w.WriteHeader(308)
			return
		}
		data := append([]byte(nil), sess.Buf.Bytes()...)
		name, parent := sess.Name, sess.Parent
		delete(d.sessions, sid)
		d.mu.Unlock()

		item := d.saveFile(name, parent, data)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": item.ID, "size": fmt.Sprintf("%d", item.Size)})
		return
	}

	uploadType := r.URL.Query().Get("uploadType")
	if uploadType == "resumable" && r.Method == http.MethodPost {
		var meta struct {
			Name    string   `json:"name"`
			Parents []string `json:"parents"`
		}
		_ = json.NewDecoder(r.Body).Decode(&meta)
		par := "root"
		if len(meta.Parents) > 0 {
			par = meta.Parents[0]
		}
		sid := randID()
		d.mu.Lock()
		d.sessions[sid] = &driveSession{Name: meta.Name, Parent: par}
		d.mu.Unlock()
		w.Header().Set("Location", fmt.Sprintf("http://%s/upload/drive/v3/files?uploadType=resumable&upload_id=%s", r.Host, sid))
		w.WriteHeader(200)
		return
	}

	if uploadType == "multipart" && r.Method == http.MethodPost {
		_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		mr := multipart.NewReader(r.Body, params["boundary"])
		var meta struct {
			Name    string   `json:"name"`
			Parents []string `json:"parents"`
		}
		var data []byte
		for {
			part, perr := mr.NextPart()
			if perr == io.EOF {
				break
			}
			if perr != nil {
				http.Error(w, perr.Error(), 400)
				return
			}
			b, _ := io.ReadAll(part)
			if strings.Contains(part.Header.Get("Content-Type"), "application/json") {
				_ = json.Unmarshal(b, &meta)
			} else {
				data = b
			}
		}
		par := "root"
		if len(meta.Parents) > 0 {
			par = meta.Parents[0]
		}
		item := d.saveFile(meta.Name, par, data)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": item.ID, "size": fmt.Sprintf("%d", item.Size)})
		return
	}
	http.Error(w, "unsupported upload", 400)
}

func (d *driveServer) saveFile(name, parent string, data []byte) *driveItem {
	id := randID()
	dp := filepath.Join(d.rootDir, id)
	_ = os.WriteFile(dp, data, 0o600)
	it := &driveItem{
		ID:       id,
		Name:     name,
		MimeType: "application/octet-stream",
		Parent:   parent,
		Size:     int64(len(data)),
		ModTime:  time.Now().UTC(),
		DataPath: dp,
	}
	d.mu.Lock()
	d.items[id] = it
	d.mu.Unlock()
	return it
}

func (d *driveServer) handleFiles(w http.ResponseWriter, r *http.Request) {
	rel := strings.TrimPrefix(r.URL.Path, "/drive/v3/files")
	rel = strings.TrimPrefix(rel, "/")

	if rel == "" {
		if r.Method == http.MethodPost {
			var body struct {
				Name     string   `json:"name"`
				MimeType string   `json:"mimeType"`
				Parents  []string `json:"parents"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			par := "root"
			if len(body.Parents) > 0 {
				par = body.Parents[0]
			}
			id := randID()
			d.mu.Lock()
			d.items[id] = &driveItem{
				ID:       id,
				Name:     body.Name,
				MimeType: body.MimeType,
				Parent:   par,
				ModTime:  time.Now().UTC(),
			}
			d.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]string{"id": id})
			return
		}
		if r.Method == http.MethodGet {
			q := r.URL.Query().Get("q")
			wantName := ""
			if m := reNameEq.FindStringSubmatch(q); len(m) == 2 {
				wantName = strings.ReplaceAll(m[1], `\'`, `'`)
			}
			wantParent := ""
			if m := reParentIn.FindStringSubmatch(q); len(m) == 2 {
				wantParent = m[1]
			}
			wantFolder := reFolder.MatchString(q)
			wantNotTrashed := strings.Contains(q, "trashed=false")

			d.mu.RLock()
			var list []*driveItem
			for _, it := range d.items {
				if wantNotTrashed && it.Trashed {
					continue
				}
				if wantParent != "" && it.Parent != wantParent {
					continue
				}
				if wantName != "" && it.Name != wantName {
					continue
				}
				if wantFolder && it.MimeType != "application/vnd.google-apps.folder" {
					continue
				}
				list = append(list, it)
			}
			d.mu.RUnlock()
			sort.Slice(list, func(i, j int) bool { return list[i].Name > list[j].Name })
			files := make([]map[string]any, 0, len(list))
			for _, it := range list {
				files = append(files, map[string]any{
					"id":           it.ID,
					"name":         it.Name,
					"size":         fmt.Sprintf("%d", it.Size),
					"modifiedTime": it.ModTime.Format(time.RFC3339Nano),
				})
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"files": files})
			return
		}
	}

	id, _ := url.PathUnescape(rel)
	switch r.Method {
	case http.MethodGet:
		d.mu.RLock()
		it, ok := d.items[id]
		d.mu.RUnlock()
		if !ok || it.DataPath == "" {
			http.Error(w, "not found", 404)
			return
		}
		f, err := os.Open(it.DataPath)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		defer f.Close()
		http.ServeContent(w, r, it.Name, it.ModTime, f)
	case http.MethodPatch:
		var body struct {
			Trashed bool `json:"trashed"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		d.mu.Lock()
		if it, ok := d.items[id]; ok {
			it.Trashed = body.Trashed
		}
		d.mu.Unlock()
		w.WriteHeader(200)
	case http.MethodDelete:
		d.mu.Lock()
		if it, ok := d.items[id]; ok {
			if it.DataPath != "" {
				_ = os.Remove(it.DataPath)
			}
			delete(d.items, id)
		}
		d.mu.Unlock()
		w.WriteHeader(204)
	default:
		http.Error(w, "method not allowed", 405)
	}
}

type davServer struct {
	rootDir string
}

func (d *davServer) resolve(urlPath string) (string, string, error) {
	rel := strings.TrimPrefix(urlPath, "/webdav")
	clean := path.Clean("/" + rel)
	if strings.Contains(clean, "..") {
		return "", "", fmt.Errorf("bad path")
	}
	return filepath.Join(d.rootDir, filepath.FromSlash(strings.TrimPrefix(clean, "/"))), clean, nil
}

func (d *davServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	abs, clean, err := d.resolve(r.URL.Path)
	if err != nil {
		http.Error(w, err.Error(), 400)
		return
	}
	switch r.Method {
	case http.MethodOptions:
		w.Header().Set("DAV", "1, 2")
		w.Header().Set("Allow", "OPTIONS, GET, HEAD, PUT, DELETE, MKCOL, PROPFIND, MOVE")
		w.WriteHeader(200)
	case "MKCOL":
		if err := os.MkdirAll(abs, 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(201)
	case http.MethodPut:
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		tmp := abs + ".davtmp." + randID()
		f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		_, cerr := io.Copy(f, r.Body)
		_ = f.Close()
		if cerr != nil {
			_ = os.Remove(tmp)
			http.Error(w, cerr.Error(), 500)
			return
		}
		if err := os.Rename(tmp, abs); err != nil {
			_ = os.Remove(tmp)
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(201)
	case http.MethodGet, http.MethodHead:
		f, err := os.Open(abs)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		defer f.Close()
		fi, err := f.Stat()
		if err != nil || fi.IsDir() {
			http.Error(w, "not found", 404)
			return
		}
		http.ServeContent(w, r, fi.Name(), fi.ModTime(), f)
	case http.MethodDelete:
		if err := os.RemoveAll(abs); err != nil && !os.IsNotExist(err) {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(204)
	case "MOVE":
		destRaw := r.Header.Get("Destination")
		du, err := url.Parse(destRaw)
		if err != nil {
			http.Error(w, "bad dest", 400)
			return
		}
		dstAbs, _, err := d.resolve(du.Path)
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		_ = os.MkdirAll(filepath.Dir(dstAbs), 0o755)
		if err := os.Rename(abs, dstAbs); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(201)
	case "PROPFIND":
		fi, err := os.Stat(abs)
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		depth := r.Header.Get("Depth")
		var buf bytes.Buffer
		buf.WriteString(`<?xml version="1.0" encoding="utf-8"?><D:multistatus xmlns:D="DAV:">`)
		writeResp := func(href string, info os.FileInfo) {
			if info.IsDir() && !strings.HasSuffix(href, "/") {
				href += "/"
			}
			var escHref bytes.Buffer
			_ = xml.EscapeText(&escHref, []byte(href))
			buf.WriteString(`<D:response><D:href>`)
			buf.Write(escHref.Bytes())
			buf.WriteString(`</D:href><D:propstat><D:prop>`)
			if info.IsDir() {
				buf.WriteString(`<D:resourcetype><D:collection/></D:resourcetype>`)
			} else {
				buf.WriteString(`<D:resourcetype/>`)
				fmt.Fprintf(&buf, `<D:getcontentlength>%d</D:getcontentlength>`, info.Size())
			}
			fmt.Fprintf(&buf, `<D:getlastmodified>%s</D:getlastmodified>`, info.ModTime().UTC().Format(http.TimeFormat))
			buf.WriteString(`</D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)
		}
		baseHref := "/webdav"
		if clean != "/" {
			baseHref = "/webdav" + escapeURLPath(clean)
		}
		writeResp(baseHref, fi)
		if fi.IsDir() && depth != "0" {
			entries, _ := os.ReadDir(abs)
			for _, e := range entries {
				if strings.Contains(e.Name(), ".davtmp.") {
					continue
				}
				ci, err := e.Info()
				if err != nil {
					continue
				}
				childClean := path.Join(clean, e.Name())
				writeResp("/webdav"+escapeURLPath(childClean), ci)
			}
		}
		buf.WriteString(`</D:multistatus>`)
		w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		w.WriteHeader(207)
		_, _ = w.Write(buf.Bytes())
	default:
		http.Error(w, "method not allowed", 405)
	}
}

func escapeURLPath(p string) string {
	parts := strings.Split(p, "/")
	for i, s := range parts {
		parts[i] = url.PathEscape(s)
	}
	return strings.Join(parts, "/")
}

func main() {
	addr := flag.String("addr", "127.0.0.1:18765", "listen address")
	root := flag.String("root", "", "storage root directory")
	rtt := flag.Duration("rtt", 800*time.Millisecond, "simulated per-request network RTT")
	rps := flag.Float64("rps", 25, "simulated account API rate limit (req/s)")
	bwMbps := flag.Float64("bw-mbps", 100, "simulated shared bandwidth ceiling in Mbps (e.g. 100 = 12.5 MB/s)")
	flag.Parse()

	if *root == "" {
		dir, err := os.MkdirTemp("", "harshcloud-*")
		if err != nil {
			log.Fatal(err)
		}
		*root = dir
	}
	driveDir := filepath.Join(*root, "drive")
	davDir := filepath.Join(*root, "webdav")
	_ = os.MkdirAll(driveDir, 0o700)
	_ = os.MkdirAll(davDir, 0o700)

	sh := newShaper(*rtt, *rps, *bwMbps)
	ds := newDriveServer(driveDir)
	dav := &davServer{rootDir: davDir}

	mux := http.NewServeMux()
	mux.HandleFunc("/_stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(sh.statsJSON())
	})
	mux.HandleFunc("/_reset", func(w http.ResponseWriter, r *http.Request) {
		sh.reset()
		w.WriteHeader(204)
	})
	mux.HandleFunc("/upload/drive/v3/files", ds.handleUpload)
	mux.HandleFunc("/drive/v3/files", ds.handleFiles)
	mux.HandleFunc("/drive/v3/files/", ds.handleFiles)
	mux.Handle("/webdav", dav)
	mux.Handle("/webdav/", dav)

	log.Printf("harshcloud listening on http://%s (rtt=%s rps=%.0f bw=%.0fMbps root=%s)", *addr, *rtt, *rps, *bwMbps, *root)
	srv := &http.Server{Addr: *addr, Handler: sh.wrap(mux)}
	log.Fatal(srv.ListenAndServe())
}
