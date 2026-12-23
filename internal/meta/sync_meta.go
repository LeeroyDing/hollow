package meta

import (
	"database/sql"
	"errors"
	"path"
	"sort"
	"strings"
	"time"
)

// SyncPackSpec describes an immutable cloud pack and its blobs to upsert during remote sync.
type SyncPackSpec struct {
	Pack  Pack
	Blobs []Blob
}

// SyncNodeSpec describes one projected POSIX entry to materialize into SQLite during remote sync.
type SyncNodeSpec struct {
	Path         string
	Name         string
	Kind         InodeKind
	ObjID        string
	MergedObjs   string
	Mode         uint32
	Size         int64
	MtimeNS      int64
	Target       string
	HeadRev      string
	ConflictRev  string
	ConflictKind string
	Extents      []Extent
}

// SaveSyncKV atomically persists an opaque sync state blob inside meta.db.
func (s *Store) SaveSyncKV(key string, val []byte) error {
	if !s.oplogEnabled.Load() {
		_, err := s.wdb.Exec(`INSERT INTO sync_kv (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, val)
		return err
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT INTO sync_kv (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, val); err != nil {
		return err
	}
	if err := s.appendOplogTx(tx, opSaveSyncKV, opSaveSyncKVPayload{Key: key, Value: val}); err != nil {
		return err
	}
	return tx.Commit()
}

// LoadSyncKV reads a persisted sync state blob from meta.db (returns ErrNotFound if absent).
func (s *Store) LoadSyncKV(key string) ([]byte, error) {
	var val []byte
	err := s.rdb.QueryRow(`SELECT value FROM sync_kv WHERE key = ?`, key).Scan(&val)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	return val, err
}

// SetHeadRev records the newly published CRDT revision OpID for ino and clears base_rev.
func (s *Store) SetHeadRev(ino int64, headRev string) error {
	if !s.oplogEnabled.Load() {
		_, err := s.wdb.Exec(`UPDATE inodes SET head_rev = ?, base_rev = '' WHERE ino = ?`, headRev, ino)
		return err
	}
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	durable, err := s.isDurableInoTx(tx, ino)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE inodes SET head_rev = ?, base_rev = '' WHERE ino = ?`, headRev, ino); err != nil {
		return err
	}
	if durable {
		if err := s.appendOplogTx(tx, opSetHeadRev, opSetHeadRevPayload{Ino: ino, HeadRev: headRev}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// RmdirWithInfo removes an empty directory and returns its RemovedInode sync metadata.
func (s *Store) RmdirWithInfo(parentIno int64, name string) (RemovedInode, error) {
	tx, err := s.wdb.Begin()
	if err != nil {
		return RemovedInode{}, err
	}
	defer tx.Rollback()
	var rem RemovedInode
	var kind InodeKind
	err = tx.QueryRow(`SELECT d.child_ino, i.kind, i.state, i.local_path, i.obj_id, i.merged_objs, i.conflict_rev, i.conflict_kind FROM dents d JOIN inodes i ON d.child_ino=i.ino WHERE d.parent_ino=? AND d.name=?`,
		parentIno, name).Scan(&rem.Ino, &kind, &rem.State, &rem.LocalPath, &rem.ObjID, &rem.MergedObjs, &rem.ConflictRev, &rem.ConflictKind)
	if errors.Is(err, sql.ErrNoRows) {
		return RemovedInode{}, ErrNotFound
	}
	if err != nil {
		return RemovedInode{}, err
	}
	if kind != KindDir {
		return RemovedInode{}, ErrNotDir
	}
	var cnt int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM dents WHERE parent_ino = ?`, rem.Ino).Scan(&cnt); err != nil {
		return RemovedInode{}, err
	}
	if cnt > 0 {
		return RemovedInode{}, ErrNotEmpty
	}
	if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND name = ?`, parentIno, name); err != nil {
		return RemovedInode{}, err
	}
	if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, rem.Ino); err != nil {
		return RemovedInode{}, err
	}
	now := time.Now().UnixNano()
	_, _ = tx.Exec(`UPDATE inodes SET mtime_ns = ?, ctime_ns = ? WHERE ino = ?`, now, now, parentIno)
	if err := s.appendOplogTx(tx, opRmdir, opRmdirPayload{
		ParentIno:     parentIno,
		Name:          name,
		ChildIno:      rem.Ino,
		ParentMtimeNS: now,
		ParentCtimeNS: now,
	}); err != nil {
		return RemovedInode{}, err
	}
	return rem, tx.Commit()
}

// LookupParentOf returns the current (parentIno, name) dirent pointing to childIno.
func (s *Store) LookupParentOf(childIno int64) (parentIno int64, name string, err error) {
	err = s.rdb.QueryRow(`SELECT parent_ino, name FROM dents WHERE child_ino = ? LIMIT 1`, childIno).Scan(&parentIno, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, "", ErrNotFound
	}
	return parentIno, name, err
}

// ApplySyncProjection reconciles remote packs/blobs and a deterministic CRDT projection into SQLite
// inside ONE atomic transaction while strictly protecting all StateLocalDirty, StateLocalOnly,
// and actively open-for-write inodes (and their ancestor directories).
//
// incomplete reports that some inodes were left alone because they hold local changes or an open
// writer. The projection has to be applied again once they are settled.
func (s *Store) ApplySyncProjection(packs []SyncPackSpec, nodes []SyncNodeSpec, openWriteInos map[int64]bool) (incomplete bool, err error) {
	err = s.applySyncProjection(packs, nodes, openWriteInos, &incomplete)
	return incomplete, err
}

func (s *Store) applySyncProjection(packs []SyncPackSpec, nodes []SyncNodeSpec, openWriteInos map[int64]bool, incomplete *bool) error {
	tx, err := s.wdb.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	for _, ps := range packs {
		if ps.Pack.PackID == "" {
			continue
		}
		if _, err := tx.Exec(`INSERT OR IGNORE INTO packs (pack_id, remote_id, size, blob_count, created_ns) VALUES (?, ?, ?, ?, ?)`,
			ps.Pack.PackID, ps.Pack.RemoteID, ps.Pack.Size, ps.Pack.BlobCount, ps.Pack.CreatedNS); err != nil {
			return err
		}
		for _, b := range ps.Blobs {
			if _, err := tx.Exec(`
				INSERT INTO blobs (hash, pack_id, pack_offset, enc_len, raw_len, flags)
				VALUES (?, ?, ?, ?, ?, ?)
				ON CONFLICT(hash) DO UPDATE SET
					pack_id = excluded.pack_id,
					pack_offset = excluded.pack_offset,
					enc_len = excluded.enc_len,
					raw_len = excluded.raw_len,
					flags = excluded.flags`,
				b.Hash, b.PackID, b.PackOffset, b.EncLen, b.RawLen, b.Flags); err != nil {
				return err
			}
		}
	}

	type objKey struct {
		objID       string
		conflictRev string
	}
	existingByIno := make(map[int64]Inode)
	existingByObj := make(map[objKey]int64)
	rows, err := tx.Query(`SELECT ` + inodeCols + ` FROM inodes`)
	if err != nil {
		return err
	}
	for rows.Next() {
		n, serr := scanInode(rows)
		if serr != nil {
			rows.Close()
			return serr
		}
		existingByIno[n.Ino] = n
		if n.ObjID != "" {
			existingByObj[objKey{objID: n.ObjID, conflictRev: n.ConflictRev}] = n.Ino
		}
	}
	rows.Close()

	parentOf := make(map[int64]int64)
	dentNameOf := make(map[int64]string)
	dRows, err := tx.Query(`SELECT parent_ino, name, child_ino FROM dents`)
	if err != nil {
		return err
	}
	for dRows.Next() {
		var p, c int64
		var nm string
		if err := dRows.Scan(&p, &nm, &c); err != nil {
			dRows.Close()
			return err
		}
		parentOf[c] = p
		dentNameOf[c] = nm
	}
	dRows.Close()

	protected := make(map[int64]bool)
	protected[1] = true
	for ino, n := range existingByIno {
		if n.State == StateLocalDirty || n.State == StateLocalOnly || openWriteInos[ino] {
			*incomplete = true
			cur := ino
			for steps := 0; cur > 0 && steps <= len(existingByIno)+2; steps++ {
				protected[cur] = true
				if cur == 1 {
					break
				}
				cur = parentOf[cur]
			}
		}
	}

	type dentKey struct {
		parent int64
		name   string
	}
	protectedDent := make(map[dentKey]int64)
	for ino := range protected {
		if ino == 1 {
			continue
		}
		if p, ok := parentOf[ino]; ok {
			protectedDent[dentKey{parent: p, name: dentNameOf[ino]}] = ino
		}
	}

	sorted := make([]SyncNodeSpec, 0, len(nodes))
	for _, sn := range nodes {
		if sn.Path == "/" || sn.Path == "" {
			continue
		}
		sorted = append(sorted, sn)
	}
	sort.Slice(sorted, func(i, j int) bool {
		di := strings.Count(sorted[i].Path, "/")
		dj := strings.Count(sorted[j].Path, "/")
		if di != dj {
			return di < dj
		}
		return sorted[i].Path < sorted[j].Path
	})

	for childIno, parIno := range parentOf {
		if !protected[childIno] {
			if _, err := tx.Exec(`DELETE FROM dents WHERE parent_ino = ? AND child_ino = ?`, parIno, childIno); err != nil {
				return err
			}
		}
	}

	now := time.Now().UnixNano()
	pathToIno := map[string]int64{"/": 1}
	liveInos := map[int64]bool{1: true}

	for _, sn := range sorted {
		parPath := path.Dir(sn.Path)
		parIno, ok := pathToIno[parPath]
		if !ok {
			parIno = 1
		}
		key := objKey{objID: sn.ObjID, conflictRev: sn.ConflictRev}
		ino, exists := existingByObj[key]

		if exists && protected[ino] {
			if sn.Kind == KindDir && sn.MergedObjs != "" {
				_, _ = tx.Exec(`UPDATE inodes SET merged_objs = ? WHERE ino = ?`, sn.MergedObjs, ino)
			}
			pathToIno[sn.Path] = ino
			liveInos[ino] = true
			continue
		}

		if exists {
			old := existingByIno[ino]
			newState := old.State
			if sn.Kind == KindDir {
				newState = StateCachedClean
			} else if old.HeadRev != sn.HeadRev || old.Size != sn.Size {
				newState = StateCloudOnly
			}
			mt := sn.MtimeNS
			if mt == 0 {
				mt = now
			}
			if _, err := tx.Exec(`
				UPDATE inodes
				SET kind = ?, mode = ?, size = ?, mtime_ns = ?, ctime_ns = ?, state = ?,
				    target = ?, merged_objs = ?, head_rev = ?, conflict_kind = ?
				WHERE ino = ?`,
				sn.Kind, sn.Mode, sn.Size, mt, now, newState,
				sn.Target, sn.MergedObjs, sn.HeadRev, sn.ConflictKind, ino); err != nil {
				return err
			}
			if sn.Kind == KindFile && (old.HeadRev != sn.HeadRev || old.Size != sn.Size) {
				if _, err := tx.Exec(`DELETE FROM extents WHERE ino = ?`, ino); err != nil {
					return err
				}
				for _, e := range sn.Extents {
					if _, err := tx.Exec(`INSERT INTO extents (ino, file_offset, length, blob_hash) VALUES (?, ?, ?, ?)`,
						ino, e.FileOffset, e.Length, e.BlobHash); err != nil {
						return err
					}
				}
			}
		} else {
			newState := StateCloudOnly
			if sn.Kind == KindDir {
				newState = StateCachedClean
			}
			mt := sn.MtimeNS
			if mt == 0 {
				mt = now
			}
			res, err := tx.Exec(`
				INSERT INTO inodes (kind, mode, size, mtime_ns, ctime_ns, state, target, closed_at_ns, obj_id, merged_objs, head_rev, conflict_rev, conflict_kind)
				VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				sn.Kind, sn.Mode, sn.Size, mt, now, newState, sn.Target, now,
				sn.ObjID, sn.MergedObjs, sn.HeadRev, sn.ConflictRev, sn.ConflictKind)
			if err != nil {
				return err
			}
			ino, err = res.LastInsertId()
			if err != nil {
				return err
			}
			existingByObj[key] = ino
			for _, e := range sn.Extents {
				if _, err := tx.Exec(`INSERT INTO extents (ino, file_offset, length, blob_hash) VALUES (?, ?, ?, ?)`,
					ino, e.FileOffset, e.Length, e.BlobHash); err != nil {
					return err
				}
			}
		}

		name := sn.Name
		if occIno, clash := protectedDent[dentKey{parent: parIno, name: name}]; clash && occIno != ino {
			suffix := sn.ObjID
			if len(suffix) > 6 {
				suffix = suffix[:6]
			}
			name = name + " (remote-" + suffix + ")"
		}
		if _, err := tx.Exec(`INSERT OR REPLACE INTO dents (parent_ino, name, child_ino) VALUES (?, ?, ?)`, parIno, name, ino); err != nil {
			return err
		}
		pathToIno[sn.Path] = ino
		liveInos[ino] = true
	}

	for ino := range existingByIno {
		if ino == 1 || protected[ino] || liveInos[ino] {
			continue
		}
		if _, err := tx.Exec(`DELETE FROM inodes WHERE ino = ?`, ino); err != nil {
			return err
		}
	}
	if err := s.markForceBaseTx(tx); err != nil {
		return err
	}
	return tx.Commit()
}
