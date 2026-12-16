package hsync

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/wspl/hollow/internal/crypto"
	"github.com/wspl/hollow/internal/meta"
)

const PrefixBackups = "backups/"

var backupSnapAAD = []byte("hollow-sync-backup-snap-v1")

// BackupEntry describes one directory, regular file, or symlink captured in an
// immutable point-in-time backup snapshot.
type BackupEntry struct {
	RelPath     string         `json:"p"`
	Kind        meta.InodeKind `json:"k"`
	Mode        uint32         `json:"m"`
	Size        int64          `json:"sz,omitempty"`
	MtimeNS     int64          `json:"mt,omitempty"`
	Target      string         `json:"t,omitempty"`
	ContentHash string         `json:"ch,omitempty"`
	Extents     []ExtentRef    `json:"ext,omitempty"`
}

// BackupSnapshot is a self-contained, encrypted point-in-time manifest of a
// vault subtree (typically produced by `hollow backup`). Because it embeds
// BlobRecords for every referenced extent, any machine with the master key can
// restore the snapshot directly without replaying journals.
type BackupSnapshot struct {
	Version      uint32                `json:"v"`
	ID           string                `json:"id"`
	FolderID     string                `json:"folder_id,omitempty"`
	RemotePrefix string                `json:"prefix"`
	DeviceID     string                `json:"dev"`
	Policy       string                `json:"policy,omitempty"`
	Note         string                `json:"note,omitempty"`
	CreatedNS    int64                 `json:"ts"`
	TreeHash     string                `json:"tree_hash"`
	FileCount    int                   `json:"files"`
	DirCount     int                   `json:"dirs"`
	TotalBytes   int64                 `json:"bytes"`
	Entries      []BackupEntry         `json:"entries"`
	Blobs        map[string]BlobRecord `json:"blobs,omitempty"`
}

// BackupSnapshotSummary holds lightweight metadata for listing snapshots.
type BackupSnapshotSummary struct {
	ID           string `json:"id"`
	RemoteID     string `json:"remote_id"`
	FolderID     string `json:"folder_id,omitempty"`
	RemotePrefix string `json:"remote_prefix"`
	DeviceID     string `json:"device_id"`
	Policy       string `json:"policy,omitempty"`
	Note         string `json:"note,omitempty"`
	CreatedNS    int64  `json:"created_ns"`
	TreeHash     string `json:"tree_hash"`
	FileCount    int    `json:"file_count"`
	DirCount     int    `json:"dir_count"`
	TotalBytes   int64  `json:"total_bytes"`
}

func BackupSnapshotObjectPath(snapID string) string {
	clean := strings.Trim(strings.ReplaceAll(snapID, "/", "_"), ".")
	return fmt.Sprintf("%s%s.bsnap.enc", PrefixBackups, clean)
}

func EncodeBackupSnapshot(masterKey [32]byte, snap *BackupSnapshot) ([]byte, error) {
	if snap.Version == 0 {
		snap.Version = WireFormatVersion
	}
	raw, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	return crypto.EncryptEnvelope(masterKey, backupSnapAAD, raw)
}

func DecodeBackupSnapshot(masterKey [32]byte, enc []byte) (*BackupSnapshot, error) {
	raw, err := crypto.DecryptEnvelope(masterKey, backupSnapAAD, enc)
	if err != nil {
		return nil, err
	}
	var snap BackupSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("decode backup snapshot: %w", err)
	}
	if snap.Version != WireFormatVersion {
		return nil, fmt.Errorf("unsupported backup snapshot version %d", snap.Version)
	}
	return &snap, nil
}

// PutBackupSnapshot encrypts and uploads a backup snapshot manifest to the sync store.
func PutBackupSnapshot(ctx context.Context, st ObjectStore, masterKey [32]byte, snap *BackupSnapshot) (string, error) {
	enc, err := EncodeBackupSnapshot(masterKey, snap)
	if err != nil {
		return "", err
	}
	return st.PutObject(ctx, BackupSnapshotObjectPath(snap.ID), enc)
}

// ListBackupSnapshots lists and decrypts all backup snapshots in the vault, sorted newest first.
func ListBackupSnapshots(ctx context.Context, st ObjectStore, masterKey [32]byte) ([]BackupSnapshotSummary, error) {
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, err
	}
	out := make([]BackupSnapshotSummary, 0, len(objs))
	for _, o := range objs {
		if !strings.HasSuffix(o.Path, ".bsnap.enc") {
			continue
		}
		enc, gerr := st.GetObject(ctx, o.RemoteID)
		if gerr != nil {
			return nil, fmt.Errorf("read backup snapshot %s: %w", o.Path, gerr)
		}
		snap, derr := DecodeBackupSnapshot(masterKey, enc)
		if derr != nil {
			return nil, fmt.Errorf("decrypt backup snapshot %s: %w", o.Path, derr)
		}
		out = append(out, BackupSnapshotSummary{
			ID:           snap.ID,
			RemoteID:     o.RemoteID,
			FolderID:     snap.FolderID,
			RemotePrefix: snap.RemotePrefix,
			DeviceID:     snap.DeviceID,
			Policy:       snap.Policy,
			Note:         snap.Note,
			CreatedNS:    snap.CreatedNS,
			TreeHash:     snap.TreeHash,
			FileCount:    snap.FileCount,
			DirCount:     snap.DirCount,
			TotalBytes:   snap.TotalBytes,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedNS != out[j].CreatedNS {
			return out[i].CreatedNS > out[j].CreatedNS
		}
		return out[i].ID > out[j].ID
	})
	return out, nil
}

// GetBackupSnapshot fetches and decrypts a backup snapshot by ID.
func GetBackupSnapshot(ctx context.Context, st ObjectStore, masterKey [32]byte, snapID string) (*BackupSnapshot, string, error) {
	want := BackupSnapshotObjectPath(snapID)
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, "", err
	}
	for _, o := range objs {
		if o.Path == want {
			enc, gerr := st.GetObject(ctx, o.RemoteID)
			if gerr != nil {
				return nil, "", gerr
			}
			snap, derr := DecodeBackupSnapshot(masterKey, enc)
			if derr != nil {
				return nil, "", derr
			}
			return snap, o.RemoteID, nil
		}
	}
	return nil, "", fmt.Errorf("backup snapshot %q not found", snapID)
}

// DeleteBackupSnapshot removes a backup snapshot manifest from the vault so GC can reclaim its blobs.
func DeleteBackupSnapshot(ctx context.Context, st ObjectStore, snapID string) error {
	want := BackupSnapshotObjectPath(snapID)
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return err
	}
	for _, o := range objs {
		if o.Path == want {
			return st.DeleteObject(ctx, o.RemoteID)
		}
	}
	return fmt.Errorf("backup snapshot %q not found", snapID)
}

// CollectBackupSnapshotBlobs returns the union of all blob hashes referenced by every
// live backup snapshot in the vault so multi-device GC never deletes packs needed for restore.
func CollectBackupSnapshotBlobs(ctx context.Context, st ObjectStore, masterKey [32]byte) (map[string]bool, error) {
	objs, err := st.ListObjects(ctx, PrefixBackups)
	if err != nil {
		return nil, err
	}
	pinned := make(map[string]bool)
	for _, o := range objs {
		if !strings.HasSuffix(o.Path, ".bsnap.enc") {
			continue
		}
		enc, gerr := st.GetObject(ctx, o.RemoteID)
		if gerr != nil {
			return nil, fmt.Errorf("read backup snapshot %s for GC: %w", o.Path, gerr)
		}
		snap, derr := DecodeBackupSnapshot(masterKey, enc)
		if derr != nil {
			return nil, fmt.Errorf("decode backup snapshot %s for GC: %w", o.Path, derr)
		}
		for h := range snap.Blobs {
			pinned[h] = true
		}
		for _, ent := range snap.Entries {
			for _, ex := range ent.Extents {
				if ex.BlobHash != "" {
					pinned[ex.BlobHash] = true
				}
			}
		}
	}
	return pinned, nil
}
