package store

import (
	"context"
	"io"
	"sync/atomic"
	"time"
)

// SnapshotInfo describes an encrypted metadata snapshot stored on the backend.
type SnapshotInfo struct {
	Name     string
	RemoteID string
	Size     int64
	ModTime  time.Time
}

// Stats tracks backend API calls and bytes transferred.
type Stats struct {
	GetRequests atomic.Int64
	GetBytes    atomic.Int64
	PutRequests atomic.Int64
	PutBytes    atomic.Int64
	Retries     atomic.Int64
}

// Backend abstracts immutable pack object storage (Google Drive, LocalDir, etc.).
type Backend interface {
	// PutPack uploads an immutable pack and returns its backend-specific remoteID.
	PutPack(ctx context.Context, packID string, data []byte) (remoteID string, err error)
	// GetRange reads [offset, offset+length) from remoteID. If length < 0, reads the entire object.
	GetRange(ctx context.Context, remoteID string, offset, length int64) ([]byte, error)
	// Trash moves remoteID to trash (30-day recovery safety net on Drive; trash/ dir on LocalDir).
	Trash(ctx context.Context, remoteID string) error
	// Delete removes remoteID permanently.
	Delete(ctx context.Context, remoteID string) error
	// PutSnapshot uploads an encrypted metadata snapshot file.
	PutSnapshot(ctx context.Context, name string, r io.Reader, size int64) (remoteID string, err error)
	// ListSnapshots lists metadata snapshots newest-first.
	ListSnapshots(ctx context.Context) ([]SnapshotInfo, error)
	// ListPacks lists all non-trashed .hpk pack objects currently stored on the backend (for orphan GC).
	ListPacks(ctx context.Context) ([]SnapshotInfo, error)
	// Stats returns transfer counters.
	Stats() *Stats
}
