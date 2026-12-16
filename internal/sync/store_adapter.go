package hsync

import (
	"context"
	"errors"

	"github.com/wspl/hollow/internal/store"
)

// BackendObjectStore adapts a store.Backend (that also implements store.SyncObjectStore,
// and optionally store.SyncChangeFeed) into hsync.ObjectStore (+ hsync.ChangeFeed).
type BackendObjectStore struct {
	backend store.Backend
	sos     store.SyncObjectStore
	cf      store.SyncChangeFeed
}

func NewBackendObjectStore(b store.Backend) (*BackendObjectStore, error) {
	sos, ok := b.(store.SyncObjectStore)
	if !ok {
		return nil, errors.New("backend does not implement SyncObjectStore")
	}
	cf, _ := b.(store.SyncChangeFeed)
	return &BackendObjectStore{backend: b, sos: sos, cf: cf}, nil
}

func (a *BackendObjectStore) PutObject(ctx context.Context, objPath string, data []byte) (string, error) {
	return a.sos.PutObject(ctx, objPath, data)
}

func (a *BackendObjectStore) ListObjects(ctx context.Context, prefix string) ([]CloudObject, error) {
	list, err := a.sos.ListObjects(ctx, prefix)
	if err != nil {
		return nil, err
	}
	out := make([]CloudObject, len(list))
	for i, s := range list {
		out[i] = CloudObject{
			Path:     s.Name,
			RemoteID: s.RemoteID,
			Size:     s.Size,
			ModTime:  s.ModTime,
		}
	}
	return out, nil
}

func (a *BackendObjectStore) GetObject(ctx context.Context, remoteID string) ([]byte, error) {
	return a.backend.GetRange(ctx, remoteID, 0, -1)
}

func (a *BackendObjectStore) TrashObject(ctx context.Context, remoteID string) error {
	return a.backend.Trash(ctx, remoteID)
}

func (a *BackendObjectStore) DeleteObject(ctx context.Context, remoteID string) error {
	return a.backend.Delete(ctx, remoteID)
}

func (a *BackendObjectStore) PollChanges(ctx context.Context, pageToken string) (string, []CloudObject, bool, error) {
	if a.cf == nil {
		return "", nil, true, nil
	}
	tok, list, reset, err := a.cf.PollSyncChanges(ctx, pageToken)
	if err != nil || reset {
		return tok, nil, reset, err
	}
	out := make([]CloudObject, len(list))
	for i, s := range list {
		out[i] = CloudObject{
			Path:     s.Name,
			RemoteID: s.RemoteID,
			Size:     s.Size,
			ModTime:  s.ModTime,
		}
	}
	return tok, out, false, nil
}
