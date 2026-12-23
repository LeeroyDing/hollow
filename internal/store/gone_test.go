package store

import (
	"context"
	"testing"
	"time"
)

// A device killed between deleting an object and recording it asks for the deletion again. When
// Drive's 404 counted as a failure, a device never got past that object: every later heartbeat
// stayed in the cloud.
func TestDeletingWhatIsGoneSucceeds(t *testing.T) {
	local, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string]Backend{
		"localdir": local,
		"gdrive":   newTestGDrive(t, newFakeDriveServer(t), false),
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for what, remove := range map[string]func(context.Context, string) error{"delete": b.Delete, "trash": b.Trash} {
				id, err := b.PutPack(ctx, "pack-"+what, []byte("data"))
				if err != nil {
					t.Fatal(err)
				}
				if err := b.Delete(ctx, id); err != nil {
					t.Fatal(err)
				}
				if err := remove(ctx, id); err != nil {
					t.Errorf("%s of an object that is gone: %v", what, err)
				}
				if _, err := b.GetRange(ctx, id, 0, -1); err == nil {
					t.Error("reading an object that is gone succeeded")
				}
			}
		})
	}
}
