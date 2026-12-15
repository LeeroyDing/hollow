package store

import (
	"bytes"
	"context"
	"testing"
)

func TestLocalDirBackend(t *testing.T) {
	ctx := context.Background()
	b, err := NewLocalDir(t.TempDir(), 0)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("0123456789abcdef"), 1024)
	rid, err := b.PutPack(ctx, "pack_a1", payload)
	if err != nil {
		t.Fatal(err)
	}
	part, err := b.GetRange(ctx, rid, 100, 256)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(part, payload[100:356]) {
		t.Fatal("range read mismatch")
	}
	full, err := b.GetRange(ctx, rid, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(full, payload) {
		t.Fatal("full read mismatch")
	}
	if err := b.Delete(ctx, rid); err != nil {
		t.Fatal(err)
	}
}
