package crypto

import (
	"bytes"
	"testing"
)

func TestEncryptDecryptDeltaRoundTripAndAADBinding(t *testing.T) {
	var key, wrongKey [32]byte
	key[0] = 0x42
	wrongKey[0] = 0x99

	raw := bytes.Repeat([]byte(`{"op":"commit_pack","pack_id":"p_abc"}`), 50)
	enc, err := EncryptDelta(key, "20261219T165500.000Z", 10, 42, raw)
	if err != nil {
		t.Fatalf("EncryptDelta: %v", err)
	}
	dec, err := DecryptDelta(key, "20261219T165500.000Z", 10, 42, enc)
	if err != nil {
		t.Fatalf("DecryptDelta: %v", err)
	}
	if !bytes.Equal(dec, raw) {
		t.Fatalf("decrypted payload mismatch")
	}

	// Wrong key, wrong baseID, wrong seqs, and tampered bytes must all fail authentication!
	if _, err := DecryptDelta(wrongKey, "20261219T165500.000Z", 10, 42, enc); err == nil {
		t.Fatalf("expected error for wrong key")
	}
	if _, err := DecryptDelta(key, "20261219T165501.000Z", 10, 42, enc); err == nil {
		t.Fatalf("expected error for swapped baseID")
	}
	if _, err := DecryptDelta(key, "20261219T165500.000Z", 11, 42, enc); err == nil {
		t.Fatalf("expected error for modified fromSeq")
	}
	if _, err := DecryptDelta(key, "20261219T165500.000Z", 10, 43, enc); err == nil {
		t.Fatalf("expected error for modified toSeq")
	}
	tampered := append([]byte(nil), enc...)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := DecryptDelta(key, "20261219T165500.000Z", 10, 42, tampered); err == nil {
		t.Fatalf("expected error for tampered ciphertext")
	}
}
