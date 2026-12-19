package crypto

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/zeebo/blake3"
	"golang.org/x/crypto/chacha20poly1305"
)

const deltaMagic = "HLWD1"

func deriveDeltaKey(masterKey [32]byte) [32]byte {
	h, err := blake3.NewKeyed(masterKey[:])
	if err != nil {
		panic(err)
	}
	_, _ = h.Write([]byte("hollow-v1-meta-delta"))
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func deltaAAD(baseID string, fromSeq, toSeq int64) []byte {
	return []byte(fmt.Sprintf("%s|%s|%d|%d", deltaMagic, baseID, fromSeq, toSeq))
}

// EncryptDelta zstd-compresses and XChaCha20-Poly1305 encrypts a metadata delta batch,
// binding (baseID, fromSeq, toSeq) into the AEAD associated data so cross-base swaps,
// sequence tampering, or renames are cryptographically rejected during recovery.
func EncryptDelta(masterKey [32]byte, baseID string, fromSeq, toSeq int64, raw []byte) ([]byte, error) {
	key := deriveDeltaKey(masterKey)
	aead, err := chacha20poly1305.NewX(key[:])
	if err != nil {
		return nil, err
	}
	comp := zstdEncFast.EncodeAll(raw, nil)
	nonce := make([]byte, chacha20poly1305.NonceSizeX)
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	out := make([]byte, 0, len(deltaMagic)+len(nonce)+len(comp)+chacha20poly1305.Overhead)
	out = append(out, deltaMagic...)
	out = append(out, nonce...)
	out = aead.Seal(out, nonce, comp, deltaAAD(baseID, fromSeq, toSeq))
	return out, nil
}

// DecryptDelta verifies the HLWD1 header and (baseID, fromSeq, toSeq) AAD, decrypts,
// and zstd-decompresses a metadata delta batch produced by EncryptDelta.
func DecryptDelta(masterKey [32]byte, baseID string, fromSeq, toSeq int64, enc []byte) ([]byte, error) {
	minLen := len(deltaMagic) + chacha20poly1305.NonceSizeX + chacha20poly1305.Overhead
	if len(enc) < minLen || !bytes.Equal(enc[:len(deltaMagic)], []byte(deltaMagic)) {
		return nil, errors.New("invalid HLWD1 delta envelope")
	}
	key := deriveDeltaKey(masterKey)
	aead, err := chacha20poly1305.NewX(key[:])
	if err != nil {
		return nil, err
	}
	nonce := enc[len(deltaMagic) : len(deltaMagic)+chacha20poly1305.NonceSizeX]
	ct := enc[len(deltaMagic)+chacha20poly1305.NonceSizeX:]
	comp, err := aead.Open(nil, nonce, ct, deltaAAD(baseID, fromSeq, toSeq))
	if err != nil {
		return nil, fmt.Errorf("decrypt HLWD1 delta (%s %d..%d): %w", baseID, fromSeq, toSeq, err)
	}
	plain, err := zstdDec.DecodeAll(comp, nil)
	if err != nil {
		return nil, fmt.Errorf("decompress HLWD1 delta: %w", err)
	}
	return plain, nil
}
