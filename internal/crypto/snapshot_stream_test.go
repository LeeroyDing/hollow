package crypto

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"testing"
)

func TestSnapshotStreamRoundTripAndCompat(t *testing.T) {
	var key [32]byte
	_, _ = rand.Read(key[:])

	incomp := make([]byte, 90*1024+13)
	_, _ = rand.Read(incomp)

	cases := []struct {
		name     string
		data     []byte
		chunkMax int
	}{
		{"empty", nil, 8192},
		{"one_byte", []byte("Z"), 8192},
		{"exact_chunk", bytes.Repeat([]byte("SQLite format 3\x00"), 1024), 8192},
		{"compressible_multi", bytes.Repeat([]byte("hollow-inode-row-payload-0123456789abcdef"), 5000), 4096},
		{"incompressible_multi", incomp, 8192},
		{"default_chunk", append(bytes.Repeat([]byte("A"), 300*1024), incomp...), SnapshotStreamChunkSize},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var enc bytes.Buffer
			if err := EncryptSnapshotStreamWithChunkSize(key, bytes.NewReader(tc.data), &enc, tc.chunkMax); err != nil {
				t.Fatalf("EncryptSnapshotStream: %v", err)
			}
			encBytes := enc.Bytes()
			if !IsStreamingSnapshot(encBytes) {
				t.Fatalf("expected IsStreamingSnapshot=true")
			}

			// 1. Streaming decrypt
			var dec bytes.Buffer
			if err := DecryptSnapshotStream(key, bytes.NewReader(encBytes), &dec); err != nil {
				t.Fatalf("DecryptSnapshotStream: %v", err)
			}
			if !bytes.Equal(dec.Bytes(), tc.data) {
				t.Fatalf("stream decrypt mismatch: got %d want %d", dec.Len(), len(tc.data))
			}

			// 2. Legacy DecryptSnapshot slice helper must also decode HLWS2 seamlessly
			dec2, err := DecryptSnapshot(key, encBytes)
			if err != nil {
				t.Fatalf("DecryptSnapshot(HLWS2): %v", err)
			}
			if !bytes.Equal(dec2, tc.data) {
				t.Fatalf("DecryptSnapshot(HLWS2) mismatch")
			}
		})
	}

	// 3. Backward compatibility: legacy v1 EncryptSnapshot must be decoded by DecryptSnapshotStream
	legacyRaw := bytes.Repeat([]byte("legacy-v1-sqlite-db-page-content"), 2000)
	legacyEnc, err := EncryptSnapshot(key, legacyRaw)
	if err != nil {
		t.Fatalf("EncryptSnapshot v1: %v", err)
	}
	if IsStreamingSnapshot(legacyEnc) {
		t.Fatalf("legacy v1 envelope should not match HLWS2 header")
	}
	var legacyOut bytes.Buffer
	if err := DecryptSnapshotStream(key, bytes.NewReader(legacyEnc), &legacyOut); err != nil {
		t.Fatalf("DecryptSnapshotStream(v1): %v", err)
	}
	if !bytes.Equal(legacyOut.Bytes(), legacyRaw) {
		t.Fatalf("legacy v1 round-trip mismatch")
	}
}

func TestSnapshotStreamTamperAndTruncationRejection(t *testing.T) {
	var key, wrongKey [32]byte
	_, _ = rand.Read(key[:])
	_, _ = rand.Read(wrongKey[:])

	// Incompressible payload forces >= 4 chunks at chunkMax=4096.
	raw := make([]byte, 20*1024)
	_, _ = rand.Read(raw)

	var encBuf bytes.Buffer
	if err := EncryptSnapshotStreamWithChunkSize(key, bytes.NewReader(raw), &encBuf, 4096); err != nil {
		t.Fatal(err)
	}
	enc := encBuf.Bytes()

	// Locate frame offsets inside enc (after 32-byte header).
	type frameSpan struct {
		start   int
		end     int
		isFinal uint8
	}
	var spans []frameSpan
	for pos := snapshotStreamHeaderSize; pos < len(enc); {
		pLen := int(binary.LittleEndian.Uint32(enc[pos : pos+4]))
		isFin := enc[pos+4]
		end := pos + 5 + pLen + 16
		spans = append(spans, frameSpan{start: pos, end: end, isFinal: isFin})
		pos = end
	}
	if len(spans) < 3 {
		t.Fatalf("expected >= 3 frames, got %d", len(spans))
	}

	expectFail := func(name string, k [32]byte, data []byte) {
		t.Helper()
		var out bytes.Buffer
		if err := DecryptSnapshotStream(k, bytes.NewReader(data), &out); err == nil {
			t.Errorf("[%s] expected decryption error, got nil (decoded %d bytes)", name, out.Len())
		}
	}

	// 1. Wrong master key
	expectFail("wrong_key", wrongKey, enc)

	// 2. Mid-header truncation
	expectFail("trunc_header", key, enc[:12])

	// 3. Mid-frame truncation
	expectFail("trunc_mid_frame", key, enc[:spans[1].start+10])

	// 4. Clean chunk-boundary truncation (dropping final frame!)
	expectFail("trunc_missing_final", key, enc[:spans[len(spans)-1].start])

	// 5. Flip isFinal on frame 0 to forge early EOF
	forgedEarlyFinal := append([]byte(nil), enc[:spans[0].end]...)
	forgedEarlyFinal[spans[0].start+4] = 1
	expectFail("forged_early_final", key, forgedEarlyFinal)

	// 6. Swap frame 0 and frame 1
	swapped := make([]byte, 0, len(enc))
	swapped = append(swapped, enc[:snapshotStreamHeaderSize]...)
	swapped = append(swapped, enc[spans[1].start:spans[1].end]...)
	swapped = append(swapped, enc[spans[0].start:spans[0].end]...)
	swapped = append(swapped, enc[spans[2].start:]...)
	expectFail("swapped_frames", key, swapped)

	// 7. Duplicate frame 0
	duped := make([]byte, 0, len(enc)+spans[0].end-spans[0].start)
	duped = append(duped, enc[:spans[0].end]...)
	duped = append(duped, enc[spans[0].start:]...)
	expectFail("duplicated_frame", key, duped)

	// 8. Trailing garbage byte after final frame
	trailing := append(append([]byte(nil), enc...), 0x42)
	expectFail("trailing_garbage", key, trailing)

	// 9. Header salt byte flipped (breaks KDF + AAD)
	badHdr := append([]byte(nil), enc...)
	badHdr[20] ^= 0x01
	expectFail("tampered_header_salt", key, badHdr)

	// 10. Valid zstd stream ending inside chunk 0 (isFinal=0) with missing final frame:
	//     must fail even though zstd.Reader reaches zstd end-of-frame!
	var hdr [snapshotStreamHeaderSize]byte
	copy(hdr[0:5], snapshotStreamMagic)
	hdr[5] = snapshotStreamVersion
	hdr[6] = snapshotStreamCompZstd
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], 8192)
	_, _ = rand.Read(hdr[12:32])
	aead, err := deriveSnapshotStreamAEAD(key, hdr)
	if err != nil {
		t.Fatal(err)
	}
	compValid := zstdEncFast.EncodeAll([]byte("complete zstd payload"), nil)
	var crafted bytes.Buffer
	crafted.Write(hdr[:])
	cw := &chunkAEADWriter{
		dst:      &crafted,
		aead:     aead,
		header:   hdr,
		chunkMax: 8192,
		buf:      append([]byte(nil), compValid...),
		outBuf:   make([]byte, 0, 5+len(compValid)+16),
	}
	// Emit complete zstd frame with isFinal=0 and omit the final frame!
	if err := cw.flushChunk(0); err != nil {
		t.Fatal(err)
	}
	expectFail("zstd_eof_before_final_frame", key, crafted.Bytes())
}
