package crypto

import (
	"bytes"
	"testing"
)

func TestFramedRoundTripAndPartialRead(t *testing.T) {
	var mk [32]byte
	for i := range mk {
		mk[i] = byte(i + 1)
	}
	// 200 KiB incompressible random-ish data (4 frames: 64K, 64K, 64K, 8K)
	raw, err := RandomBytes(200 * 1024)
	if err != nil {
		t.Fatal(err)
	}
	h := HashBytes(raw)
	enc, flags, err := EncryptBlob(mk, h, raw, true)
	if err != nil {
		t.Fatal(err)
	}
	if flags != FlagFramedRaw {
		t.Fatalf("expected FlagFramedRaw for random data, got %d", flags)
	}
	if int64(len(enc)) != FramedCipherLen(int64(len(raw))) {
		t.Fatalf("cipher len %d != expected %d", len(enc), FramedCipherLen(int64(len(raw))))
	}

	got, err := DecryptBlob(mk, h, enc, int64(len(raw)), flags)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatal("full round-trip mismatch")
	}

	// Partial read spanning frames 1..2 (offset 70000, len 70000)
	sf, fps, coff, clen, err := FrameCipherRange(int64(len(raw)), 70000, 70000)
	if err != nil {
		t.Fatal(err)
	}
	if sf != 1 || fps != FramePlainSize {
		t.Fatalf("unexpected startFrame=%d framePlainStart=%d", sf, fps)
	}
	part, err := DecryptFrames(mk, h, sf, enc[coff:coff+clen])
	if err != nil {
		t.Fatal(err)
	}
	sliceStart := 70000 - fps
	if !bytes.Equal(part[sliceStart:sliceStart+70000], raw[70000:140000]) {
		t.Fatal("partial frame read mismatch")
	}

	// Tampering detection
	enc[coff+10] ^= 0xff
	if _, err := DecryptFrames(mk, h, sf, enc[coff:coff+clen]); err == nil {
		t.Fatal("expected tamper error")
	}
}

func TestZstdRoundTrip(t *testing.T) {
	var mk [32]byte
	mk[0] = 42
	raw := bytes.Repeat([]byte("hollow filesystem compressible text block\n"), 200)
	h := HashBytes(raw)
	enc, flags, err := EncryptBlob(mk, h, raw, true)
	if err != nil {
		t.Fatal(err)
	}
	if flags != FlagSingleZstd {
		t.Fatalf("expected FlagSingleZstd, got %d", flags)
	}
	if len(enc) >= len(raw)/2 {
		t.Fatalf("expected strong compression, raw=%d enc=%d", len(raw), len(enc))
	}
	got, err := DecryptBlob(mk, h, enc, int64(len(raw)), flags)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, raw) {
		t.Fatal("zstd round-trip mismatch")
	}
}

func TestCompressionModes(t *testing.T) {
	var mk [32]byte
	mk[0] = 7
	raw := bytes.Repeat([]byte("func hollow() { return nil }\n"), 500)
	h := HashBytes(raw)

	for _, tc := range []struct {
		in        string
		wantMode  CompressionMode
		wantFlags uint8
	}{
		{"fast", CompressionFast, FlagSingleZstd},
		{"default", CompressionDefault, FlagSingleZstd},
		{"off", CompressionOff, FlagFramedRaw},
	} {
		mode, err := ParseCompressionMode(tc.in)
		if err != nil || mode != tc.wantMode {
			t.Fatalf("ParseCompressionMode(%q) = (%v, %v)", tc.in, mode, err)
		}
		enc, flags, err := EncryptBlobWithMode(mk, h, raw, mode)
		if err != nil {
			t.Fatalf("EncryptBlobWithMode(%v): %v", mode, err)
		}
		if flags != tc.wantFlags {
			t.Fatalf("mode %v flags=%d want %d", mode, flags, tc.wantFlags)
		}
		dec, err := DecryptBlob(mk, h, enc, int64(len(raw)), flags)
		if err != nil || !bytes.Equal(dec, raw) {
			t.Fatalf("DecryptBlob(%v) mismatch: %v", mode, err)
		}
	}
}
