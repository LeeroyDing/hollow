package crypto

import (
	"bytes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/klauspost/compress/zstd"
	"github.com/zeebo/blake3"
	"golang.org/x/crypto/chacha20poly1305"
)

const (
	snapshotStreamMagic      = "HLWS2"
	snapshotStreamVersion    = uint8(1)
	snapshotStreamCompNone   = uint8(0)
	snapshotStreamCompZstd   = uint8(1)
	snapshotStreamHeaderSize = 32
	snapshotStreamMinChunk   = 4 * 1024
	snapshotStreamMaxChunk   = 4 * 1024 * 1024

	// SnapshotStreamChunkSize is the default authenticated frame size (256 KiB) for HLWS2 snapshots.
	SnapshotStreamChunkSize = 256 * 1024
)

var snapshotStreamKDFDomain = []byte("hollow-meta-snapshot-v2")

// IsStreamingSnapshot reports whether data begins with a valid HLWS2 streaming snapshot header.
func IsStreamingSnapshot(data []byte) bool {
	_, _, ok := parseSnapshotStreamHeader(data)
	return ok
}

func parseSnapshotStreamHeader(hdr []byte) (comp uint8, chunkMax int, ok bool) {
	if len(hdr) < snapshotStreamHeaderSize {
		return 0, 0, false
	}
	if string(hdr[0:5]) != snapshotStreamMagic {
		return 0, 0, false
	}
	if hdr[5] != snapshotStreamVersion || hdr[7] != 0 {
		return 0, 0, false
	}
	comp = hdr[6]
	if comp != snapshotStreamCompNone && comp != snapshotStreamCompZstd {
		return 0, 0, false
	}
	cs := binary.LittleEndian.Uint32(hdr[8:12])
	if cs < snapshotStreamMinChunk || cs > snapshotStreamMaxChunk {
		return 0, 0, false
	}
	return comp, int(cs), true
}

func deriveSnapshotStreamAEAD(masterKey [32]byte, header [snapshotStreamHeaderSize]byte) (cipher.AEAD, error) {
	h, err := blake3.NewKeyed(masterKey[:])
	if err != nil {
		return nil, err
	}
	_, _ = h.Write(snapshotStreamKDFDomain)
	_, _ = h.Write(header[:])
	return chacha20poly1305.NewX(h.Sum(nil))
}

func snapshotStreamNonceAndAAD(header [snapshotStreamHeaderSize]byte, idx uint64, plainLen uint32, isFinal uint8) (nonce [chacha20poly1305.NonceSizeX]byte, aad [49]byte) {
	copy(nonce[0:15], header[12:27])
	binary.LittleEndian.PutUint64(nonce[15:23], idx)
	nonce[23] = isFinal

	copy(aad[0:32], header[:])
	binary.LittleEndian.PutUint64(aad[32:40], idx)
	binary.LittleEndian.PutUint32(aad[40:44], plainLen)
	aad[44] = isFinal
	copy(aad[45:49], "HLWS")
	return
}

// EncryptSnapshotStream compresses r with streaming Zstd and encrypts it as an HLWS2 framed
// XChaCha20-Poly1305 stream into w in O(1) memory (< 8 MiB even for multi-GiB metadata DBs).
func EncryptSnapshotStream(masterKey [32]byte, r io.Reader, w io.Writer) error {
	return EncryptSnapshotStreamWithChunkSize(masterKey, r, w, SnapshotStreamChunkSize)
}

// EncryptSnapshotStreamWithChunkSize is like EncryptSnapshotStream with an explicit frame size
// (between 4 KiB and 4 MiB).
func EncryptSnapshotStreamWithChunkSize(masterKey [32]byte, r io.Reader, w io.Writer, chunkMax int) error {
	if chunkMax < snapshotStreamMinChunk || chunkMax > snapshotStreamMaxChunk {
		return fmt.Errorf("invalid snapshot stream chunk size %d", chunkMax)
	}
	var header [snapshotStreamHeaderSize]byte
	copy(header[0:5], snapshotStreamMagic)
	header[5] = snapshotStreamVersion
	header[6] = snapshotStreamCompZstd
	header[7] = 0
	binary.LittleEndian.PutUint32(header[8:12], uint32(chunkMax))
	if _, err := rand.Read(header[12:32]); err != nil {
		return err
	}
	aead, err := deriveSnapshotStreamAEAD(masterKey, header)
	if err != nil {
		return err
	}
	if _, err := w.Write(header[:]); err != nil {
		return err
	}

	cw := &chunkAEADWriter{
		dst:      w,
		aead:     aead,
		header:   header,
		chunkMax: chunkMax,
		buf:      make([]byte, 0, chunkMax),
		outBuf:   make([]byte, 0, 5+chunkMax+chacha20poly1305.Overhead),
	}
	zw, err := zstd.NewWriter(cw,
		zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1),
		zstd.WithWindowSize(1<<20),
	)
	if err != nil {
		return err
	}
	if _, err := io.Copy(zw, r); err != nil {
		_ = zw.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return cw.Close()
}

type chunkAEADWriter struct {
	dst      io.Writer
	aead     cipher.AEAD
	header   [snapshotStreamHeaderSize]byte
	chunkMax int
	idx      uint64
	buf      []byte
	outBuf   []byte
	closed   bool
}

func (w *chunkAEADWriter) Write(p []byte) (int, error) {
	if w.closed {
		return 0, errors.New("write to closed snapshot stream")
	}
	written := 0
	for len(p) > 0 {
		if len(w.buf) == w.chunkMax {
			if err := w.flushChunk(0); err != nil {
				return written, err
			}
		}
		space := w.chunkMax - len(w.buf)
		n := len(p)
		if n > space {
			n = space
		}
		w.buf = append(w.buf, p[:n]...)
		p = p[n:]
		written += n
	}
	return written, nil
}

func (w *chunkAEADWriter) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	return w.flushChunk(1)
}

func (w *chunkAEADWriter) flushChunk(isFinal uint8) error {
	plainLen := uint32(len(w.buf))
	nonce, aad := snapshotStreamNonceAndAAD(w.header, w.idx, plainLen, isFinal)
	w.outBuf = w.outBuf[:5]
	binary.LittleEndian.PutUint32(w.outBuf[0:4], plainLen)
	w.outBuf[4] = isFinal
	w.outBuf = w.aead.Seal(w.outBuf, nonce[:], w.buf, aad[:])
	if _, err := w.dst.Write(w.outBuf); err != nil {
		return err
	}
	w.buf = w.buf[:0]
	w.idx++
	return nil
}

// DecryptSnapshotStream decrypts and decompresses an HLWS2 streaming snapshot (in O(1) memory)
// or seamlessly falls back to legacy v1 single-envelope snapshots for backward compatibility.
func DecryptSnapshotStream(masterKey [32]byte, r io.Reader, w io.Writer) error {
	var hdr [snapshotStreamHeaderSize]byte
	n, err := io.ReadFull(r, hdr[:])
	if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		return err
	}
	if n == snapshotStreamHeaderSize {
		if comp, chunkMax, ok := parseSnapshotStreamHeader(hdr[:]); ok {
			return decryptSnapshotStreamV2(masterKey, hdr, comp, chunkMax, r, w)
		}
	}
	// Legacy v1 single-envelope fallback.
	rest, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	all := make([]byte, n+len(rest))
	copy(all, hdr[:n])
	copy(all[n:], rest)
	raw, err := DecryptEnvelope(masterKey, snapshotAAD, all)
	if err != nil {
		return err
	}
	_, err = w.Write(raw)
	return err
}

func decryptSnapshotStreamV2(masterKey [32]byte, header [snapshotStreamHeaderSize]byte, comp uint8, chunkMax int, r io.Reader, w io.Writer) error {
	aead, err := deriveSnapshotStreamAEAD(masterKey, header)
	if err != nil {
		return err
	}
	cr := &chunkAEADReader{
		src:       r,
		aead:      aead,
		header:    header,
		chunkMax:  chunkMax,
		cipherBuf: make([]byte, chunkMax+chacha20poly1305.Overhead),
		plainBuf:  make([]byte, 0, chunkMax),
	}
	if comp == snapshotStreamCompNone {
		if _, err := io.Copy(w, cr); err != nil {
			return err
		}
		if !cr.done {
			return errors.New("truncated snapshot stream: final frame not reached")
		}
		return nil
	}

	zr, err := zstd.NewReader(cr,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(4<<20),
	)
	if err != nil {
		return err
	}
	defer zr.Close()

	if _, err := io.Copy(w, zr); err != nil {
		return err
	}
	// Verify the underlying AEAD stream reached its authenticated final frame and exact EOF.
	var drain [1]byte
	for {
		dn, derr := cr.Read(drain[:])
		if errors.Is(derr, io.EOF) {
			break
		}
		if derr != nil {
			return derr
		}
		if dn > 0 {
			return errors.New("snapshot stream has trailing compressed bytes after zstd end")
		}
	}
	if !cr.done {
		return errors.New("truncated snapshot stream: final frame not reached")
	}
	return nil
}

type chunkAEADReader struct {
	src       io.Reader
	aead      cipher.AEAD
	header    [snapshotStreamHeaderSize]byte
	chunkMax  int
	idx       uint64
	cipherBuf []byte
	plainBuf  []byte
	plain     []byte
	done      bool
}

func (r *chunkAEADReader) Read(p []byte) (int, error) {
	for {
		if len(r.plain) > 0 {
			n := copy(p, r.plain)
			r.plain = r.plain[n:]
			return n, nil
		}
		if r.done {
			return 0, io.EOF
		}
		var fhdr [5]byte
		if _, err := io.ReadFull(r.src, fhdr[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, errors.New("truncated snapshot stream: missing final frame")
			}
			return 0, err
		}
		plainLen := binary.LittleEndian.Uint32(fhdr[0:4])
		isFinal := fhdr[4]
		if int(plainLen) > r.chunkMax {
			return 0, fmt.Errorf("snapshot frame %d exceeds max chunk size (%d > %d)", r.idx, plainLen, r.chunkMax)
		}
		if isFinal != 0 && isFinal != 1 {
			return 0, fmt.Errorf("snapshot frame %d has invalid final flag %d", r.idx, isFinal)
		}
		cipherLen := int(plainLen) + chacha20poly1305.Overhead
		if _, err := io.ReadFull(r.src, r.cipherBuf[:cipherLen]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return 0, fmt.Errorf("truncated snapshot frame %d", r.idx)
			}
			return 0, err
		}
		nonce, aad := snapshotStreamNonceAndAAD(r.header, r.idx, plainLen, isFinal)
		plain, err := r.aead.Open(r.plainBuf[:0], nonce[:], r.cipherBuf[:cipherLen], aad[:])
		if err != nil {
			return 0, fmt.Errorf("decrypt snapshot frame %d: %w", r.idx, err)
		}
		r.idx++
		if isFinal == 1 {
			var extra [1]byte
			en, eerr := io.ReadFull(r.src, extra[:])
			if !errors.Is(eerr, io.EOF) {
				if en > 0 || eerr == nil {
					return 0, errors.New("snapshot stream has trailing data after final frame")
				}
				return 0, eerr
			}
			r.done = true
		}
		r.plain = plain
		if len(r.plain) == 0 && r.done {
			return 0, io.EOF
		}
	}
}

// decryptSnapshotAny decrypts either an HLWS2 streaming snapshot or a legacy v1 snapshot in memory.
func decryptSnapshotAny(masterKey [32]byte, enc []byte) ([]byte, error) {
	if IsStreamingSnapshot(enc) {
		var out bytes.Buffer
		if err := DecryptSnapshotStream(masterKey, bytes.NewReader(enc), &out); err != nil {
			return nil, err
		}
		return out.Bytes(), nil
	}
	return DecryptEnvelope(masterKey, snapshotAAD, enc)
}
