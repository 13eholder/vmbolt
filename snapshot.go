package vmbolt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"hash"
	"io"
	"math"

	berrors "github.com/13eholder/vmbolt/errors"
)

// BMSP ("Bbolt Memory SnaPshot") is a deterministic, streaming dump of
// the database's sorted buckets and key/value pairs. It is independent of the
// in-memory B+tree shape and includes the Raft identity and integrity metadata
// needed by etcd checkpoint recovery.
const (
	snapshotMagic       = "BMSP"
	snapshotFooterMagic = "BMSE"
	snapshotVersion     = uint32(2)
	snapshotHeaderSize  = uint32(48)
	snapshotFooterSize  = uint32(64)
	snapshotFlags       = uint32(0)

	snapshotRecordPrefixSize = 4 + MaxKeySize + 8
)

// SnapshotMeta binds a checkpoint to one Raft state-machine position.
type SnapshotMeta struct {
	RaftIndex uint64
	RaftTerm  uint64
	ClusterID uint64
}

// SnapshotStats describes the exact encoded checkpoint.
type SnapshotStats struct {
	Bytes       int64
	BucketCount uint64
	KVCount     uint64
	SHA256      [sha256.Size]byte
}

// RestoreOptions configures strict checkpoint restoration. A non-zero field in
// ExpectedMeta must match the corresponding snapshot field. MaxBytes limits
// total encoded bytes and is checked before length-driven allocations.
type RestoreOptions struct {
	ExpectedMeta SnapshotMeta
	MaxBytes     int64
}

// WriteCheckpoint writes the transaction's pinned view as a BMSP checkpoint.
func (tx *Tx) WriteCheckpoint(w io.Writer, meta SnapshotMeta) (SnapshotStats, error) {
	if tx == nil || tx.closed() {
		return SnapshotStats{}, berrors.ErrTxClosed
	}
	if w == nil {
		return SnapshotStats{}, fmt.Errorf("vmbolt: write checkpoint: nil writer")
	}

	enc := snapshotEncoder{
		w:       w,
		hash:    sha256.New(),
		scratch: make([]byte, 0, snapshotRecordPrefixSize),
	}
	return enc.write(tx, meta)
}

// RestoreCheckpoint strictly validates and restores a BMSP checkpoint into
// an open, writable, empty database. No state is published until the complete
// header, payload, footer, checksum, metadata, counts, and EOF are validated.
func (db *DB) RestoreCheckpoint(r io.Reader, opts RestoreOptions) (stats SnapshotStats, err error) {
	if r == nil {
		return SnapshotStats{}, fmt.Errorf("vmbolt: restore checkpoint: nil reader")
	}
	if opts.MaxBytes < 0 {
		return SnapshotStats{}, fmt.Errorf("vmbolt: restore checkpoint: negative MaxBytes")
	}

	err = db.Update(func(tx *Tx) error {
		if len(tx.base.buckets) != 0 {
			return berrors.ErrSnapshotTargetNotEmpty
		}
		dec := snapshotDecoder{
			r:    r,
			hash: sha256.New(),
			max:  opts.MaxBytes,
		}
		var restoreErr error
		stats, restoreErr = dec.restore(tx, opts)
		return restoreErr
	})
	return stats, err
}

// Restore reads a BMSP snapshot with no expected Raft metadata.
func (db *DB) Restore(r io.Reader) error {
	_, err := db.RestoreCheckpoint(r, RestoreOptions{})
	return err
}

type snapshotEncoder struct {
	w       io.Writer
	hash    hash.Hash
	n       int64
	scratch []byte
}

func (e *snapshotEncoder) write(tx *Tx, meta SnapshotMeta) (SnapshotStats, error) {
	var header [snapshotHeaderSize]byte
	copy(header[0:4], snapshotMagic)
	binary.LittleEndian.PutUint32(header[4:8], snapshotVersion)
	binary.LittleEndian.PutUint32(header[8:12], snapshotHeaderSize)
	binary.LittleEndian.PutUint32(header[12:16], snapshotFlags)
	binary.LittleEndian.PutUint64(header[16:24], meta.RaftIndex)
	binary.LittleEndian.PutUint64(header[24:32], meta.RaftTerm)
	binary.LittleEndian.PutUint64(header[32:40], meta.ClusterID)
	if err := e.writeHashed(header[:]); err != nil {
		return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint header: %w", err)
	}

	payloadStart := e.n
	var stats SnapshotStats
	cur := tx.Cursor()
	for name, _ := cur.First(); name != nil; name, _ = cur.Next() {
		b := tx.Bucket(name)
		if b == nil {
			return SnapshotStats{Bytes: e.n}, berrors.ErrBucketNotFound
		}
		if err := validateSnapshotName(name); err != nil {
			return SnapshotStats{Bytes: e.n}, err
		}
		if err := validateSnapshotLayout(b.layout); err != nil {
			return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint bucket %q layout: %w", name, err)
		}

		e.scratch = e.scratch[:0]
		e.scratch = appendUint32(e.scratch, uint32(len(name)))
		e.scratch = append(e.scratch, name...)
		e.scratch = appendUint64(e.scratch, math.Float64bits(b.layout.fillPercent))
		e.scratch = appendUint32(e.scratch, uint32(b.layout.leafMaxNodeSize))
		e.scratch = appendUint32(e.scratch, uint32(b.layout.branchMaxNodeSize))
		if err := e.writeHashed(e.scratch); err != nil {
			return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint bucket %q: %w", name, err)
		}
		stats.BucketCount++

		if err := b.ForEach(func(k, v []byte) error {
			e.scratch = e.scratch[:0]
			e.scratch = appendUint32(e.scratch, uint32(len(k)))
			e.scratch = append(e.scratch, k...)
			e.scratch = appendUint64(e.scratch, uint64(len(v)))
			if err := e.writeHashed(e.scratch); err != nil {
				return err
			}
			if err := e.writeHashed(v); err != nil {
				return err
			}
			stats.KVCount++
			return nil
		}); err != nil {
			return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint bucket %q records: %w", name, err)
		}

		e.scratch = appendUint32(e.scratch[:0], 0)
		if err := e.writeHashed(e.scratch); err != nil {
			return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint bucket %q terminator: %w", name, err)
		}
	}

	e.scratch = appendUint32(e.scratch[:0], 0)
	if err := e.writeHashed(e.scratch); err != nil {
		return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint payload terminator: %w", err)
	}
	payloadLength := e.n - payloadStart

	var footerPrefix [32]byte
	copy(footerPrefix[0:4], snapshotFooterMagic)
	binary.LittleEndian.PutUint32(footerPrefix[4:8], snapshotFooterSize)
	binary.LittleEndian.PutUint64(footerPrefix[8:16], uint64(payloadLength))
	binary.LittleEndian.PutUint64(footerPrefix[16:24], stats.BucketCount)
	binary.LittleEndian.PutUint64(footerPrefix[24:32], stats.KVCount)
	if err := e.writeHashed(footerPrefix[:]); err != nil {
		return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint footer: %w", err)
	}
	sum := e.hash.Sum(nil)
	copy(stats.SHA256[:], sum)
	if err := e.writeRaw(sum); err != nil {
		return SnapshotStats{Bytes: e.n}, fmt.Errorf("vmbolt: checkpoint checksum: %w", err)
	}
	stats.Bytes = e.n
	return stats, nil
}

func (e *snapshotEncoder) writeHashed(p []byte) error {
	n, err := writeFull(e.w, p)
	if n > 0 {
		_, _ = e.hash.Write(p[:n])
		e.n += int64(n)
	}
	return err
}

func (e *snapshotEncoder) writeRaw(p []byte) error {
	n, err := writeFull(e.w, p)
	e.n += int64(n)
	return err
}

func writeFull(w io.Writer, p []byte) (int, error) {
	n, err := w.Write(p)
	if n < 0 || n > len(p) {
		return 0, io.ErrShortWrite
	}
	if n != len(p) && err == nil {
		return n, io.ErrShortWrite
	}
	return n, err
}

type snapshotDecoder struct {
	r    io.Reader
	hash hash.Hash
	n    int64
	max  int64
	buf4 [4]byte
	buf8 [8]byte
}

func (d *snapshotDecoder) restore(tx *Tx, opts RestoreOptions) (SnapshotStats, error) {
	var header [snapshotHeaderSize]byte
	if err := d.readHashed(header[:]); err != nil {
		return SnapshotStats{}, d.readError("header", err)
	}
	if string(header[0:4]) != snapshotMagic {
		return SnapshotStats{}, corruptf("invalid header magic %q", header[0:4])
	}
	if version := binary.LittleEndian.Uint32(header[4:8]); version != snapshotVersion {
		return SnapshotStats{}, corruptf("unsupported version %d", version)
	}
	if size := binary.LittleEndian.Uint32(header[8:12]); size != snapshotHeaderSize {
		return SnapshotStats{}, corruptf("invalid header size %d", size)
	}
	if flags := binary.LittleEndian.Uint32(header[12:16]); flags != snapshotFlags {
		return SnapshotStats{}, corruptf("unsupported flags %#x", flags)
	}
	if reserved := binary.LittleEndian.Uint64(header[40:48]); reserved != 0 {
		return SnapshotStats{}, corruptf("non-zero reserved header field %#x", reserved)
	}
	meta := SnapshotMeta{
		RaftIndex: binary.LittleEndian.Uint64(header[16:24]),
		RaftTerm:  binary.LittleEndian.Uint64(header[24:32]),
		ClusterID: binary.LittleEndian.Uint64(header[32:40]),
	}
	if err := checkSnapshotMeta(meta, opts.ExpectedMeta); err != nil {
		return SnapshotStats{}, err
	}

	payloadStart := d.n
	var stats SnapshotStats
	var previousName []byte
	for {
		nameLen, err := d.readUint32("bucket name length")
		if err != nil {
			return SnapshotStats{}, err
		}
		if nameLen == 0 {
			break
		}
		if nameLen > MaxKeySize {
			return SnapshotStats{}, fmt.Errorf("%w: bucket name length %d exceeds %d", berrors.ErrSnapshotTooLarge, nameLen, MaxKeySize)
		}
		name, err := d.allocateAndRead(uint64(nameLen), uint64(16+4+4+snapshotFooterSize), "bucket name")
		if err != nil {
			return SnapshotStats{}, err
		}
		if len(previousName) != 0 && bytes.Compare(name, previousName) <= 0 {
			return SnapshotStats{}, corruptf("bucket names not strictly increasing: %q after %q", name, previousName)
		}
		previousName = append(previousName[:0], name...)

		fillBits, err := d.readUint64("bucket fill percent")
		if err != nil {
			return SnapshotStats{}, err
		}
		leafSize, err := d.readUint32("bucket leaf node size")
		if err != nil {
			return SnapshotStats{}, err
		}
		branchSize, err := d.readUint32("bucket branch node size")
		if err != nil {
			return SnapshotStats{}, err
		}
		layout := bucketLayout{
			fillPercent:       math.Float64frombits(fillBits),
			leafMaxNodeSize:   int(leafSize),
			branchMaxNodeSize: int(branchSize),
		}
		if err := validateSnapshotLayout(layout); err != nil {
			return SnapshotStats{}, corruptf("bucket %q layout: %v", name, err)
		}

		b, err := tx.CreateBucket(name)
		if err != nil {
			return SnapshotStats{}, corruptf("create bucket %q: %v", name, err)
		}
		b.layout = layout
		b.layoutDirty = true
		stats.BucketCount++
		insertCursor := b.Cursor()

		var previousKey []byte
		for {
			keyLen, err := d.readUint32("key length")
			if err != nil {
				return SnapshotStats{}, err
			}
			if keyLen == 0 {
				break
			}
			if keyLen > MaxKeySize {
				return SnapshotStats{}, fmt.Errorf("%w: key length %d exceeds %d", berrors.ErrSnapshotTooLarge, keyLen, MaxKeySize)
			}
			key, err := d.allocateAndRead(uint64(keyLen), uint64(8+4+4+snapshotFooterSize), "key")
			if err != nil {
				return SnapshotStats{}, err
			}
			if len(previousKey) != 0 && bytes.Compare(key, previousKey) <= 0 {
				return SnapshotStats{}, corruptf("bucket %q keys not strictly increasing: %q after %q", name, key, previousKey)
			}
			valueLen, err := d.readUint64("value length")
			if err != nil {
				return SnapshotStats{}, err
			}
			if valueLen > uint64(MaxValueSize) {
				return SnapshotStats{}, fmt.Errorf("%w: value length %d exceeds %d", berrors.ErrSnapshotTooLarge, valueLen, MaxValueSize)
			}
			value, err := d.allocateAndRead(valueLen, uint64(4+4+snapshotFooterSize), "value")
			if err != nil {
				return SnapshotStats{}, err
			}
			if err := b.putOwnedWithCursor(insertCursor, key, value); err != nil {
				return SnapshotStats{}, corruptf("bucket %q put key %q: %v", name, key, err)
			}
			previousKey = key
			stats.KVCount++
		}

	}
	payloadLength := d.n - payloadStart

	var footerPrefix [32]byte
	if err := d.readHashed(footerPrefix[:]); err != nil {
		return SnapshotStats{}, d.readError("footer", err)
	}
	if string(footerPrefix[0:4]) != snapshotFooterMagic {
		return SnapshotStats{}, corruptf("invalid footer magic %q", footerPrefix[0:4])
	}
	if size := binary.LittleEndian.Uint32(footerPrefix[4:8]); size != snapshotFooterSize {
		return SnapshotStats{}, corruptf("invalid footer size %d", size)
	}
	if encoded := binary.LittleEndian.Uint64(footerPrefix[8:16]); encoded != uint64(payloadLength) {
		return SnapshotStats{}, corruptf("payload length %d does not match actual %d", encoded, payloadLength)
	}
	if encoded := binary.LittleEndian.Uint64(footerPrefix[16:24]); encoded != stats.BucketCount {
		return SnapshotStats{}, corruptf("bucket count %d does not match actual %d", encoded, stats.BucketCount)
	}
	if encoded := binary.LittleEndian.Uint64(footerPrefix[24:32]); encoded != stats.KVCount {
		return SnapshotStats{}, corruptf("key/value count %d does not match actual %d", encoded, stats.KVCount)
	}

	var encodedSum [sha256.Size]byte
	if err := d.readRaw(encodedSum[:]); err != nil {
		return SnapshotStats{}, d.readError("checksum", err)
	}
	actualSum := d.hash.Sum(nil)
	if !bytes.Equal(encodedSum[:], actualSum) {
		return SnapshotStats{}, fmt.Errorf("%w: %w", berrors.ErrSnapshotCorrupt, berrors.ErrChecksum)
	}
	copy(stats.SHA256[:], actualSum)
	stats.Bytes = d.n

	if err := d.requireEOF(); err != nil {
		return SnapshotStats{}, err
	}
	return stats, nil
}

func (d *snapshotDecoder) readHashed(p []byte) error {
	if err := d.ensureRemaining(uint64(len(p))); err != nil {
		return err
	}
	n, err := io.ReadFull(d.r, p)
	if n > 0 {
		_, _ = d.hash.Write(p[:n])
		d.n += int64(n)
	}
	return err
}

func (d *snapshotDecoder) readRaw(p []byte) error {
	if err := d.ensureRemaining(uint64(len(p))); err != nil {
		return err
	}
	n, err := io.ReadFull(d.r, p)
	d.n += int64(n)
	return err
}

func (d *snapshotDecoder) readUint32(field string) (uint32, error) {
	if err := d.readHashed(d.buf4[:]); err != nil {
		return 0, d.readError(field, err)
	}
	return binary.LittleEndian.Uint32(d.buf4[:]), nil
}

func (d *snapshotDecoder) readUint64(field string) (uint64, error) {
	if err := d.readHashed(d.buf8[:]); err != nil {
		return 0, d.readError(field, err)
	}
	return binary.LittleEndian.Uint64(d.buf8[:]), nil
}

func (d *snapshotDecoder) allocateAndRead(length, reserve uint64, field string) ([]byte, error) {
	if err := d.ensureRemaining(length + reserve); err != nil {
		return nil, fmt.Errorf("vmbolt: snapshot %s: %w", field, err)
	}
	maxInt := uint64(^uint(0) >> 1)
	if length > maxInt {
		return nil, fmt.Errorf("%w: %s length %d exceeds platform int", berrors.ErrSnapshotTooLarge, field, length)
	}
	p := make([]byte, int(length))
	if err := d.readHashed(p); err != nil {
		return nil, d.readError(field, err)
	}
	return p, nil
}

func (d *snapshotDecoder) ensureRemaining(length uint64) error {
	if d.max == 0 {
		return nil
	}
	if d.n > d.max || length > uint64(d.max-d.n) {
		return fmt.Errorf("%w: read at offset %d with length %d exceeds limit %d", berrors.ErrSnapshotTooLarge, d.n, length, d.max)
	}
	return nil
}

func (d *snapshotDecoder) requireEOF() error {
	var trailing [1]byte
	n, err := d.r.Read(trailing[:])
	if n > 0 {
		d.n += int64(n)
		if d.max > 0 && d.n > d.max {
			return fmt.Errorf("%w: trailing data exceeds limit %d", berrors.ErrSnapshotTooLarge, d.max)
		}
		if err != nil && !stderrors.Is(err, io.EOF) {
			return fmt.Errorf("%w: trailing data after footer: %w", berrors.ErrSnapshotCorrupt, err)
		}
		return corruptf("trailing data after footer")
	}
	if err == nil {
		return corruptf("reader made no progress while checking EOF")
	}
	if stderrors.Is(err, io.EOF) {
		return nil
	}
	return fmt.Errorf("vmbolt: snapshot check EOF: %w", err)
}

func (d *snapshotDecoder) readError(field string, err error) error {
	if stderrors.Is(err, berrors.ErrSnapshotTooLarge) {
		return fmt.Errorf("vmbolt: snapshot %s: %w", field, err)
	}
	if stderrors.Is(err, io.EOF) || stderrors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: read %s at offset %d: %w", berrors.ErrSnapshotCorrupt, field, d.n, err)
	}
	return fmt.Errorf("vmbolt: snapshot read %s at offset %d: %w", field, d.n, err)
}

func checkSnapshotMeta(actual, expected SnapshotMeta) error {
	if expected.RaftIndex != 0 && actual.RaftIndex != expected.RaftIndex {
		return fmt.Errorf("%w: raft index %d, expected %d", berrors.ErrSnapshotMetaMismatch, actual.RaftIndex, expected.RaftIndex)
	}
	if expected.RaftTerm != 0 && actual.RaftTerm != expected.RaftTerm {
		return fmt.Errorf("%w: raft term %d, expected %d", berrors.ErrSnapshotMetaMismatch, actual.RaftTerm, expected.RaftTerm)
	}
	if expected.ClusterID != 0 && actual.ClusterID != expected.ClusterID {
		return fmt.Errorf("%w: cluster ID %d, expected %d", berrors.ErrSnapshotMetaMismatch, actual.ClusterID, expected.ClusterID)
	}
	return nil
}

func validateSnapshotName(name []byte) error {
	if len(name) == 0 {
		return corruptf("empty bucket name")
	}
	if len(name) > MaxKeySize {
		return fmt.Errorf("%w: bucket name length %d exceeds %d", berrors.ErrSnapshotTooLarge, len(name), MaxKeySize)
	}
	return nil
}

func validateSnapshotLayout(layout bucketLayout) error {
	if math.IsNaN(layout.fillPercent) || math.IsInf(layout.fillPercent, 0) || layout.fillPercent < minFillPercent || layout.fillPercent > maxFillPercent {
		return fmt.Errorf("invalid fill percent %v", layout.fillPercent)
	}
	minNodeSize := nodeHeaderOverheadBytes + minKeysPerNode*nodeInodeOverheadBytes
	if layout.leafMaxNodeSize < minNodeSize {
		return fmt.Errorf("leaf node size %d is below minimum %d", layout.leafMaxNodeSize, minNodeSize)
	}
	if layout.branchMaxNodeSize < minNodeSize {
		return fmt.Errorf("branch node size %d is below minimum %d", layout.branchMaxNodeSize, minNodeSize)
	}
	if uint64(layout.leafMaxNodeSize) > math.MaxUint32 {
		return fmt.Errorf("leaf node size %d exceeds uint32", layout.leafMaxNodeSize)
	}
	if uint64(layout.branchMaxNodeSize) > math.MaxUint32 {
		return fmt.Errorf("branch node size %d exceeds uint32", layout.branchMaxNodeSize)
	}
	return nil
}

func appendUint32(dst []byte, value uint32) []byte {
	var buf [4]byte
	binary.LittleEndian.PutUint32(buf[:], value)
	return append(dst, buf[:]...)
}

func appendUint64(dst []byte, value uint64) []byte {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], value)
	return append(dst, buf[:]...)
}

func corruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", berrors.ErrSnapshotCorrupt, fmt.Sprintf(format, args...))
}
