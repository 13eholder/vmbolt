package vmbolt

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	berrors "github.com/13eholder/vmbolt/errors"
)

func TestBucketDirectoryIsSortedAndStartsWithDefaultCapacity(t *testing.T) {
	db, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if got, want := cap(db.state.Load().buckets), defaultBucketDirectorySize; got != want {
		t.Fatalf("initial bucket directory capacity = %d, want %d", got, want)
	}

	if err := db.Update(func(tx *Tx) error {
		for i := 12; i >= 0; i-- {
			if _, err := tx.CreateBucket([]byte(fmt.Sprintf("bucket-%02d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	state := db.state.Load()
	if got, want := cap(state.buckets), defaultBucketDirectorySize; got < want {
		t.Fatalf("bucket directory capacity = %d, want at least %d", got, want)
	}
	if got, want := len(state.buckets), 13; got != want {
		t.Fatalf("bucket directory length = %d, want %d", got, want)
	}
	for i, entry := range state.buckets {
		want := fmt.Sprintf("bucket-%02d", i)
		if entry.name != want {
			t.Fatalf("bucket directory entry %d = %q, want %q", i, entry.name, want)
		}
	}
}

func TestCheckpointV2RoundTripDeterministic(t *testing.T) {
	src := openSnapshotTestDB(t)
	defer src.Close()

	require.NoError(t, src.Update(func(tx *Tx) error {
		for _, bucketName := range []string{"zeta", "alpha"} {
			b, err := tx.CreateBucket([]byte(bucketName))
			if err != nil {
				return err
			}
			b.SetFillPercent(0.73)
			b.SetLeafNodeSize(8 * 1024)
			b.SetBranchNodeSize(16 * 1024)
			for i := 0; i < 256; i++ {
				key := []byte(fmt.Sprintf("key-%06d", i))
				value := bytes.Repeat([]byte{byte(i)}, 200+i%17)
				if err := b.Put(key, value); err != nil {
					return err
				}
			}
		}
		return nil
	}))

	meta := SnapshotMeta{RaftIndex: 1234, RaftTerm: 19, ClusterID: 0xabcde}
	first, firstStats := writeSnapshotForTest(t, src, meta)
	second, secondStats := writeSnapshotForTest(t, src, meta)
	require.Equal(t, first, second)
	require.Equal(t, firstStats, secondStats)
	require.Equal(t, int64(len(first)), firstStats.Bytes)
	require.Equal(t, uint64(2), firstStats.BucketCount)
	require.Equal(t, uint64(512), firstStats.KVCount)
	require.Equal(t, snapshotMagic, string(first[:4]))
	require.Equal(t, snapshotVersion, binary.LittleEndian.Uint32(first[4:8]))
	require.Equal(t, meta.RaftIndex, binary.LittleEndian.Uint64(first[16:24]))
	require.Equal(t, meta.RaftTerm, binary.LittleEndian.Uint64(first[24:32]))
	require.Equal(t, meta.ClusterID, binary.LittleEndian.Uint64(first[32:40]))

	dst := openSnapshotTestDB(t)
	defer dst.Close()
	restoredStats, err := dst.RestoreCheckpoint(bytes.NewReader(first), RestoreOptions{
		ExpectedMeta: meta,
		MaxBytes:     int64(len(first)),
	})
	require.NoError(t, err)
	require.Equal(t, firstStats, restoredStats)

	require.NoError(t, dst.View(func(tx *Tx) error {
		for _, bucketName := range []string{"alpha", "zeta"} {
			b := tx.Bucket([]byte(bucketName))
			require.NotNil(t, b)
			require.Equal(t, 0.73, b.layout.fillPercent)
			require.Equal(t, 8*1024, b.layout.leafMaxNodeSize)
			require.Equal(t, 16*1024, b.layout.branchMaxNodeSize)
			require.Equal(t, bytes.Repeat([]byte{255}, 200+255%17), b.Get([]byte("key-000255")))
		}
		for checkErr := range tx.Check() {
			require.NoError(t, checkErr)
		}
		return nil
	}))
}

func TestCheckpointV2EmptyEncodedSizeDiffersFromTxSize(t *testing.T) {
	db := openSnapshotTestDB(t)
	defer db.Close()

	var encoded bytes.Buffer
	require.NoError(t, db.View(func(tx *Tx) error {
		require.Zero(t, tx.Size())
		stats, err := tx.WriteCheckpoint(&encoded, SnapshotMeta{})
		require.Equal(t, int64(116), stats.Bytes)
		return err
	}))
	require.Len(t, encoded.Bytes(), 116)
}

func TestRestoreCheckpointRejectsMetadataAndRollsBack(t *testing.T) {
	src := openSnapshotTestDB(t)
	defer src.Close()
	require.NoError(t, src.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		return b.Put([]byte("key"), []byte("value"))
	}))

	meta := SnapshotMeta{RaftIndex: 10, RaftTerm: 4, ClusterID: 7}
	data, _ := writeSnapshotForTest(t, src, meta)
	tests := []SnapshotMeta{
		{RaftIndex: 11, RaftTerm: 4, ClusterID: 7},
		{RaftIndex: 10, RaftTerm: 5, ClusterID: 7},
		{RaftIndex: 10, RaftTerm: 4, ClusterID: 8},
	}
	for _, expected := range tests {
		t.Run(fmt.Sprintf("%+v", expected), func(t *testing.T) {
			dst := openSnapshotTestDB(t)
			defer dst.Close()
			_, err := dst.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{ExpectedMeta: expected})
			require.ErrorIs(t, err, berrors.ErrSnapshotMetaMismatch)
			requireSnapshotDBEmpty(t, dst)
		})
	}
}

func TestRestoreCheckpointRejectsCorruptionAndTrailingData(t *testing.T) {
	src := openSnapshotTestDB(t)
	defer src.Close()
	require.NoError(t, src.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("key"), []byte("value"))
	}))
	data, _ := writeSnapshotForTest(t, src, SnapshotMeta{RaftIndex: 1, RaftTerm: 1, ClusterID: 1})

	t.Run("every truncation", func(t *testing.T) {
		for length := 0; length < len(data); length++ {
			dst := openSnapshotTestDB(t)
			_, err := dst.RestoreCheckpoint(bytes.NewReader(data[:length]), RestoreOptions{})
			require.Error(t, err, "length %d", length)
			require.NoError(t, dst.Close())
		}
	})

	tests := map[string]func([]byte) []byte{
		"header magic": func(p []byte) []byte {
			copy(p[:4], "FAIL")
			return p
		},
		"header version": func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[4:8], snapshotVersion+1)
			return p
		},
		"header size": func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[8:12], snapshotHeaderSize-1)
			return p
		},
		"header flags": func(p []byte) []byte {
			binary.LittleEndian.PutUint32(p[12:16], 1)
			return p
		},
		"reserved header": func(p []byte) []byte {
			binary.LittleEndian.PutUint64(p[40:48], 1)
			return p
		},
		"payload checksum": func(p []byte) []byte {
			p[84] ^= 0xff
			return p
		},
		"footer magic": func(p []byte) []byte {
			copy(p[len(p)-64:len(p)-60], "FAIL")
			return p
		},
		"footer size": func(p []byte) []byte {
			offset := len(p) - int(snapshotFooterSize) + 4
			binary.LittleEndian.PutUint32(p[offset:offset+4], snapshotFooterSize-1)
			return p
		},
		"footer payload length": func(p []byte) []byte {
			offset := len(p) - int(snapshotFooterSize) + 8
			binary.LittleEndian.PutUint64(p[offset:offset+8], 999)
			rehashSnapshotForTest(p)
			return p
		},
		"footer bucket count": func(p []byte) []byte {
			offset := len(p) - int(snapshotFooterSize) + 16
			binary.LittleEndian.PutUint64(p[offset:offset+8], 999)
			rehashSnapshotForTest(p)
			return p
		},
		"footer key value count": func(p []byte) []byte {
			offset := len(p) - int(snapshotFooterSize) + 24
			binary.LittleEndian.PutUint64(p[offset:offset+8], 999)
			rehashSnapshotForTest(p)
			return p
		},
		"checksum": func(p []byte) []byte {
			p[len(p)-1] ^= 0xff
			return p
		},
		"trailing": func(p []byte) []byte {
			return append(p, 0xaa)
		},
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			corrupt := mutate(append([]byte(nil), data...))
			dst := openSnapshotTestDB(t)
			defer dst.Close()
			_, err := dst.RestoreCheckpoint(bytes.NewReader(corrupt), RestoreOptions{})
			require.Error(t, err)
			requireSnapshotDBEmpty(t, dst)
		})
	}

	t.Run("payload mutation reaches checksum", func(t *testing.T) {
		corrupt := append([]byte(nil), data...)
		corrupt[84] ^= 0xff
		dst := openSnapshotTestDB(t)
		defer dst.Close()
		_, err := dst.RestoreCheckpoint(bytes.NewReader(corrupt), RestoreOptions{})
		require.ErrorIs(t, err, berrors.ErrSnapshotCorrupt)
		require.ErrorIs(t, err, berrors.ErrChecksum)
	})
}

func TestCheckpointV2EmptyGolden(t *testing.T) {
	const goldenHex = "424d5350020000003000000000000000010000000000000002000000000000000300000000000000000000000000000000000000424d5345400000000400000000000000000000000000000000000000000000008cafc4dcf9516e558024bc7f73cbfc280bf69a6dea8396b8572e5b41b67971ce"
	want, err := hex.DecodeString(goldenHex)
	require.NoError(t, err)
	db := openSnapshotTestDB(t)
	defer db.Close()
	got, stats := writeSnapshotForTest(t, db, SnapshotMeta{RaftIndex: 1, RaftTerm: 2, ClusterID: 3})
	require.Equal(t, want, got)
	require.Equal(t, int64(116), stats.Bytes)
}

func TestRestoreCheckpointRejectsLengthBombBeforeAllocation(t *testing.T) {
	src := openSnapshotTestDB(t)
	defer src.Close()
	require.NoError(t, src.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("key"), []byte("value"))
	}))
	data, _ := writeSnapshotForTest(t, src, SnapshotMeta{})

	nameBomb := append([]byte(nil), data...)
	binary.LittleEndian.PutUint32(nameBomb[48:52], MaxKeySize+1)
	dst := openSnapshotTestDB(t)
	_, err := dst.RestoreCheckpoint(bytes.NewReader(nameBomb), RestoreOptions{})
	require.ErrorIs(t, err, berrors.ErrSnapshotTooLarge)
	require.NoError(t, dst.Close())

	// Header + name length + "b" + layout + key length + "key".
	valueLengthOffset := 48 + 4 + 1 + 16 + 4 + 3
	valueBomb := append([]byte(nil), data...)
	binary.LittleEndian.PutUint64(valueBomb[valueLengthOffset:valueLengthOffset+8], uint64(MaxValueSize)+1)
	dst = openSnapshotTestDB(t)
	_, err = dst.RestoreCheckpoint(bytes.NewReader(valueBomb), RestoreOptions{})
	require.ErrorIs(t, err, berrors.ErrSnapshotTooLarge)
	require.NoError(t, dst.Close())

	dst = openSnapshotTestDB(t)
	_, err = dst.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{MaxBytes: int64(len(data) - 1)})
	require.ErrorIs(t, err, berrors.ErrSnapshotTooLarge)
	require.NoError(t, dst.Close())
}

func TestRestoreCheckpointPreservesReaderErrors(t *testing.T) {
	src := openSnapshotTestDB(t)
	data, _ := writeSnapshotForTest(t, src, SnapshotMeta{})
	require.NoError(t, src.Close())
	injected := stderrors.New("injected reader failure")

	t.Run("during payload", func(t *testing.T) {
		dst := openSnapshotTestDB(t)
		defer dst.Close()
		reader := &failAfterReader{r: bytes.NewReader(data), remaining: 60, err: injected}
		_, err := dst.RestoreCheckpoint(reader, RestoreOptions{})
		require.ErrorIs(t, err, injected)
		require.NotErrorIs(t, err, berrors.ErrSnapshotCorrupt)
		requireSnapshotDBEmpty(t, dst)
	})

	t.Run("while checking EOF", func(t *testing.T) {
		dst := openSnapshotTestDB(t)
		defer dst.Close()
		reader := &failAfterReader{r: bytes.NewReader(data), remaining: int64(len(data)), err: injected}
		_, err := dst.RestoreCheckpoint(reader, RestoreOptions{})
		require.ErrorIs(t, err, injected)
		require.NotErrorIs(t, err, berrors.ErrSnapshotCorrupt)
		requireSnapshotDBEmpty(t, dst)
	})
}

func TestRestoreCheckpointRejectsNonEmptyReadOnlyAndClosedDB(t *testing.T) {
	src := openSnapshotTestDB(t)
	data, _ := writeSnapshotForTest(t, src, SnapshotMeta{})
	require.NoError(t, src.Close())

	nonEmpty := openSnapshotTestDB(t)
	require.NoError(t, nonEmpty.Update(func(tx *Tx) error {
		_, err := tx.CreateBucket([]byte("empty-bucket"))
		return err
	}))
	_, err := nonEmpty.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{})
	require.ErrorIs(t, err, berrors.ErrSnapshotTargetNotEmpty)
	require.NoError(t, nonEmpty.Close())

	readOnly, err := Open("", 0600, &Options{ReadOnly: true})
	require.NoError(t, err)
	_, err = readOnly.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{})
	require.ErrorIs(t, err, berrors.ErrDatabaseReadOnly)
	require.NoError(t, readOnly.Close())

	closed := openSnapshotTestDB(t)
	require.NoError(t, closed.Close())
	_, err = closed.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{})
	require.ErrorIs(t, err, berrors.ErrDatabaseNotOpen)
}

func TestWriteCheckpointShortWriterAndClosedTx(t *testing.T) {
	db := openSnapshotTestDB(t)
	tx, err := db.Begin(false)
	require.NoError(t, err)
	stats, err := tx.WriteCheckpoint(shortSnapshotWriter{}, SnapshotMeta{})
	require.ErrorIs(t, err, io.ErrShortWrite)
	require.Equal(t, int64(snapshotHeaderSize-1), stats.Bytes)
	require.NoError(t, tx.Rollback())
	_, err = tx.WriteCheckpoint(io.Discard, SnapshotMeta{})
	require.ErrorIs(t, err, berrors.ErrTxClosed)
	require.NoError(t, db.Close())
}

func TestCheckpointPinsConcurrentView(t *testing.T) {
	db := openSnapshotTestDB(t)
	defer db.Close()
	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		return b.Put([]byte("before"), []byte("1"))
	}))

	readTx, err := db.Begin(false)
	require.NoError(t, err)
	var wg sync.WaitGroup
	wg.Add(1)
	writeErr := make(chan error, 1)
	go func() {
		defer wg.Done()
		writeErr <- db.Update(func(tx *Tx) error {
			return tx.Bucket([]byte("data")).Put([]byte("after"), []byte("2"))
		})
	}()
	wg.Wait()
	require.NoError(t, <-writeErr)

	var snapshot bytes.Buffer
	_, err = readTx.WriteCheckpoint(&snapshot, SnapshotMeta{})
	require.NoError(t, err)
	require.NoError(t, readTx.Rollback())

	restored := openSnapshotTestDB(t)
	defer restored.Close()
	require.NoError(t, restored.Restore(bytes.NewReader(snapshot.Bytes())))
	require.NoError(t, restored.View(func(tx *Tx) error {
		b := tx.Bucket([]byte("data"))
		require.Equal(t, []byte("1"), b.Get([]byte("before")))
		require.Nil(t, b.Get([]byte("after")))
		return nil
	}))
}

func TestRestoreCheckpointRejectsDuplicateOrUnsortedKeys(t *testing.T) {
	src := openSnapshotTestDB(t)
	defer src.Close()
	require.NoError(t, src.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		if err := b.Put([]byte("aa"), []byte("1")); err != nil {
			return err
		}
		return b.Put([]byte("bb"), []byte("2"))
	}))
	data, _ := writeSnapshotForTest(t, src, SnapshotMeta{})

	// Second key begins after header, bucket record, and first KV record.
	secondKeyOffset := 48 + (4 + 1 + 16) + (4 + 2 + 8 + 1) + 4
	copy(data[secondKeyOffset:secondKeyOffset+2], "aa")
	rehashSnapshotForTest(data)

	dst := openSnapshotTestDB(t)
	defer dst.Close()
	_, err := dst.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{})
	require.ErrorIs(t, err, berrors.ErrSnapshotCorrupt)
	requireSnapshotDBEmpty(t, dst)
}

func TestPublicPutStillCopiesInput(t *testing.T) {
	db := openSnapshotTestDB(t)
	defer db.Close()
	key := []byte("key")
	value := []byte("value")
	require.NoError(t, db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put(key, value)
	}))
	key[0] = 'X'
	value[0] = 'X'
	require.NoError(t, db.View(func(tx *Tx) error {
		require.Equal(t, []byte("value"), tx.Bucket([]byte("b")).Get([]byte("key")))
		return nil
	}))
}

func TestRestoreCheckpointLargeValueAllocationCount(t *testing.T) {
	const records = 100
	source := openSnapshotTestDB(t)
	value := bytes.Repeat([]byte("v"), snapshotBenchmarkValueSize)
	require.NoError(t, source.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		for i := 0; i < records; i++ {
			key := []byte(fmt.Sprintf("%064d", i))
			if err := bucket.Put(key, value); err != nil {
				return err
			}
		}
		return nil
	}))
	data, _ := writeSnapshotForTest(t, source, SnapshotMeta{})
	require.NoError(t, source.Close())

	allocations := testing.AllocsPerRun(3, func() {
		db, err := Open("", 0600, nil)
		if err != nil {
			panic(err)
		}
		if _, err := db.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{MaxBytes: int64(len(data))}); err != nil {
			panic(err)
		}
		if err := db.Close(); err != nil {
			panic(err)
		}
	})
	// Two mandatory payload allocations per record plus tree construction and
	// constant DB/decoder overhead must remain comfortably below 3.5/record.
	require.LessOrEqual(t, allocations, float64(records)*3.5+50, "allocations = %.0f", allocations)
}

func TestTxSizeUsesPinnedPublishedTotal(t *testing.T) {
	db, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		for i := 0; i < 128; i++ {
			key := []byte(fmt.Sprintf("%08d", i))
			if err := b.Put(key, bytes.Repeat([]byte{byte(i)}, 64)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil {
			t.Fatalf("rollback tx: %v", err)
		}
	}()

	want := tx.Size()
	state := tx.base.buckets.get("data")
	tx.Bucket([]byte("data")).SetFillPercent(0.9)
	root := state.root
	state.root = nil
	defer func() { state.root = root }()

	if got := tx.Size(); got != want {
		t.Fatalf("Size() = %d after hiding pinned root, want cached total %d", got, want)
	}
}

func TestTxSizeCacheMatchesTransactionView(t *testing.T) {
	db, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		alpha, err := tx.CreateBucket([]byte("alpha"))
		if err != nil {
			return err
		}
		beta, err := tx.CreateBucket([]byte("beta"))
		if err != nil {
			return err
		}
		for i := 0; i < 2_000; i++ {
			key := []byte(fmt.Sprintf("%08d", i))
			if err := alpha.Put(key, bytes.Repeat([]byte{byte(i)}, 64)); err != nil {
				return err
			}
		}
		return beta.Put([]byte("key"), []byte("value"))
	}); err != nil {
		t.Fatal(err)
	}

	oldRead, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := oldRead.Rollback(); err != nil {
			t.Fatalf("rollback old read tx: %v", err)
		}
	}()
	oldSize := oldRead.Size()
	assertTxSizeMatchesWalk(t, oldRead)

	writeTx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	alpha := writeTx.Bucket([]byte("alpha"))
	if err := alpha.Put([]byte("00000000"), bytes.Repeat([]byte("x"), 256)); err != nil {
		t.Fatal(err)
	}
	if err := alpha.Delete([]byte("00000001")); err != nil {
		t.Fatal(err)
	}
	gamma, err := writeTx.CreateBucket([]byte("gamma"))
	if err != nil {
		t.Fatal(err)
	}
	if err := gamma.Put([]byte("g"), []byte("payload")); err != nil {
		t.Fatal(err)
	}
	assertTxSizeMatchesWalk(t, writeTx)
	if err := writeTx.Commit(); err != nil {
		t.Fatal(err)
	}

	if got := oldRead.Size(); got != oldSize {
		t.Fatalf("old read Size() = %d after later commit, want %d", got, oldSize)
	}
	assertTxSizeMatchesWalk(t, oldRead)

	if err := db.View(func(tx *Tx) error {
		assertTxSizeMatchesWalk(t, tx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	beforeLayoutChange := committedSize(t, db)
	if err := db.Update(func(tx *Tx) error {
		tx.Bucket([]byte("alpha")).SetFillPercent(0.75)
		assertTxSizeMatchesWalk(t, tx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if got := committedSize(t, db); got != beforeLayoutChange {
		t.Fatalf("Size() after layout-only commit = %d, want %d", got, beforeLayoutChange)
	}

	beforeRollback := committedSize(t, db)
	rollbackTx, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := rollbackTx.DeleteBucket([]byte("beta")); err != nil {
		t.Fatal(err)
	}
	assertTxSizeMatchesWalk(t, rollbackTx)
	if err := rollbackTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if got := committedSize(t, db); got != beforeRollback {
		t.Fatalf("Size() after rollback = %d, want %d", got, beforeRollback)
	}

	if err := db.Update(func(tx *Tx) error {
		if err := tx.DeleteBucket([]byte("beta")); err != nil {
			return err
		}
		assertTxSizeMatchesWalk(t, tx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.View(func(tx *Tx) error {
		assertTxSizeMatchesWalk(t, tx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var snapshot bytes.Buffer
	if err := db.View(func(tx *Tx) error {
		_, err := tx.WriteTo(&snapshot)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	restored, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	if err := restored.Restore(bytes.NewReader(snapshot.Bytes())); err != nil {
		t.Fatal(err)
	}
	if err := restored.View(func(tx *Tx) error {
		assertTxSizeMatchesWalk(t, tx)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestTxSizeCacheHandlesBucketDirectoryMutationEdges(t *testing.T) {
	db, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("replace"))
		if err != nil {
			return err
		}
		for i := 0; i < 100; i++ {
			if err := bucket.Put([]byte(fmt.Sprintf("%08d", i)), bytes.Repeat([]byte("x"), 64)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	oldRead, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := oldRead.Rollback(); err != nil {
			t.Fatalf("rollback old read tx: %v", err)
		}
	}()
	oldSize := oldRead.Size()

	createDelete, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	temporary, err := createDelete.CreateBucket([]byte("temporary"))
	if err != nil {
		t.Fatal(err)
	}
	if err := temporary.Put([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := createDelete.DeleteBucket([]byte("temporary")); err != nil {
		t.Fatal(err)
	}
	assertTxSizeMatchesWalk(t, createDelete)
	if got := createDelete.Size(); got != oldSize {
		t.Fatalf("Size() after create-then-delete = %d, want original %d", got, oldSize)
	}
	if err := createDelete.Commit(); err != nil {
		t.Fatal(err)
	}

	replace, err := db.Begin(true)
	if err != nil {
		t.Fatal(err)
	}
	if err := replace.DeleteBucket([]byte("replace")); err != nil {
		t.Fatal(err)
	}
	replacement, err := replace.CreateBucket([]byte("replace"))
	if err != nil {
		t.Fatal(err)
	}
	if err := replacement.Put([]byte("new"), []byte("small")); err != nil {
		t.Fatal(err)
	}
	assertTxSizeMatchesWalk(t, replace)
	if err := replace.Commit(); err != nil {
		t.Fatal(err)
	}

	if got := oldRead.Size(); got != oldSize {
		t.Fatalf("old read Size() after same-name replacement = %d, want %d", got, oldSize)
	}
	assertTxSizeMatchesWalk(t, oldRead)
	if err := db.View(func(tx *Tx) error {
		assertTxSizeMatchesWalk(t, tx)
		if got := string(tx.Bucket([]byte("replace")).Get([]byte("new"))); got != "small" {
			t.Fatalf("replacement value = %q, want small", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

const (
	snapshotBenchmarkRecords   = 2_000
	snapshotBenchmarkKeyBytes  = 64
	snapshotBenchmarkValueSize = 50 * 1024
)

func BenchmarkCheckpointWrite64BKey50KiBValue(b *testing.B) {
	db := buildLargeValueSnapshotDB(b)
	defer db.Close()
	tx, err := db.Begin(false)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(); err != nil {
			b.Fatal(err)
		}
	}()
	stats, err := tx.WriteCheckpoint(io.Discard, SnapshotMeta{RaftIndex: 1, RaftTerm: 1, ClusterID: 1})
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(stats.Bytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := tx.WriteCheckpoint(io.Discard, SnapshotMeta{RaftIndex: 1, RaftTerm: 1, ClusterID: 1}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCheckpointRestore64BKey50KiBValue(b *testing.B) {
	source := buildLargeValueSnapshotDB(b)
	data, stats := writeSnapshotForTest(b, source, SnapshotMeta{RaftIndex: 1, RaftTerm: 1, ClusterID: 1})
	source.Close()
	b.SetBytes(stats.Bytes)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		db := openSnapshotTestDB(b)
		_, err := db.RestoreCheckpoint(bytes.NewReader(data), RestoreOptions{
			ExpectedMeta: SnapshotMeta{RaftIndex: 1, RaftTerm: 1, ClusterID: 1},
			MaxBytes:     int64(len(data)),
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := db.Close(); err != nil {
			b.Fatal(err)
		}
	}
}

func buildLargeValueSnapshotDB(t testing.TB) *DB {
	t.Helper()
	db := openSnapshotTestDB(t)
	value := bytes.Repeat([]byte("v"), snapshotBenchmarkValueSize)
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		for i := 0; i < snapshotBenchmarkRecords; i++ {
			prefix := fmt.Sprintf("%020d", i)
			key := make([]byte, snapshotBenchmarkKeyBytes)
			copy(key, prefix)
			if err := bucket.Put(key, value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		db.Close()
		t.Fatal(err)
	}
	return db
}

func committedSize(t *testing.T, db *DB) int64 {
	t.Helper()
	var size int64
	if err := db.View(func(tx *Tx) error {
		size = tx.Size()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return size
}

func assertTxSizeMatchesWalk(t *testing.T, tx *Tx) {
	t.Helper()
	if got, want := tx.Size(), recursiveTxSize(tx); got != want {
		t.Fatalf("Size() = %d, recursive transaction view = %d", got, want)
	}
}

func recursiveTxSize(tx *Tx) int64 {
	var size int64
	seen := make(map[string]bool, len(tx.bctx))
	for _, entry := range tx.base.buckets {
		name, state := entry.name, entry.state
		if _, deleted := tx.deleted[name]; deleted {
			continue
		}
		seen[name] = true
		if bucket := tx.bctx[name]; bucket != nil {
			size += bucket.size()
		} else {
			size += recursiveNodeSize(state.root)
		}
	}
	for name, bucket := range tx.bctx {
		if !seen[name] {
			size += bucket.size()
		}
	}
	return size
}

func recursiveNodeSize(n *node) int64 {
	if n == nil {
		return 0
	}
	size := int64(n.size())
	if !n.isLeaf {
		for i := range n.inodes {
			size += recursiveNodeSize(n.inodes[i].child)
		}
	}
	return size
}

type shortSnapshotWriter struct{}

func (shortSnapshotWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return len(p) - 1, nil
}

type failAfterReader struct {
	r         *bytes.Reader
	remaining int64
	err       error
}

func (r *failAfterReader) Read(p []byte) (int, error) {
	if r.remaining == 0 {
		return 0, r.err
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.r.Read(p)
	r.remaining -= int64(n)
	return n, err
}

func openSnapshotTestDB(t testing.TB) *DB {
	t.Helper()
	db, err := Open("", 0600, nil)
	require.NoError(t, err)
	return db
}

func writeSnapshotForTest(t testing.TB, db *DB, meta SnapshotMeta) ([]byte, SnapshotStats) {
	t.Helper()
	var buf bytes.Buffer
	var stats SnapshotStats
	require.NoError(t, db.View(func(tx *Tx) error {
		var err error
		stats, err = tx.WriteCheckpoint(&buf, meta)
		return err
	}))
	return buf.Bytes(), stats
}

func requireSnapshotDBEmpty(t testing.TB, db *DB) {
	t.Helper()
	require.NoError(t, db.View(func(tx *Tx) error {
		name, _ := tx.Cursor().First()
		require.Nil(t, name)
		return nil
	}))
}

func rehashSnapshotForTest(data []byte) {
	footerOffset := len(data) - int(snapshotFooterSize)
	sum := sha256.Sum256(data[:footerOffset+32])
	copy(data[footerOffset+32:], sum[:])
}
