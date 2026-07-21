package vmbolt

import (
	"bytes"
	"fmt"
	"io"
	"testing"
)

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
	defer tx.Rollback()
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

func buildLargeValueSnapshotDB(tb testing.TB) *DB {
	tb.Helper()
	db := openSnapshotTestDB(tb)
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
		tb.Fatal(err)
	}
	return db
}
