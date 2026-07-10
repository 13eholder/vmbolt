package vmbolt

import (
	"fmt"
	"testing"
)

const (
	appendPolicyBenchKeys       = 50_000
	appendPolicyBenchBatchSize  = 1_000
	appendPolicyBenchLeafSize   = 64 * 1024
	appendPolicyBenchBranchSize = 16 * 1024
	appendPolicyBenchLiveEvery  = 97
	appendPolicyLargeKeys       = 5_000
	appendPolicyLargeBatchSize  = 100
	appendPolicyLargeValueSize  = 50 * 1024
	appendPolicyLargeLeafSize   = 1024 * 1024
)

type appendPolicyBenchMode struct {
	name      string
	configure func(*Bucket)
}

var appendPolicyBenchModes = []appendPolicyBenchMode{
	{
		name: "btree-fill-1.0",
		configure: func(bucket *Bucket) {
			bucket.SetMode(BucketModeBTree)
			bucket.SetFillPercent(1.0)
		},
	},
	{
		name: "append",
		configure: func(bucket *Bucket) {
			bucket.SetAppendOptimized()
		},
	},
}

func BenchmarkAppendPolicySequentialLoad(b *testing.B) {
	for _, mode := range appendPolicyBenchModes {
		b.Run(mode.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(appendPolicyBenchKeys, "keys/op")
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				db := newAppendPolicyBenchDB(b, mode)
				b.StartTimer()
				loadAppendPolicyBenchKeys(b, db)
				b.StopTimer()
				reportAppendPolicyBenchShape(b, db, appendPolicyBenchLeafSize)
				db.Close()
			}
		})
	}
}

func BenchmarkAppendPolicyCompaction(b *testing.B) {
	for _, mode := range appendPolicyBenchModes {
		b.Run(mode.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				db := newAppendPolicyBenchDB(b, mode)
				loadAppendPolicyBenchKeys(b, db)
				b.StartTimer()
				compactAppendPolicyBenchKeys(b, db)
				b.StopTimer()
				reportAppendPolicyBenchShape(b, db, appendPolicyBenchLeafSize)
				db.Close()
			}
		})
	}
}

func BenchmarkAppendPolicyScanAfterLoad(b *testing.B) {
	benchmarkAppendPolicyScan(b, false)
}

func BenchmarkAppendPolicyScanAfterCompaction(b *testing.B) {
	benchmarkAppendPolicyScan(b, true)
}

func benchmarkAppendPolicyScan(b *testing.B, compact bool) {
	for _, mode := range appendPolicyBenchModes {
		b.Run(mode.name, func(b *testing.B) {
			db := newAppendPolicyBenchDB(b, mode)
			defer db.Close()
			loadAppendPolicyBenchKeys(b, db)
			if compact {
				compactAppendPolicyBenchKeys(b, db)
			}
			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			reportAppendPolicyBenchShape(b, db, appendPolicyBenchLeafSize)
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				if err := db.View(func(tx *Tx) error {
					cursor := tx.Bucket([]byte("key")).Cursor()
					for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkAppendPolicyK8sLargeValueSequentialLoad(b *testing.B) {
	for _, mode := range appendPolicyBenchModes {
		b.Run(mode.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ReportMetric(appendPolicyLargeKeys, "keys/op")
			for i := 0; i < b.N; i++ {
				b.StopTimer()
				db := newAppendPolicyLargeBenchDB(b, mode)
				b.StartTimer()
				loadAppendPolicyLargeBenchKeys(b, db)
				b.StopTimer()
				reportAppendPolicyBenchShape(b, db, appendPolicyLargeLeafSize)
				db.Close()
			}
		})
	}
}

func BenchmarkAppendPolicyK8sLargeValueScanAfterLoad(b *testing.B) {
	for _, mode := range appendPolicyBenchModes {
		b.Run(mode.name, func(b *testing.B) {
			db := newAppendPolicyLargeBenchDB(b, mode)
			defer db.Close()
			loadAppendPolicyLargeBenchKeys(b, db)

			b.ReportAllocs()
			b.ResetTimer()
			b.StopTimer()
			reportAppendPolicyBenchShape(b, db, appendPolicyLargeLeafSize)
			b.StartTimer()
			for i := 0; i < b.N; i++ {
				if err := db.View(func(tx *Tx) error {
					cursor := tx.Bucket([]byte("key")).Cursor()
					for key, _ := cursor.First(); key != nil; key, _ = cursor.Next() {
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func newAppendPolicyBenchDB(b *testing.B, mode appendPolicyBenchMode) *DB {
	b.Helper()
	db, err := Open("", 0600, nil)
	if err != nil {
		b.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		mode.configure(bucket)
		bucket.SetLeafNodeSize(appendPolicyBenchLeafSize)
		bucket.SetBranchNodeSize(appendPolicyBenchBranchSize)
		return nil
	}); err != nil {
		db.Close()
		b.Fatal(err)
	}
	return db
}

func loadAppendPolicyBenchKeys(b *testing.B, db *DB) {
	b.Helper()
	value := make([]byte, 384)
	for start := 0; start < appendPolicyBenchKeys; start += appendPolicyBenchBatchSize {
		end := min(start+appendPolicyBenchBatchSize, appendPolicyBenchKeys)
		if err := db.Update(func(tx *Tx) error {
			bucket := tx.Bucket([]byte("key"))
			for i := start; i < end; i++ {
				if err := bucket.Put(appendPolicyBenchKey(i), value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func compactAppendPolicyBenchKeys(b *testing.B, db *DB) {
	b.Helper()
	if err := db.Update(func(tx *Tx) error {
		bucket := tx.Bucket([]byte("key"))
		for i := 0; i < appendPolicyBenchKeys; i++ {
			if i%appendPolicyBenchLiveEvery == 0 {
				continue
			}
			if err := bucket.Delete(appendPolicyBenchKey(i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}

func reportAppendPolicyBenchShape(b *testing.B, db *DB, leafSize int) {
	b.Helper()
	if err := db.View(func(tx *Tx) error {
		bucket := tx.Bucket([]byte("key"))
		stats := bucket.Stats()
		leaves := 0
		bucket.forEachNode(func(node *node, _ int) {
			if node.isLeaf {
				leaves++
			}
		})
		b.ReportMetric(float64(leaves), "leaves")
		b.ReportMetric(float64(stats.Depth), "depth")
		if leaves != 0 {
			utilization := 100 * float64(stats.LeafInuse) / float64(leaves*leafSize)
			b.ReportMetric(utilization, "leaf-util-%")
		}
		return nil
	}); err != nil {
		b.Fatal(err)
	}
}

func newAppendPolicyLargeBenchDB(b *testing.B, mode appendPolicyBenchMode) *DB {
	b.Helper()
	db, err := Open("", 0600, nil)
	if err != nil {
		b.Fatal(err)
	}
	if err := db.Update(func(tx *Tx) error {
		bucket, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		mode.configure(bucket)
		bucket.SetLeafNodeSize(appendPolicyLargeLeafSize)
		bucket.SetBranchNodeSize(appendPolicyBenchBranchSize)
		return nil
	}); err != nil {
		db.Close()
		b.Fatal(err)
	}
	return db
}

func loadAppendPolicyLargeBenchKeys(b *testing.B, db *DB) {
	b.Helper()
	value := make([]byte, appendPolicyLargeValueSize)
	for start := 0; start < appendPolicyLargeKeys; start += appendPolicyLargeBatchSize {
		end := min(start+appendPolicyLargeBatchSize, appendPolicyLargeKeys)
		if err := db.Update(func(tx *Tx) error {
			bucket := tx.Bucket([]byte("key"))
			for i := start; i < end; i++ {
				if err := bucket.Put(appendPolicyBenchKey(i), value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func appendPolicyBenchKey(i int) []byte {
	return []byte(fmt.Sprintf("%016d", i))
}
