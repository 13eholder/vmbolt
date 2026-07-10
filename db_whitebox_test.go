package vmbolt_test

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bolt "github.com/13eholder/vmbolt"
	berrors "github.com/13eholder/vmbolt/errors"
)

func TestBeginTx_StateUnavailableAfterClose(t *testing.T) {
	db, err := bolt.Open(filepath.Join(t.TempDir(), "db"), 0666, nil)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	tx, err := db.Begin(false)
	require.Nil(t, tx)
	require.ErrorIs(t, err, berrors.ErrDatabaseNotOpen)
}

func TestView_GlobalSnapshotAcrossBuckets(t *testing.T) {
	db := mustOpenMem(t)
	defer func() { _ = db.Close() }()

	if err := db.Update(func(tx *bolt.Tx) error {
		meta, err := tx.CreateBucket([]byte("meta"))
		if err != nil {
			return err
		}
		key, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		if err := meta.Put([]byte("rev"), []byte("1")); err != nil {
			return err
		}
		return key.Put([]byte("k"), []byte("v1"))
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	readTx, err := db.Begin(false)
	if err != nil {
		t.Fatalf("begin read tx: %v", err)
	}
	defer func() { _ = readTx.Rollback() }()

	if err := db.Update(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte("meta"))
		key := tx.Bucket([]byte("key"))
		if err := meta.Put([]byte("rev"), []byte("2")); err != nil {
			return err
		}
		return key.Put([]byte("k"), []byte("v2"))
	}); err != nil {
		t.Fatalf("update: %v", err)
	}

	meta := readTx.Bucket([]byte("meta"))
	key := readTx.Bucket([]byte("key"))
	if got := string(meta.Get([]byte("rev"))); got != "1" {
		t.Fatalf("old read tx saw new meta revision: %q", got)
	}
	if got := string(key.Get([]byte("k"))); got != "v1" {
		t.Fatalf("old read tx saw new key value: %q", got)
	}

	if err := db.View(func(tx *bolt.Tx) error {
		meta := tx.Bucket([]byte("meta"))
		key := tx.Bucket([]byte("key"))
		if got := string(meta.Get([]byte("rev"))); got != "2" {
			t.Fatalf("new read tx expected meta revision 2, got %q", got)
		}
		if got := string(key.Get([]byte("k"))); got != "v2" {
			t.Fatalf("new read tx expected key value v2, got %q", got)
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
}

func TestPublishedTreeDropsTransactionContext(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	const valueSize = 50 * 1024
	value := make([]byte, valueSize)

	if err := db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("pods"))
		if err != nil {
			return err
		}
		for i := 0; i < 16; i++ {
			if err := b.Put([]byte(fmt.Sprintf("/registry/pods/node-a/pod-%04d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("pods"))
		if b == nil {
			t.Fatal("missing pods bucket")
		}
		for i := 0; i < 8; i++ {
			if err := b.Put([]byte(fmt.Sprintf("/registry/pods/node-b/pod-%04d", i)), value); err != nil {
				return err
			}
		}
		if err := b.Delete([]byte("/registry/pods/node-a/pod-0003")); err != nil {
			return err
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("pods"))
		if b == nil {
			t.Fatal("missing pods bucket")
		}
		if got := b.Get([]byte("/registry/pods/node-a/pod-0003")); got != nil {
			t.Fatalf("deleted pod still visible, len=%d", len(got))
		}
		for _, key := range []string{
			"/registry/pods/node-a/pod-0000",
			"/registry/pods/node-a/pod-0015",
			"/registry/pods/node-b/pod-0007",
		} {
			if got := b.Get([]byte(key)); len(got) != valueSize {
				t.Fatalf("%s len=%d want=%d", key, len(got), valueSize)
			}
		}
		for err := range tx.Check() {
			t.Fatalf("check failed: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestSplitKeepsAllKeys verifies that splitting (both on a fresh bucket and on
// a bucket with pre-existing committed data, across intervening read txs and
// unrelated bucket creation) preserves every key for both cursor iteration and
// point lookups. Regression guard for split/published-state bugs.
func TestSplitKeepsAllKeys(t *testing.T) {
	for _, n := range []int{50, 500, 3000} {
		t.Run(fmt.Sprintf("fresh/%d", n), func(t *testing.T) {
			db := mustOpenMem(t)
			defer db.Close()
			mustOk(t, db.Update(func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket([]byte("a"))
				if err != nil {
					return err
				}
				for i := 0; i < n; i++ {
					if err := b.Put([]byte(fmt.Sprintf("big-key-%05d", i)), make([]byte, 256)); err != nil {
						return err
					}
				}
				return nil
			}))
			checkAllSplitKeys(t, db, n)
		})

		t.Run(fmt.Sprintf("update/%d", n), func(t *testing.T) {
			db := mustOpenMem(t)
			defer db.Close()

			mustOk(t, db.Update(func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket([]byte("a"))
				if err != nil {
					return err
				}
				for i := 0; i < 100; i++ {
					if err := b.Put([]byte(fmt.Sprintf("k%05d", i)), []byte("v")); err != nil {
						return err
					}
				}
				return nil
			}))

			mustOk(t, db.View(func(tx *bolt.Tx) error {
				_ = tx.Bucket([]byte("a")).Get([]byte("k00000"))
				return nil
			}))

			mustOk(t, db.Update(func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket([]byte("b"))
				if err != nil {
					return err
				}
				return b.Put([]byte("x"), []byte("y"))
			}))

			mustOk(t, db.Update(func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte("a"))
				for i := 0; i < n; i++ {
					if err := b.Put([]byte(fmt.Sprintf("big-key-%05d", i)), make([]byte, 256)); err != nil {
						return err
					}
				}
				return nil
			}))

			checkAllSplitKeys(t, db, n)
			mustOk(t, db.View(func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte("a"))
				for i := 0; i < 100; i++ {
					if b.Get([]byte(fmt.Sprintf("k%05d", i))) == nil {
						t.Fatalf("lost small key k%05d", i)
					}
				}
				return nil
			}))
		})
	}
}

func checkAllSplitKeys(t *testing.T, db *bolt.DB, n int) {
	t.Helper()
	var count int
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("a"))
		mustOk(t, b.ForEach(func(k, v []byte) error {
			count++
			return nil
		}))
		for i := 0; i < n; i++ {
			if b.Get([]byte(fmt.Sprintf("big-key-%05d", i))) == nil {
				t.Fatalf("missing big-key-%05d (ForEach saw %d keys)", i, count)
			}
		}
		return nil
	}))
}

// TestPerBucketSanity exercises the per-bucket model end-to-end:
// create/get/delete buckets, put/get/delete keys across commits, force splits
// and rebalance merges, and verify bucket independence and rollback.
func TestPerBucketSanity(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		a, err := tx.CreateBucket([]byte("a"))
		if err != nil {
			return err
		}
		for i := 0; i < 100; i++ {
			if err := a.Put([]byte(pbsKey(i)), []byte(pbsVal(i))); err != nil {
				return err
			}
		}
		return nil
	}))

	mustOk(t, db.View(func(tx *bolt.Tx) error {
		a := tx.Bucket([]byte("a"))
		if a == nil {
			t.Fatal("bucket a is nil")
		}
		for i := 0; i < 100; i++ {
			got := a.Get([]byte(pbsKey(i)))
			want := []byte(pbsVal(i))
			if !bytes.Equal(got, want) {
				t.Fatalf("key %d: got %q want %q", i, got, want)
			}
		}
		return nil
	}))

	if err := db.Update(func(tx *bolt.Tx) error {
		a := tx.Bucket([]byte("a"))
		if err := a.Put([]byte("temp"), []byte("x")); err != nil {
			return err
		}
		return fmt.Errorf("intentional abort")
	}); err == nil {
		t.Fatal("expected the intentional abort error")
	}
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		if tx.Bucket([]byte("a")).Get([]byte("temp")) != nil {
			t.Fatal("rolled-back write persisted")
		}
		return nil
	}))

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("hello"), []byte("world"))
	}))
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		if got := tx.Bucket([]byte("b")).Get([]byte("hello")); string(got) != "world" {
			t.Fatalf("b.hello = %q", got)
		}
		if tx.Bucket([]byte("a")).Get([]byte(pbsKey(0))) == nil {
			t.Fatal("a lost data after b created")
		}
		return nil
	}))

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		a := tx.Bucket([]byte("a"))
		for i := 0; i < 3000; i++ {
			k := []byte(fmt.Sprintf("big-key-%05d", i))
			v := make([]byte, 256)
			if err := a.Put(k, v); err != nil {
				return err
			}
		}
		return nil
	}))
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		a := tx.Bucket([]byte("a"))
		for i := 0; i < 3000; i++ {
			if a.Get([]byte(fmt.Sprintf("big-key-%05d", i))) == nil {
				t.Fatalf("missing big-key-%05d", i)
			}
		}
		if a.Get([]byte(pbsKey(0))) == nil {
			t.Fatal("original key lost after splits")
		}
		return nil
	}))

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		a := tx.Bucket([]byte("a"))
		for i := 0; i < 1500; i++ {
			if err := a.Delete([]byte(fmt.Sprintf("big-key-%05d", i))); err != nil {
				return err
			}
		}
		return nil
	}))
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		a := tx.Bucket([]byte("a"))
		for i := 0; i < 1500; i++ {
			if a.Get([]byte(fmt.Sprintf("big-key-%05d", i))) != nil {
				t.Fatalf("key %d not deleted", i)
			}
		}
		for i := 1500; i < 3000; i++ {
			if a.Get([]byte(fmt.Sprintf("big-key-%05d", i))) == nil {
				t.Fatalf("key %d wrongly gone", i)
			}
		}
		return nil
	}))

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		return tx.DeleteBucket([]byte("b"))
	}))
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		if tx.Bucket([]byte("b")) != nil {
			t.Fatal("bucket b still present after delete")
		}
		return nil
	}))

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("b"))
		if err != nil {
			return err
		}
		return b.Put([]byte("again"), []byte("ok"))
	}))
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		if got := tx.Bucket([]byte("b")).Get([]byte("again")); string(got) != "ok" {
			t.Fatalf("recreated b.again = %q", got)
		}
		return nil
	}))

	mustOk(t, db.View(func(tx *bolt.Tx) error {
		names := map[string]bool{}
		mustOk(t, tx.ForEach(func(name []byte, _ *bolt.Bucket) error {
			names[string(name)] = true
			return nil
		}))
		if !names["a"] || !names["b"] {
			t.Fatalf("ForEach missed buckets: %v", names)
		}
		return nil
	}))
}

func pbsKey(i int) string { return fmt.Sprintf("k%05d", i) }
func pbsVal(i int) string { return fmt.Sprintf("v%05d", i) }

func TestMemoryMode_BasicCRUD(t *testing.T) {
	db, err := bolt.Open("memory-test.db", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("test"))
		if err != nil {
			return err
		}
		return b.Put([]byte("hello"), []byte("world"))
	})
	require.NoError(t, err)

	err = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("test"))
		require.NotNil(t, b)
		require.Equal(t, "world", string(b.Get([]byte("hello"))))
		return nil
	})
	require.NoError(t, err)

	err = db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("test")).Put([]byte("hello"), []byte("memory"))
	})
	require.NoError(t, err)

	err = db.View(func(tx *bolt.Tx) error {
		require.Equal(t, "memory", string(tx.Bucket([]byte("test")).Get([]byte("hello"))))
		return nil
	})
	require.NoError(t, err)

	err = db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("test")).Delete([]byte("hello"))
	})
	require.NoError(t, err)

	err = db.View(func(tx *bolt.Tx) error {
		require.Nil(t, tx.Bucket([]byte("test")).Get([]byte("hello")))
		return nil
	})
	require.NoError(t, err)
}

func TestMemoryMode_Cursor(t *testing.T) {
	db, err := bolt.Open("memory-cursor.db", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("cursor"))
		if err != nil {
			return err
		}
		for i := byte(0); i < 10; i++ {
			if err := b.Put([]byte{i}, []byte{i + 10}); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)

	err = db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("cursor")).Cursor()
		var count int
		for k, v := c.First(); k != nil; k, v = c.Next() {
			require.Equal(t, byte(count), k[0])
			require.Equal(t, byte(count+10), v[0])
			count++
		}
		require.Equal(t, 10, count)
		return nil
	})
	require.NoError(t, err)
}

func TestMemoryMode_TxRollback(t *testing.T) {
	db, err := bolt.Open("memory-rollback.db", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	err = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("tx"))
		return b.Put([]byte("k"), []byte("v1"))
	})
	require.NoError(t, err)

	tx, err := db.Begin(true)
	require.NoError(t, err)
	require.NoError(t, tx.Bucket([]byte("tx")).Put([]byte("k"), []byte("v2")))
	require.NoError(t, tx.Rollback())

	err = db.View(func(tx *bolt.Tx) error {
		require.Equal(t, "v1", string(tx.Bucket([]byte("tx")).Get([]byte("k"))))
		return nil
	})
	require.NoError(t, err)
}

func TestMemoryMode_NoFileLeftBehind(t *testing.T) {
	path := "memory-no-leak.db"
	_ = os.Remove(path)

	db, err := bolt.Open(path, 0600, nil)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	_, err = os.Stat(path)
	require.True(t, os.IsNotExist(err), "memory mode should not create a file")
}

// TestMemoryMode_MVCCIsolation verifies that a long-running read transaction
// does not see modifications made by a concurrent write transaction.
func TestMemoryMode_MVCCIsolation(t *testing.T) {
	db, err := bolt.Open("memory-mvcc.db", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	err = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("mvcc"))
		return b.Put([]byte("key"), []byte("v1"))
	})
	require.NoError(t, err)

	readTx, err := db.Begin(false)
	require.NoError(t, err)
	defer func() { _ = readTx.Rollback() }()

	b := readTx.Bucket([]byte("mvcc"))
	require.Equal(t, "v1", string(b.Get([]byte("key"))))

	err = db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("mvcc")).Put([]byte("key"), []byte("v2"))
	})
	require.NoError(t, err)

	require.Equal(t, "v1", string(b.Get([]byte("key"))))

	err = db.View(func(tx *bolt.Tx) error {
		require.Equal(t, "v2", string(tx.Bucket([]byte("mvcc")).Get([]byte("key"))))
		return nil
	})
	require.NoError(t, err)
}

func TestMemoryMode_PutCopiesValue(t *testing.T) {
	db, err := bolt.Open("memory-put-retains-value-reference.db", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	value := []byte("world")
	err = db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("test"))
		if err != nil {
			return err
		}
		return b.Put([]byte("hello"), value)
	})
	require.NoError(t, err)

	copy(value, []byte("xxxxx"))

	err = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("test"))
		require.NotNil(t, b)
		require.Equal(t, "world", string(b.Get([]byte("hello"))))
		return nil
	})
	require.NoError(t, err)
}

// TestMemoryMode_PageReuseIsolation verifies that old read transactions keep a
// stable view while a write transaction deletes and repopulates the bucket.
func TestMemoryMode_PageReuseIsolation(t *testing.T) {
	db, err := bolt.Open("memory-reuse.db", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	err = db.Update(func(tx *bolt.Tx) error {
		b, _ := tx.CreateBucket([]byte("data"))
		for i := 0; i < 1000; i++ {
			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), []byte("filler-data-here")); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)

	readTx, err := db.Begin(false)
	require.NoError(t, err)
	defer func() { _ = readTx.Rollback() }()

	b := readTx.Bucket([]byte("data"))
	c := b.Cursor()
	firstKey, firstVal := c.First()
	require.NotNil(t, firstKey)
	require.Equal(t, "filler-data-here", string(firstVal))

	err = db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("data"))
		c := b.Cursor()
		for k, _ := c.First(); k != nil; k, _ = c.First() {
			if err := c.Delete(); err != nil {
				return err
			}
		}
		for i := 0; i < 1000; i++ {
			if err := b.Put([]byte(fmt.Sprintf("new-%08d", i)), []byte("new-data-here-new")); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)

	require.Equal(t, "filler-data-here", string(firstVal))
	c2 := b.Cursor()
	k, v := c2.First()
	require.NotNil(t, k)
	require.Equal(t, "filler-data-here", string(v))
}

// TestMemoryMode_ConcurrentWriters verifies that only one write transaction
// proceeds at a time.
func TestMemoryMode_ConcurrentWriters(t *testing.T) {
	db, err := bolt.Open("memory-concurrent.db", 0600, nil)
	require.NoError(t, err)
	defer db.Close()

	err = db.Update(func(tx *bolt.Tx) error {
		_, err := tx.CreateBucket([]byte("counter"))
		return err
	})
	require.NoError(t, err)

	var wg sync.WaitGroup
	numGoroutines := 10
	numIterations := 100

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				err := db.Update(func(tx *bolt.Tx) error {
					key := []byte(fmt.Sprintf("g%d", id))
					return tx.Bucket([]byte("counter")).Put(key, []byte(fmt.Sprintf("%d", j)))
				})
				require.NoError(t, err)
			}
		}(i)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("concurrent writers timed out")
	}

	err = db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("counter"))
		for i := 0; i < numGoroutines; i++ {
			key := []byte(fmt.Sprintf("g%d", i))
			v := b.Get(key)
			require.NotNil(t, v)
			require.Equal(t, fmt.Sprintf("%d", numIterations-1), string(v))
		}
		return nil
	})
	require.NoError(t, err)
}

// BenchmarkCommitScaling measures the cost of a single-key write+commit as the
// bucket grows. With the path-copy COW B+tree, commit copies only the
// root-to-leaf path and publishes one new root pointer.
//
// Run: go test -bench BenchmarkCommitScaling -benchtime=1s ./...
func BenchmarkCommitScaling(b *testing.B) {
	for _, size := range []int{1_000, 10_000, 100_000} {
		b.Run(fmt.Sprintf("bucket=%d", size), func(b *testing.B) {
			db, err := bolt.Open(filepath.Join(b.TempDir(), "bench.db"), 0600, nil)
			if err != nil {
				b.Fatal(err)
			}
			defer db.Close()

			if err := db.Update(func(tx *bolt.Tx) error {
				_, err := tx.CreateBucket([]byte("b"))
				return err
			}); err != nil {
				b.Fatal(err)
			}

			const batchSize = 1000
			for i := 0; i < size; i += batchSize {
				end := min(i+batchSize, size)
				if err := db.Update(func(tx *bolt.Tx) error {
					bk := tx.Bucket([]byte("b"))
					for j := i; j < end; j++ {
						if err := bk.Put([]byte(fmt.Sprintf("%010d", j)), []byte("x")); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					b.Fatal(err)
				}
			}

			key := []byte(fmt.Sprintf("%010d", size/2))
			val := []byte("v")

			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if err := db.Update(func(tx *bolt.Tx) error {
					return tx.Bucket([]byte("b")).Put(key, val)
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

var benchmarkTxSizeResult int64

// BenchmarkTxSizeScaling measures only Size on a pinned committed view.
func BenchmarkTxSizeScaling(b *testing.B) {
	for _, count := range []int{1_000, 100_000} {
		b.Run(fmt.Sprintf("keys=%d", count), func(b *testing.B) {
			db, err := bolt.Open("", 0600, nil)
			require.NoError(b, err)
			defer db.Close()

			require.NoError(b, db.Update(func(tx *bolt.Tx) error {
				bucket, err := tx.CreateBucket([]byte("data"))
				if err != nil {
					return err
				}
				for i := 0; i < count; i++ {
					key := []byte(fmt.Sprintf("%08d", i))
					if err := bucket.Put(key, []byte("value")); err != nil {
						return err
					}
				}
				return nil
			}))

			tx, err := db.Begin(false)
			require.NoError(b, err)
			defer func() { require.NoError(b, tx.Rollback()) }()

			b.ReportAllocs()
			b.ResetTimer()
			var result int64
			for i := 0; i < b.N; i++ {
				result = tx.Size()
			}
			b.StopTimer()
			benchmarkTxSizeResult = result
		})
	}
}
