package vmbolt

import (
	"bytes"
	"fmt"
	"testing"
)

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
	state := tx.base.buckets["data"]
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
	for name, state := range tx.base.buckets {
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
