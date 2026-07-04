package vmbolt

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"
)

func TestEtcdKeyBucketLiveRevisionsSurviveCompactionLikeDeletes(t *testing.T) {
	db, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	const (
		total     = 320_000
		liveEvery = 97
	)

	live := make(map[int]struct{})
	value := make([]byte, 384)

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		b.SetMode(BucketModeBTree)
		b.SetFillPercent(0.9)
		for rev := 1; rev <= total; rev++ {
			if rev%liveEvery == 0 || rev == 213498 {
				live[rev] = struct{}{}
			}
			if err := b.Put(revKey(rev), value); err != nil {
				return fmt.Errorf("put rev %d: %w", rev, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	for start := 1; start <= total; start += 10_000 {
		end := min(start+10_000, total+1)
		if err := db.Update(func(tx *Tx) error {
			b := tx.Bucket([]byte("key"))
			for rev := start; rev < end; rev++ {
				if _, ok := live[rev]; ok {
					continue
				}
				if err := b.Delete(revKey(rev)); err != nil {
					return fmt.Errorf("delete rev %d: %w", rev, err)
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		for rev := range live {
			if got := b.Get(revKey(rev)); got == nil {
				t.Fatalf("live revision %d missing", rev)
			}
		}
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func revKey(main int) []byte {
	k := make([]byte, 16)
	binary.BigEndian.PutUint64(k[:8], uint64(main))
	return k
}

func TestDeleteFirstKeyOfChildRefreshesParentSeparatorOnCommit(t *testing.T) {
	db, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		b.SetLeafNodeSize(256)
		b.SetBranchNodeSize(256)
		for i := 0; i < 200; i++ {
			if err := b.Put(testKey(i), []byte("value")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var deleted, next []byte
	if err := db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		deleted, next = firstTwoKeysOfNonLeftmostLeaf(t, b)
		if err := b.Delete(deleted); err != nil {
			return err
		}
		if got := b.Get(deleted); got != nil {
			t.Fatalf("deleted key still visible in same tx: %q", deleted)
		}
		if got := b.Get(next); got == nil {
			t.Fatalf("next key %q missing in same tx after first-key delete", next)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		if got := b.Get(deleted); got != nil {
			t.Fatalf("deleted key visible after commit: %q", deleted)
		}
		if got := b.Get(next); got == nil {
			t.Fatalf("next key %q missing after commit", next)
		}
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteFirstKeyThenInsertGapKeyInSameTransaction(t *testing.T) {
	db, err := Open("", 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		b.SetLeafNodeSize(256)
		b.SetBranchNodeSize(256)
		for i := 0; i < 200; i += 2 {
			if err := b.Put(testKey(i), []byte("value")); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var deleted, inserted, next []byte
	if err := db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		deleted, next = firstTwoKeysOfNonLeftmostLeaf(t, b)
		inserted = cloneBytes(deleted)
		inserted[len(inserted)-1]++

		if bytes.Compare(inserted, next) >= 0 {
			t.Fatalf("test setup did not produce a gap: deleted=%q inserted=%q next=%q", deleted, inserted, next)
		}
		if err := b.Delete(deleted); err != nil {
			return err
		}
		if err := b.Put(inserted, []byte("gap")); err != nil {
			return err
		}
		if got := b.Get(inserted); string(got) != "gap" {
			t.Fatalf("inserted key value in same tx = %q, want gap", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		if got := b.Get(deleted); got != nil {
			t.Fatalf("deleted key visible after commit: %q", deleted)
		}
		if got := b.Get(inserted); string(got) != "gap" {
			t.Fatalf("inserted key value after commit = %q, want gap", got)
		}
		if got := b.Get(next); got == nil {
			t.Fatalf("next key %q missing after commit", next)
		}
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func firstTwoKeysOfNonLeftmostLeaf(t *testing.T, b *Bucket) ([]byte, []byte) {
	t.Helper()

	var leaves []*node
	b.forEachNode(func(n *node, _ int) {
		if n.isLeaf && len(n.inodes) >= 2 {
			leaves = append(leaves, n)
		}
	})
	if len(leaves) < 2 {
		t.Fatalf("test setup produced %d leaves, want at least 2", len(leaves))
	}
	leaf := leaves[1]
	return cloneBytes(leaf.inodes[0].key), cloneBytes(leaf.inodes[1].key)
}

func testKey(i int) []byte {
	return []byte(fmt.Sprintf("%08d", i))
}
