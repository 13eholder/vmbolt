package vmbolt_test

import (
	"fmt"
	"testing"

	bolt "github.com/13eholder/vmbolt"
)

func TestNodeBackedBucketOrdersAndOverwritesKeys(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("nodes"))
		if err != nil {
			return err
		}
		if err := b.Put([]byte("baz"), []byte("2")); err != nil {
			return err
		}
		if err := b.Put([]byte("foo"), []byte("0")); err != nil {
			return err
		}
		if err := b.Put([]byte("bar"), []byte("1")); err != nil {
			return err
		}
		return b.Put([]byte("foo"), []byte("3"))
	}))

	mustOk(t, db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket([]byte("nodes")).Cursor()
		want := [][2]string{{"bar", "1"}, {"baz", "2"}, {"foo", "3"}}
		i := 0
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if i >= len(want) {
				t.Fatalf("unexpected extra key %q", k)
			}
			if string(k) != want[i][0] || string(v) != want[i][1] {
				t.Fatalf("entry %d: got <%s,%s> want <%s,%s>", i, k, v, want[i][0], want[i][1])
			}
			i++
		}
		if i != len(want) {
			t.Fatalf("got %d entries, want %d", i, len(want))
		}
		return nil
	}))
}

func TestNodeBackedBucketSplitsAndKeepsKeys(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	const count = 5000
	value := make([]byte, 256)
	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("split"))
		if err != nil {
			return err
		}
		for i := 0; i < count; i++ {
			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}))

	mustOk(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("split"))
		for i := 0; i < count; i++ {
			if got := b.Get([]byte(fmt.Sprintf("%08d", i))); len(got) != len(value) {
				t.Fatalf("key %08d value len=%d want=%d", i, len(got), len(value))
			}
		}
		return nil
	}))
}

func TestNodeBackedBucketDeletesDoNotExposeRemovedKeys(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("delete"))
		if err != nil {
			return err
		}
		for _, key := range []string{"a", "b", "c"} {
			if err := b.Put([]byte(key), []byte("value-"+key)); err != nil {
				return err
			}
		}
		return nil
	}))
	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		return tx.Bucket([]byte("delete")).Delete([]byte("b"))
	}))
	mustOk(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("delete"))
		if got := b.Get([]byte("b")); got != nil {
			t.Fatalf("deleted key returned %q", got)
		}
		if got := string(b.Get([]byte("a"))); got != "value-a" {
			t.Fatalf("key a = %q", got)
		}
		if got := string(b.Get([]byte("c"))); got != "value-c" {
			t.Fatalf("key c = %q", got)
		}
		return nil
	}))
}

func TestNodeBackedBucketAllowsOversizeLargeValues(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	value := make([]byte, 128*1024)
	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("large"))
		if err != nil {
			return err
		}
		for i := 0; i < 3; i++ {
			if err := b.Put([]byte(fmt.Sprintf("k%d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}))

	mustOk(t, db.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("large"))
		for i := 0; i < 3; i++ {
			if got := b.Get([]byte(fmt.Sprintf("k%d", i))); len(got) != len(value) {
				t.Fatalf("k%d value len=%d want=%d", i, len(got), len(value))
			}
		}
		return nil
	}))
}
