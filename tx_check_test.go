package vmbolt_test

import (
	"fmt"
	"strings"
	"testing"

	bolt "github.com/13eholder/vmbolt"
)

func TestCheck_PublicWellFormedDatabase(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		for _, name := range []string{"alpha", "beta"} {
			b, err := tx.CreateBucket([]byte(name))
			if err != nil {
				return err
			}
			for i := 0; i < 1000; i++ {
				if err := b.Put([]byte(fmt.Sprintf("key-%04d", i)), []byte("value")); err != nil {
					return err
				}
			}
		}
		return nil
	}))

	mustOk(t, db.View(func(tx *bolt.Tx) error {
		for err := range tx.Check() {
			t.Fatalf("unexpected check error: %v", err)
		}
		return nil
	}))
}

func TestCheck_PublicOptionsAccepted(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	mustOk(t, db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("data"))
		if err != nil {
			return err
		}
		return b.Put([]byte("k"), []byte("v"))
	}))

	mustOk(t, db.View(func(tx *bolt.Tx) error {
		for err := range tx.Check(bolt.WithPageId(1), bolt.WithKVStringer(bolt.HexKVStringer())) {
			t.Fatalf("unexpected check error: %v", err)
		}
		return nil
	}))
}

func TestCheck_PublicClosedTransactionReportsError(t *testing.T) {
	db := mustOpenMem(t)
	defer db.Close()

	tx, err := db.Begin(false)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}

	var got []string
	for err := range tx.Check() {
		got = append(got, err.Error())
	}
	if len(got) != 1 || !strings.Contains(got[0], "no pinned snapshot") {
		t.Fatalf("closed tx check errors = %v", got)
	}
}
