package vmbolt_test

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	bolt "github.com/13eholder/vmbolt"
)

func mustOpenMem(t *testing.T) *bolt.DB {
	t.Helper()
	db, err := bolt.Open("", 0600, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return db
}

func mustOk(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%+v", err)
	}
}

type testDB struct {
	*bolt.DB
	t testing.TB
}

func mustCreateDB(t testing.TB) *testDB {
	t.Helper()
	db, err := bolt.Open("", 0600, nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	tdb := &testDB{DB: db, t: t}
	t.Cleanup(func() {
		if tdb.DB == nil {
			return
		}
		if err := checkDB(tdb.DB); err != nil {
			t.Fatalf("consistency check failed: %v", err)
		}
		if err := tdb.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
	})
	return tdb
}

func (db *testDB) MustCheck() {
	db.t.Helper()
	if err := checkDB(db.DB); err != nil {
		db.t.Fatalf("consistency check failed: %v", err)
	}
}

func (db *testDB) MustClose() {
	db.t.Helper()
	if db.DB == nil {
		return
	}
	if err := db.Close(); err != nil {
		db.t.Fatalf("close: %v", err)
	}
	db.DB = nil
}

func (db *testDB) CopyTempFile() {
	db.t.Helper()
	path := filepath.Join(db.t.TempDir(), "db.copy")
	err := db.View(func(tx *bolt.Tx) error {
		return tx.CopyFile(path, 0600)
	})
	if err != nil {
		db.t.Fatalf("copy temp file: %v", err)
	}
	fmt.Println("db copied to:", path)
}

func checkDB(db *bolt.DB) error {
	return db.View(func(tx *bolt.Tx) error {
		var errs []error
		for err := range tx.Check() {
			errs = append(errs, err)
			if len(errs) > 10 {
				break
			}
		}
		if len(errs) == 0 {
			return nil
		}
		return fmt.Errorf("%d error(s): %v", len(errs), errs)
	})
}

// tempfile returns a temporary file path (used by tests that still pass a path
// to Open, even though the pure-memory engine does not read/write it).
func tempfile() string {
	f, err := os.CreateTemp("", "bolt-")
	if err != nil {
		panic(err)
	}
	if err := f.Close(); err != nil {
		panic(err)
	}
	if err := os.Remove(f.Name()); err != nil {
		panic(err)
	}
	return f.Name()
}

// trunc truncates b to length, or returns b unchanged if it is shorter.
func trunc(b []byte, length int) []byte {
	if length < len(b) {
		return b[:length]
	}
	return b
}

// u64tob converts a uint64 into an 8-byte big-endian slice.
func u64tob(v uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, v)
	return b
}
