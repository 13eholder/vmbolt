package vmbolt_test

import (
	"bytes"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	bolt "github.com/13eholder/vmbolt"
)

// TestBTreeFuzz_ModelBasedMixedWorkload is the P0 model-based B+tree fuzzer.
//
// Each run builds a tree with a random shape (fill × node sizes × value
// size), then drives a mix of operations across many SMALL transactions
// (mirroring etcd's batched write path) and, after EVERY commit, checks the
// published tree against an in-memory reference map:
//
//   - Tx.Check passes (branch separators, strict key order, reachability);
//   - Get(k) for every live key matches the reference value byte-for-byte;
//   - Get on an absent key returns nil;
//   - a forward cursor scan equals the sorted reference exactly;
//   - a reverse cursor scan equals the reverse reference exactly.
//
// Two workload shapes are exercised:
//
//  1. BTree × {fill 0.1, 0.5, 0.9, 1.0}: bulk-seed a contiguous key block, then
//     churn with single Put/Delete AND contiguous range-delete swaths. The swaths
//     empty whole runs of leaves and force cascading sibling merges — the exact
//     shape that exposed the rebalance/stale-separator bug.
//
//  2. Monotonic revision keys + scattered/range compaction of old
//     revisions): mirrors etcd's `key` bucket, the S10 workload.
//
// The Put path reuses a caller buffer and mutates it after Put, so this test
// also regresses the value-aliasing bug (Put must copy the value).
//
// Single-threaded by design: it targets structural/correctness invariants of
// the COW B+tree, not publish/read concurrency (covered separately). Runs are
// reproducible from the single printed seed:
//
//	go test -run TestBTreeFuzz_ModelBasedMixedWorkload -v -quick.seed=<n> -quick.count=<runs>
func TestBTreeFuzz_ModelBasedMixedWorkload(t *testing.T) {
	if testing.Short() {
		t.Skip("fuzz: long")
	}
	matrix := []struct {
		name      string
		fill      float64
		monotonic bool
	}{
		{"btree/fill-0.1", 0.1, false},
		{"btree/fill-0.5", 0.5, false},
		{"btree/fill-0.9", 0.9, false},
		{"btree/fill-1.0", 1.0, true},
	}
	runs := max(qcount, 1)
	for _, m := range matrix {
		t.Run(m.name, func(t *testing.T) {
			for r := range runs {
				// Derive a per-run, per-mode seed from the global qseed so the whole
				// suite is reproducible from the one printed seed.
				seed := int64(qseed) + int64(r)*9176 + int64(len(m.name))*131
				if err := runBTreeFuzz(m.fill, m.monotonic, seed); err != nil {
					t.Fatalf("run %d (seed=%d): %v", r, seed, err)
				}
			}
		})
	}
}

func runBTreeFuzz(fill float64, monotonic bool, seed int64) error {
	rnd := rand.New(rand.NewSource(seed))
	db, err := bolt.Open("", 0600, nil)
	if err != nil {
		return fmt.Errorf("open: %w", err)
	}
	defer db.Close()

	// Randomize tree shape per run so the matrix covers shallow-wide and
	// deep-narrow trees, multi-key leaves (the merge-triggering shape) and
	// single-key leaves, across a range of split thresholds.
	leafSizes := []int{256, 1024, 8192, 32768}
	branchSizes := []int{256, 1024, 8192}
	leaf := leafSizes[rnd.Intn(len(leafSizes))]
	branch := branchSizes[rnd.Intn(len(branchSizes))]
	vlen := 8 + rnd.Intn(400)

	if err := db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("k"))
		if err != nil {
			return err
		}
		b.SetLeafNodeSize(leaf)
		b.SetBranchNodeSize(branch)
		b.SetFillPercent(fill)
		return nil
	}); err != nil {
		return err
	}

	ref := make(map[string][]byte) // reference model: live key -> expected value
	valBuf := make([]byte, vlen)   // reusable Put buffer (also catches value aliasing)

	if monotonic {
		return fuzzMonotonic(db, ref, valBuf, rnd)
	}
	return fuzzBTreeRandom(db, ref, valBuf, rnd)
}

// fuzzBTreeRandom: bulk-seed a contiguous key block, then churn with single
// ops and contiguous range-delete swaths that empty runs of leaves and force
// cascading merges.
func fuzzBTreeRandom(db *bolt.DB, ref map[string][]byte, valBuf []byte, rnd *rand.Rand) error {
	keySpace := 1000 + rnd.Intn(2000) // numeric keys [0, keySpace)
	bulkN := keySpace/2 + rnd.Intn(keySpace/2)

	// Phase 1: bulk-seed a contiguous block in one tx (builds a clean tree).
	if err := db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("k"))
		for i := range bulkN {
			if err := fuzzPut(b, ref, valBuf, rnd, fuzzNumKey(i)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("bulk seed: %w", err)
	}
	if err := validateAgainstModel(db, ref); err != nil {
		return fmt.Errorf("after bulk seed: %w", err)
	}

	// Phase 2: churn — single put/delete, range-delete swaths, occasional get.
	txCount := 30 + rnd.Intn(60)
	for txi := range txCount {
		ops := 1 + rnd.Intn(6)
		if err := db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("k"))
			for range ops {
				switch p := rnd.Intn(100); {
				case p < 40: // single Put (insert or update)
					idx := rnd.Intn(keySpace)
					if err := fuzzPut(b, ref, valBuf, rnd, fuzzNumKey(idx)); err != nil {
						return err
					}
				case p < 65: // single Delete
					idx := rnd.Intn(keySpace)
					key := fuzzNumKey(idx)
					if err := b.Delete(key); err != nil {
						return err
					}
					delete(ref, string(key))
				case p < 90: // contiguous range-delete swath (forces cascading merges)
					lo := rnd.Intn(keySpace)
					width := 1 + rnd.Intn(keySpace/5+1)
					hi := min(lo+width, keySpace)
					for idx := lo; idx < hi; idx++ {
						key := fuzzNumKey(idx)
						if err := b.Delete(key); err != nil {
							return err
						}
						delete(ref, string(key))
					}
				default: // Get (read-your-own-writes validated at tx boundary)
					_ = b.Get(fuzzNumKey(rnd.Intn(keySpace)))
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("tx %d op failed: %w", txi, err)
		}
		if err := validateAgainstModel(db, ref); err != nil {
			return fmt.Errorf("after tx %d: %w", txi, err)
		}
	}
	return nil
}

// fuzzMonotonic: append monotonically increasing revision keys, periodically
// compacting older revisions (single + range), mirroring etcd's `key` bucket.
func fuzzMonotonic(db *bolt.DB, ref map[string][]byte, valBuf []byte, rnd *rand.Rand) error {
	nextRev := 1
	bulkN := 200 + rnd.Intn(800)

	// Phase 1: bulk-seed revisions 1..bulkN.
	if err := db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("k"))
		for rev := 1; rev <= bulkN; rev++ {
			if err := fuzzPut(b, ref, valBuf, rnd, fuzzNumKey(rev)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("bulk seed: %w", err)
	}
	nextRev = bulkN + 1
	if err := validateAgainstModel(db, ref); err != nil {
		return fmt.Errorf("after bulk seed: %w", err)
	}

	// Phase 2: append new revisions + compact old ones.
	txCount := 30 + rnd.Intn(60)
	for txi := range txCount {
		ops := 1 + rnd.Intn(6)
		if err := db.Update(func(tx *bolt.Tx) error {
			b := tx.Bucket([]byte("k"))
			for range ops {
				switch p := rnd.Intn(100); {
				case p < 65: // append a new revision
					rev := nextRev
					nextRev++
					if err := fuzzPut(b, ref, valBuf, rnd, fuzzNumKey(rev)); err != nil {
						return err
					}
				case p < 85: // compact one old revision
					if nextRev <= 1 {
						continue
					}
					rev := 1 + rnd.Intn(nextRev-1)
					key := fuzzNumKey(rev)
					if err := b.Delete(key); err != nil {
						return err
					}
					delete(ref, string(key))
				default: // compact a contiguous range of old revisions
					if nextRev <= 2 {
						continue
					}
					lo := 1 + rnd.Intn(nextRev-2)
					width := 1 + rnd.Intn(1+bulkN/8)
					hi := lo + width
					if hi >= nextRev {
						hi = nextRev - 1
					}
					for rev := lo; rev <= hi; rev++ {
						key := fuzzNumKey(rev)
						if err := b.Delete(key); err != nil {
							return err
						}
						delete(ref, string(key))
					}
				}
			}
			return nil
		}); err != nil {
			return fmt.Errorf("tx %d op failed: %w", txi, err)
		}
		if err := validateAgainstModel(db, ref); err != nil {
			return fmt.Errorf("after tx %d: %w", txi, err)
		}
	}
	return nil
}

// fuzzPut writes key→val using a reusable caller buffer, then mutates that
// buffer. A correct engine copies the value on Put, so the stored value must
// equal the snapshot taken before the mutation. The reference map stores that
// snapshot.
func fuzzPut(b *bolt.Bucket, ref map[string][]byte, valBuf []byte, rnd *rand.Rand, key []byte) error {
	vlen := cap(valBuf)
	val := valBuf[:vlen]
	rnd.Read(val)
	expected := append([]byte(nil), val...) // snapshot the exact bytes Put must retain
	if err := b.Put(key, val); err != nil {
		return err
	}
	val[0] ^= 0xFF // post-Put mutation of the caller buffer must NOT affect stored value
	ref[string(key)] = expected
	return nil
}

// fuzzNumKey renders a non-negative int as an 8-byte zero-padded decimal so
// lexicographic order equals numeric order (ranges stay contiguous in key space).
func fuzzNumKey(i int) []byte {
	if i < 0 {
		panic("fuzzNumKey: negative")
	}
	b := make([]byte, 8)
	for x := 7; x >= 0; x-- {
		b[x] = byte('0' + i%10)
		i /= 10
	}
	return b
}

type fuzzKV struct{ k, v []byte }

func validateAgainstModel(db *bolt.DB, ref map[string][]byte) error {
	want := make([]fuzzKV, 0, len(ref))
	for k, v := range ref {
		want = append(want, fuzzKV{[]byte(k), v})
	}
	sort.Slice(want, func(i, j int) bool { return bytes.Compare(want[i].k, want[j].k) < 0 })

	return db.View(func(tx *bolt.Tx) error {
		for err := range tx.Check() {
			return fmt.Errorf("Tx.Check: %w", err)
		}
		b := tx.Bucket([]byte("k"))

		// 1. Every live key is Get-able with its exact value.
		for _, e := range want {
			if got := b.Get(e.k); !bytes.Equal(got, e.v) {
				return fmt.Errorf("Get(%q)=%q want %q", e.k, got, e.v)
			}
		}
		// 2. An absent key returns nil.
		absent := []byte("zzz-absent-zzz")
		if got := b.Get(absent); got != nil {
			return fmt.Errorf("absent Get(%q)=%q want nil", absent, got)
		}
		// 3. Forward cursor scan == sorted reference.
		if err := fuzzAssertScan(b, want, true); err != nil {
			return err
		}
		// 4. Reverse cursor scan == reverse reference.
		if err := fuzzAssertScan(b, want, false); err != nil {
			return err
		}
		return nil
	})
}

// fuzzAssertScan walks the full bucket in the requested direction and compares
// every emitted key/value against the (optionally reversed) reference. Cursor
// returned slices are only valid until the next cursor call, so each step is
// compared inline without cloning.
func fuzzAssertScan(b *bolt.Bucket, want []fuzzKV, forward bool) error {
	c := b.Cursor()
	n := len(want)
	i := 0
	k, v := c.First()
	if !forward {
		k, v = c.Last()
	}
	dir := "fwd"
	if !forward {
		dir = "rev"
	}
	for k != nil {
		idx := i
		if !forward {
			idx = n - 1 - i
		}
		if idx < 0 || idx >= n {
			return fmt.Errorf("%s scan: extra key %q at step %d", dir, k, i)
		}
		if !bytes.Equal(k, want[idx].k) || !bytes.Equal(v, want[idx].v) {
			return fmt.Errorf("%s scan step %d (idx %d): got (%q,%q) want (%q,%q)",
				dir, i, idx, k, v, want[idx].k, want[idx].v)
		}
		i++
		if forward {
			k, v = c.Next()
		} else {
			k, v = c.Prev()
		}
	}
	if i != n {
		return fmt.Errorf("%s scan: visited %d keys, want %d", dir, i, n)
	}
	return nil
}
