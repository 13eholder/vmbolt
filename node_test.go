package vmbolt

import (
	"fmt"
	"path/filepath"
	"testing"
)

func TestNode_put(t *testing.T) {
	node := &node{
		isLeaf: true,
		inodes: make([]inode, 0, 4),
	}

	node.put([]byte("baz"), []byte("baz"), []byte("2"), nil, 0)
	node.put([]byte("foo"), []byte("foo"), []byte("0"), nil, 0)
	node.put([]byte("bar"), []byte("bar"), []byte("1"), nil, 0)
	node.put([]byte("foo"), []byte("foo"), []byte("3"), nil, 0)

	if len(node.inodes) != 3 {
		t.Fatalf("len(node.inodes) = %d, want 3", len(node.inodes))
	}

	want := [][2]string{{"bar", "1"}, {"baz", "2"}, {"foo", "3"}}
	for i, inode := range node.inodes {
		if string(inode.key) != string(want[i][0]) || string(inode.value) != string(want[i][1]) {
			t.Fatalf("inode %d = <%s,%s>, want <%s,%s>", i, inode.key, inode.value, want[i][0], want[i][1])
		}
	}
}

func TestNode_delete(t *testing.T) {
	node := &node{
		isLeaf: true,
		inodes: make([]inode, 0, 4),
	}

	node.put([]byte("baz"), []byte("baz"), []byte("2"), nil, 0)
	node.put([]byte("foo"), []byte("foo"), []byte("0"), nil, 0)
	node.put([]byte("bar"), []byte("bar"), []byte("1"), nil, 0)
	node.put([]byte("foo"), []byte("foo"), []byte("3"), nil, 0)

	node.del([]byte("baz"))
	if len(node.inodes) != 2 {
		t.Fatalf("len(node.inodes) = %d, want 2", len(node.inodes))
	}

	if !node.unbalanced {
		t.Fatalf("node.unbalanced = false,want true")
	}

	want := [][2]string{{"bar", "1"}, {"foo", "3"}}
	for i, inode := range node.inodes {
		if string(inode.key) != string(want[i][0]) || string(inode.value) != string(want[i][1]) {
			t.Fatalf("inode %d = <%s,%s>, want <%s,%s>", i, inode.key, inode.value, want[i][0], want[i][1])
		}
	}

	if len(node.inodes) >= 3 && (node.inodes[2].key != nil || node.inodes[2].value != nil) {
		t.Fatalf("inode 2 = <%s,%s>, want <nil,nil>", node.inodes[2].key, node.inodes[2].value)
	}

	node.del([]byte("bar"))
	node.del([]byte("foo"))

	if len(node.inodes) != 0 {
		t.Fatalf("len(node.inodes) = %d, want 0", len(node.inodes))
	}

	if !node.unbalanced {
		t.Fatalf("node.unbalanced = false,want true")
	}
}

func TestDefaultBucketLayoutNodeSizes(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "default-layout.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		if got := b.layout.fillPercent; got != DefaultFillPercent {
			t.Fatalf("default fill percent = %f, want %f", got, DefaultFillPercent)
		}
		if got := b.layout.leafMaxNodeSize; got != defaultLeafMaxNodeSizeBytes {
			t.Fatalf("default leaf node size = %d, want %d", got, defaultLeafMaxNodeSizeBytes)
		}
		if got := b.layout.branchMaxNodeSize; got != defaultBranchMaxNodeSizeBytes {
			t.Fatalf("default branch node size = %d, want %d", got, defaultBranchMaxNodeSizeBytes)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAppendModeSplitsLeavesBounded(t *testing.T) {
	const leafLimit = 256

	db, err := Open(filepath.Join(t.TempDir(), "append.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		b.SetAppendOptimized()
		b.SetLeafNodeSize(leafLimit)
		b.SetBranchNodeSize(256)
		value := []byte("0123456789abcdef")
		for i := 0; i < 200; i++ {
			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		for err := range tx.Check() {
			t.Fatal(err)
		}
		var maxLeaf int
		tx.Bucket([]byte("key")).forEachNode(func(n *node, _ int) {
			if !n.isLeaf {
				return
			}
			if sz := n.size(); sz > maxLeaf {
				maxLeaf = sz
			}
		})
		if maxLeaf > leafLimit {
			t.Fatalf("leaf size %d exceeds limit %d", maxLeaf, leafLimit)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestBucketLayoutPersistsAcrossTransactions(t *testing.T) {
	const (
		leafLimit   = 256
		branchLimit = 512
	)

	db, err := Open(filepath.Join(t.TempDir(), "layout-persist.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateBucket([]byte("key"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		b.SetAppendOptimized()
		b.SetLeafNodeSize(leafLimit)
		b.SetBranchNodeSize(branchLimit)
		b.SetAppendRightMinKeys(3)
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		if b.layout.mode != BucketModeAppend {
			t.Fatalf("mode = %d, want append", b.layout.mode)
		}
		if b.FillPercent() != 1.0 {
			t.Fatalf("fill percent = %f, want 1.0", b.FillPercent())
		}
		if b.layout.fillPercent != 1.0 {
			t.Fatalf("layout fill percent = %f, want 1.0", b.layout.fillPercent)
		}
		if b.layout.leafMaxNodeSize != leafLimit {
			t.Fatalf("leaf node size = %d, want %d", b.layout.leafMaxNodeSize, leafLimit)
		}
		if b.layout.branchMaxNodeSize != branchLimit {
			t.Fatalf("branch node size = %d, want %d", b.layout.branchMaxNodeSize, branchLimit)
		}
		if b.layout.appendRightMinKey != 3 {
			t.Fatalf("append right min keys = %d, want 3", b.layout.appendRightMinKey)
		}

		value := []byte("0123456789abcdef")
		for i := 0; i < 200; i++ {
			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		var maxLeaf int
		tx.Bucket([]byte("key")).forEachNode(func(n *node, _ int) {
			if !n.isLeaf {
				return
			}
			if sz := n.size(); sz > maxLeaf {
				maxLeaf = sz
			}
		})
		if maxLeaf > leafLimit {
			t.Fatalf("leaf size %d exceeds persisted limit %d", maxLeaf, leafLimit)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAppendModeCompactRemovesEmptyLeftNodes(t *testing.T) {
	const (
		nKeys     = 200
		keepKeys  = 4
		leafLimit = 256
	)

	db, err := Open(filepath.Join(t.TempDir(), "append-compact-empty.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	value := []byte("0123456789abcdef")
	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		b.SetAppendOptimized()
		b.SetLeafNodeSize(leafLimit)
		b.SetBranchNodeSize(leafLimit)
		for i := 0; i < nKeys; i++ {
			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		for i := 0; i < nKeys-keepKeys; i++ {
			if err := b.Delete([]byte(fmt.Sprintf("%08d", i))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		b := tx.Bucket([]byte("key"))
		for i := nKeys - keepKeys; i < nKeys; i++ {
			if got := b.Get([]byte(fmt.Sprintf("%08d", i))); string(got) != string(value) {
				t.Fatalf("key %08d value = %q, want %q", i, got, value)
			}
		}
		b.forEachNode(func(n *node, depth int) {
			if depth > 0 && len(n.inodes) == 0 {
				t.Fatalf("found empty non-root node at depth %d", depth)
			}
		})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLargeValuesDeleteFirstKeyThenEmptyLeaf(t *testing.T) {
	for _, tc := range []struct {
		name      string
		configure func(*Bucket)
		leafIndex func(int) int
	}{
		{
			name: "btree-fill-90-left",
			configure: func(b *Bucket) {
				b.SetMode(BucketModeBTree)
				b.SetFillPercent(0.9)
			},
			leafIndex: func(int) int { return 0 },
		},
		{
			name: "btree-fill-90-middle",
			configure: func(b *Bucket) {
				b.SetMode(BucketModeBTree)
				b.SetFillPercent(0.9)
			},
			leafIndex: func(n int) int { return n / 2 },
		},
		{
			name: "btree-fill-90-right",
			configure: func(b *Bucket) {
				b.SetMode(BucketModeBTree)
				b.SetFillPercent(0.9)
			},
			leafIndex: func(n int) int { return n - 1 },
		},
		{
			name: "append-left",
			configure: func(b *Bucket) {
				b.SetAppendOptimized()
			},
			leafIndex: func(int) int { return 0 },
		},
		{
			name: "append-middle",
			configure: func(b *Bucket) {
				b.SetAppendOptimized()
			},
			leafIndex: func(n int) int { return n / 2 },
		},
		{
			name: "append-right",
			configure: func(b *Bucket) {
				b.SetAppendOptimized()
			},
			leafIndex: func(n int) int { return n - 1 },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testLargeValuesDeleteFirstKeyThenEmptyLeaf(t, tc.configure, tc.leafIndex)
		})
	}
}

func testLargeValuesDeleteFirstKeyThenEmptyLeaf(t *testing.T, configure func(*Bucket), leafIndex func(int) int) {
	t.Helper()

	const (
		nKeys     = 80
		valueSize = 50 * 1024
		leafLimit = 1024 * 1024
	)

	db, err := Open(filepath.Join(t.TempDir(), "append-large-empty-leaf.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	value := make([]byte, valueSize)
	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		configure(b)
		b.SetLeafNodeSize(leafLimit)
		for i := 0; i < nKeys; i++ {
			if err := b.Put(largeValueKey(i), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	var deleteKeys [][]byte
	if err := db.View(func(tx *Tx) error {
		leaves := leafKeys(tx.Bucket([]byte("key")))
		if len(leaves) < 3 {
			t.Fatalf("got %d leaves, want at least 3", len(leaves))
		}
		deleteKeys = leaves[leafIndex(len(leaves))]
		if len(deleteKeys) < 2 {
			t.Fatalf("target leaf has %d keys, want at least 2", len(deleteKeys))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	deleted := make(map[string]struct{}, len(deleteKeys))
	if err := db.Update(func(tx *Tx) error {
		b := tx.Bucket([]byte("key"))
		// Delete the leaf separator first, then delete the rest of the same
		// leaf. This stresses parent.del(n.key) while n.key is stale relative
		// to the leaf's current first key.
		for _, k := range deleteKeys {
			deleted[string(k)] = struct{}{}
			if err := b.Delete(k); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		b := tx.Bucket([]byte("key"))
		for i := 0; i < nKeys; i++ {
			k := largeValueKey(i)
			got := b.Get(k)
			if _, ok := deleted[string(k)]; ok {
				if got != nil {
					t.Fatalf("deleted key %q still visible", k)
				}
				continue
			}
			if len(got) != valueSize {
				t.Fatalf("key %q value len=%d, want %d", k, len(got), valueSize)
			}
		}
		b.forEachNode(func(n *node, depth int) {
			if depth > 0 && len(n.inodes) == 0 {
				t.Fatalf("found empty non-root node at depth %d", depth)
			}
		})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestAppendModeIncrementalLeavesBounded verifies the intended use case
// (small appends spread across many txns, like etcd UnsafeSeqPut): every
// committed leaf stays under the configured node-size limit, and the tree still
// passes Tx.Check.
func TestAppendModeIncrementalLeavesBounded(t *testing.T) {
	const (
		nKeys       = 400
		leafLimit   = 256
		branchLimit = 256
	)
	db, err := Open(filepath.Join(t.TempDir(), "append-incr.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		_, err := tx.CreateBucket([]byte("key"))
		return err
	}); err != nil {
		t.Fatal(err)
	}

	value := []byte("0123456789abcdef")
	for i := 0; i < nKeys; i++ {
		if err := db.Update(func(tx *Tx) error {
			b := tx.Bucket([]byte("key"))
			b.SetAppendOptimized()
			b.SetLeafNodeSize(leafLimit)
			b.SetBranchNodeSize(branchLimit)
			return b.Put([]byte(fmt.Sprintf("%08d", i)), value)
		}); err != nil {
			t.Fatal(err)
		}
	}

	if err := db.View(func(tx *Tx) error {
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		var leaves, maxLeaf int
		tx.Bucket([]byte("key")).forEachNode(func(n *node, _ int) {
			if !n.isLeaf {
				return
			}
			leaves++
			if sz := n.size(); sz > maxLeaf {
				maxLeaf = sz
			}
		})
		// Each leaf must respect the configured size limit.
		if maxLeaf > leafLimit {
			t.Fatalf("leaf size %d exceeds limit %d (leaves=%d)",
				maxLeaf, leafLimit, leaves)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// TestBTreeModeLeavesBounded is a regression guard: the default BucketModeBTree
// path still respects explicit node-size limits under heavy splits.
func TestBTreeModeLeavesBounded(t *testing.T) {
	const leafLimit = 256

	db, err := Open(filepath.Join(t.TempDir(), "btree.db"), 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *Tx) error {
		b, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		// Explicitly default mode + small node size to force many splits.
		b.SetMode(BucketModeBTree)
		b.SetLeafNodeSize(leafLimit)
		b.SetBranchNodeSize(256)
		value := []byte("0123456789abcdef")
		for i := 0; i < 200; i++ {
			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), value); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	if err := db.View(func(tx *Tx) error {
		for err := range tx.Check() {
			t.Fatalf("check: %v", err)
		}
		var maxLeaf int
		tx.Bucket([]byte("key")).forEachNode(func(n *node, _ int) {
			if !n.isLeaf {
				return
			}
			if sz := n.size(); sz > maxLeaf {
				maxLeaf = sz
			}
		})
		if maxLeaf > leafLimit {
			t.Fatalf("leaf size %d exceeds limit %d", maxLeaf, leafLimit)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

// func TestNodeBackedBucketSplitsAndKeepsKeys(t *testing.T) {
// 	db := mustOpenMem(t)
// 	defer db.Close()

// 	const count = 5000
// 	value := make([]byte, 256)
// 	mustOk(t, db.Update(func(tx *bolt.Tx) error {
// 		b, err := tx.CreateBucket([]byte("split"))
// 		if err != nil {
// 			return err
// 		}
// 		for i := 0; i < count; i++ {
// 			if err := b.Put([]byte(fmt.Sprintf("%08d", i)), value); err != nil {
// 				return err
// 			}
// 		}
// 		return nil
// 	}))

// 	mustOk(t, db.View(func(tx *bolt.Tx) error {
// 		b := tx.Bucket([]byte("split"))
// 		for i := 0; i < count; i++ {
// 			if got := b.Get([]byte(fmt.Sprintf("%08d", i))); len(got) != len(value) {
// 				t.Fatalf("key %08d value len=%d want=%d", i, len(got), len(value))
// 			}
// 		}
// 		return nil
// 	}))
// }

// func TestNodeBackedBucketAllowsOversizeLargeValues(t *testing.T) {
// 	db := mustOpenMem(t)
// 	defer db.Close()

// 	value := make([]byte, 128*1024)
// 	mustOk(t, db.Update(func(tx *bolt.Tx) error {
// 		b, err := tx.CreateBucket([]byte("large"))
// 		if err != nil {
// 			return err
// 		}
// 		for i := 0; i < 3; i++ {
// 			if err := b.Put([]byte(fmt.Sprintf("k%d", i)), value); err != nil {
// 				return err
// 			}
// 		}
// 		return nil
// 	}))

// 	mustOk(t, db.View(func(tx *bolt.Tx) error {
// 		b := tx.Bucket([]byte("large"))
// 		for i := 0; i < 3; i++ {
// 			if got := b.Get([]byte(fmt.Sprintf("k%d", i))); len(got) != len(value) {
// 				t.Fatalf("k%d value len=%d want=%d", i, len(got), len(value))
// 			}
// 		}
// 		return nil
// 	}))
// }

func leafKeys(b *Bucket) [][][]byte {
	var leaves [][][]byte
	b.forEachNode(func(n *node, _ int) {
		if !n.isLeaf {
			return
		}
		keys := make([][]byte, len(n.inodes))
		for i := range n.inodes {
			keys[i] = cloneBytes(n.inodes[i].key)
		}
		leaves = append(leaves, keys)
	})
	return leaves
}

func largeValueKey(i int) []byte {
	return []byte(fmt.Sprintf("%08d", i))
}
