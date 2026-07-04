package vmbolt

import (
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
