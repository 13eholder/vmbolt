package vmbolt

import (
	"bytes"

	"github.com/13eholder/vmbolt/errors"
)

const (
	// MaxKeySize is the maximum length of a key, in bytes.
	MaxKeySize = 32768

	// MaxValueSize is the maximum length of a value, in bytes.
	MaxValueSize = (1 << 31) - 2
)

const (
	minFillPercent = 0.1
	maxFillPercent = 1.0
)

// DefaultFillPercent is the percentage that split nodes are filled.
const DefaultFillPercent = 0.5

// BucketMode controls the split/rebalance policy used by a bucket.
type BucketMode uint8

const (
	// BucketModeBTree uses the general-purpose B+tree split/rebalance policy.
	BucketModeBTree BucketMode = iota
	// BucketModeAppend optimizes for monotonically increasing keys. Splits keep
	// the left node full and leave a small right node for future appends.
	BucketModeAppend
)

type bucketLayout struct {
	mode              BucketMode
	fillPercent       float64
	leafMaxNodeSize   int
	branchMaxNodeSize int
	appendRightMinKey int
}

func defaultBucketLayout() bucketLayout {
	return bucketLayout{
		mode:              BucketModeBTree,
		fillPercent:       DefaultFillPercent,
		leafMaxNodeSize:   defaultLeafMaxNodeSizeBytes,
		branchMaxNodeSize: defaultBranchMaxNodeSizeBytes,
		appendRightMinKey: 1,
	}
}

// Bucket is a tx-local handle to one top-level B+tree. A Bucket is never shared
// across transactions.
type Bucket struct {
	tx   *Tx
	name string

	rootNode *node          // materialized mutable root (nil until first write)
	dirty    map[*node]bool // set of nodes copied/created in this tx (write tx only)

	layout      bucketLayout
	layoutDirty bool
}

// newBucket creates a tx-local Bucket bound to a top-level bucket name. The
// committed state is resolved on demand from the tx's pinned dbState.
func newBucket(tx *Tx, name string) *Bucket {
	layout := defaultBucketLayout()
	if tx != nil && tx.base != nil {
		if st := tx.base.buckets[name]; st != nil {
			layout = st.layout
			layout = normalizeBucketLayout(layout)
		}
	}
	b := &Bucket{
		tx:     tx,
		name:   name,
		layout: layout,
	}
	if tx.writable {
		b.dirty = make(map[*node]bool)
	}
	return b
}

// baseState returns the committed bucketState this bucket was opened against, or nil.
func (b *Bucket) baseState() *bucketState {
	if b.tx == nil || b.tx.base == nil {
		return nil
	}
	return b.tx.base.buckets[b.name]
}

// rootView returns the root node for read access: the materialized mutable root
// if this write tx has one (read-your-own-writes), otherwise the published root.
func (b *Bucket) rootView() *node {
	if b.rootNode != nil {
		return b.rootNode
	}
	if bs := b.baseState(); bs != nil {
		return bs.root
	}
	return nil
}

// writableRoot returns the root node for write access, materializing (COW) the
// published root on first write.
func (b *Bucket) writableRoot() *node {
	if b.rootNode != nil {
		return b.rootNode
	}
	b.tx.treeDirty = true
	var root *node
	if bs := b.baseState(); bs != nil && bs.root != nil {
		root = b.copyNode(bs.root)
	} else {
		root = &node{bucket: b, isLeaf: true}
	}
	b.dirty[root] = true
	b.rootNode = root
	return root
}

// copyNode returns a mutable shallow copy of a published (immutable) node: the
// inode slice is copied (so entries can be rebound) but child pointers still
// reference the original children, which are materialized lazily on write.
func (b *Bucket) copyNode(orig *node) *node {
	return &node{
		bucket:      b,
		isLeaf:      orig.isLeaf,
		key:         orig.key,
		inodes:      append([]inode(nil), orig.inodes...),
		subtreeSize: orig.subtreeSize,
	}
}

// childForWrite returns the child of parent at idx for write access, COW-ing
// the child into this tx on first touch and relinking the parent's inode at it.
func (b *Bucket) childForWrite(parent *node, idx int) *node {
	child := parent.inodes[idx].child
	if b.dirty[child] {
		return child // already copied in this tx
	}
	c := b.copyNode(child)
	c.parent = parent
	b.dirty[c] = true
	parent.inodes[idx].child = c
	return c
}

// Tx returns the tx of the bucket.
func (b *Bucket) Tx() *Tx {
	return b.tx
}

// Name returns the bucket's name.
func (b *Bucket) Name() string {
	return b.name
}

// Writable returns whether the bucket is writable.
func (b *Bucket) Writable() bool {
	return b.tx.writable
}

// SetFillPercent sets the target fill percentage used when splitting BTree
// nodes. Values outside the supported range are clamped.
func (b *Bucket) SetFillPercent(fillPercent float64) {
	b.layout.fillPercent = clampFillPercent(fillPercent)
	b.layoutDirty = true
}

// FillPercent returns the target fill percentage used when splitting BTree
// nodes.
func (b *Bucket) FillPercent() float64 {
	return b.layout.fillPercent
}

// SetMode sets the bucket's split/rebalance policy. On writable transactions
// the setting is committed as bucket metadata and reused by later transactions.
func (b *Bucket) SetMode(mode BucketMode) {
	switch mode {
	case BucketModeBTree, BucketModeAppend:
		b.layout.mode = mode
	default:
		b.layout.mode = BucketModeBTree
	}
	b.layoutDirty = true
}

// SetLeafNodeSize sets the leaf-node split threshold for this bucket.
// Non-positive values keep the existing threshold. On writable transactions the
// setting is committed as bucket metadata and reused by later transactions.
func (b *Bucket) SetLeafNodeSize(maxBytes int) {
	if maxBytes > 0 {
		b.layout.leafMaxNodeSize = normalizeNodeSize(maxBytes)
		b.layoutDirty = true
	}
}

// SetBranchNodeSize sets the branch-node split threshold for this bucket.
// Non-positive values keep the existing threshold. On writable transactions the
// setting is committed as bucket metadata and reused by later transactions.
func (b *Bucket) SetBranchNodeSize(maxBytes int) {
	if maxBytes > 0 {
		b.layout.branchMaxNodeSize = normalizeNodeSize(maxBytes)
		b.layoutDirty = true
	}
}

// SetAppendRightMinKeys sets the minimum number of entries kept in the right
// node after an append split. Values below one are clamped to one. On writable
// transactions the setting is committed as bucket metadata and reused by later
// transactions.
func (b *Bucket) SetAppendRightMinKeys(minKeys int) {
	if minKeys < 1 {
		minKeys = 1
	}
	b.layout.appendRightMinKey = minKeys
	b.layoutDirty = true
}

// SetAppendOptimized enables append-oriented splitting for monotonically
// increasing keys.
func (b *Bucket) SetAppendOptimized() {
	b.SetMode(BucketModeAppend)
	b.SetFillPercent(1.0)
}

func (b *Bucket) AssertAppendOptimized() {
	// return b.layout.mode == BucketModeAppend && b.layout.fillPercent == 1.0
	Assert(b.layout.mode == BucketModeAppend && b.layout.fillPercent == 1.0, "bucket is not append-optimized")
}

func clampFillPercent(fillPercent float64) float64 {
	if fillPercent < minFillPercent {
		return minFillPercent
	}
	if fillPercent > maxFillPercent {
		return maxFillPercent
	}
	return fillPercent
}

func normalizeBucketLayout(layout bucketLayout) bucketLayout {
	// switch layout.mode {
	// case BucketModeBTree, BucketModeAppend:
	// default:
	// 	layout.mode = BucketModeBTree
	// }
	// if layout.fillPercent == 0 {
	// 	layout.fillPercent = DefaultFillPercent
	// } else {
	// 	layout.fillPercent = clampFillPercent(layout.fillPercent)
	// }
	// if layout.leafMaxNodeSize <= 0 {
	// 	layout.leafMaxNodeSize = defaultLeafMaxNodeSizeBytes
	// } else {
	// 	layout.leafMaxNodeSize = normalizeNodeSize(layout.leafMaxNodeSize)
	// }
	// if layout.branchMaxNodeSize <= 0 {
	// 	layout.branchMaxNodeSize = defaultBranchMaxNodeSizeBytes
	// } else {
	// 	layout.branchMaxNodeSize = normalizeNodeSize(layout.branchMaxNodeSize)
	// }
	// if layout.appendRightMinKey < 1 {
	// 	layout.appendRightMinKey = 1
	// }
	return layout
}

func normalizeNodeSize(sz int) int {
	minSize := nodeHeaderOverheadBytes + minKeysPerNode*nodeInodeOverheadBytes
	if sz < minSize {
		return minSize
	}
	return sz
}

// Cursor creates a cursor associated with the bucket.
func (b *Bucket) Cursor() *Cursor {
	b.tx.stats.IncCursorCount(1)
	return &Cursor{
		bucket: b,
		stack:  make([]elemRef, 0, 8),
	}
}

// Get retrieves the value for a key in the bucket.
func (b *Bucket) Get(key []byte) []byte {
	k, v, _ := b.Cursor().seek(key)
	if !bytes.Equal(key, k) {
		return nil
	}
	return v
}

// Put sets the value for a key in the bucket.
func (b *Bucket) Put(key []byte, value []byte) (err error) {
	if b.tx.db == nil {
		return errors.ErrTxClosed
	} else if !b.Writable() {
		return errors.ErrTxNotWritable
	} else if len(key) == 0 {
		return errors.ErrKeyRequired
	} else if len(key) > MaxKeySize {
		return errors.ErrKeyTooLarge
	} else if int64(len(value)) > MaxValueSize {
		return errors.ErrValueTooLarge
	}

	newKey := cloneBytes(key)
	newValue := cloneBytes(value)
	b.tx.stats.IncWrite(1)
	b.tx.stats.IncWriteBytes(int64(len(newKey) + len(value)))

	c := b.Cursor()
	c.seek(newKey)
	c.node().put(newKey, newKey, newValue, nil, 0)

	return nil
}

// Delete removes a key from the bucket.
func (b *Bucket) Delete(key []byte) (err error) {
	if b.tx.db == nil {
		return errors.ErrTxClosed
	} else if !b.Writable() {
		return errors.ErrTxNotWritable
	}

	c := b.Cursor()
	k, _, _ := c.seek(key)
	if !bytes.Equal(key, k) {
		return nil
	}

	b.tx.stats.IncWrite(1)
	c.node().del(key)
	return nil
}

// ForEach executes a function for each key/value pair in a bucket.
func (b *Bucket) ForEach(fn func(k, v []byte) error) error {
	if b.tx.db == nil {
		return errors.ErrTxClosed
	}
	c := b.Cursor()
	for k, v := c.First(); k != nil; k, v = c.Next() {
		if err := fn(k, v); err != nil {
			return err
		}
	}
	return nil
}

// Inspect returns the structure of the bucket.
func (b *Bucket) Inspect() BucketStructure {
	return b.recursivelyInspect([]byte(b.name))
}

func (b *Bucket) recursivelyInspect(name []byte) BucketStructure {
	bs := BucketStructure{Name: string(name)}
	c := b.Cursor()
	for k, _, _ := c.first(); k != nil; k, _, _ = c.next() {
		bs.KeyN++
	}
	return bs
}

// Stats returns stats on a bucket.
func (b *Bucket) Stats() BucketStats {
	var s BucketStats
	b.forEachNode(func(n *node, depth int) {
		if n.isLeaf {
			s.KeyN += len(n.inodes)
			used := uintptr(nodeHeaderOverheadBytes)
			for i := range n.inodes {
				used += uintptr(nodeInodeOverheadBytes) + uintptr(len(n.inodes[i].key)) + uintptr(len(n.inodes[i].value))
			}
			s.LeafInuse += int(used)
		} else {
			used := uintptr(nodeHeaderOverheadBytes)
			for i := range n.inodes {
				used += uintptr(nodeInodeOverheadBytes) + uintptr(len(n.inodes[i].key))
			}
			s.BranchInuse += int(used)
		}
		if depth+1 > s.Depth {
			s.Depth = depth + 1
		}
	})
	return s
}

// forEachNode iterates over every node in a bucket's current view.
func (b *Bucket) forEachNode(fn func(*node, int)) {
	root := b.rootView()
	if root == nil {
		return
	}
	b.forEachNodeDFS(root, 0, fn)
}

func (b *Bucket) forEachNodeDFS(n *node, depth int, fn func(*node, int)) {
	fn(n, depth)
	if !n.isLeaf {
		for i := range n.inodes {
			b.forEachNodeDFS(n.inodes[i].child, depth+1, fn)
		}
	}
}

// spill finalizes the bucket's dirty tree (split + wire parent pointers).
func (b *Bucket) spill() error {
	if b.rootNode == nil {
		return nil
	}
	if err := b.rootNode.finalize(); err != nil {
		return err
	}
	b.rootNode = b.rootNode.root()
	b.refreshDirtySubtreeSize(b.rootNode)
	return nil
}

// refreshDirtySubtreeSize refreshes cached sizes for the materialized part of
// the tree while reusing totals from unchanged published subtrees.
func (b *Bucket) refreshDirtySubtreeSize(n *node) int64 {
	sz := int64(n.size())
	if !n.isLeaf {
		for i := range n.inodes {
			child := n.inodes[i].child
			if b.dirty[child] {
				sz += b.refreshDirtySubtreeSize(child)
			} else {
				sz += child.subtreeSize
			}
		}
	}
	n.subtreeSize = sz
	return sz
}

// rebalance rebalances every node touched in this tx.
func (b *Bucket) rebalance() {
	for n := range b.dirty {
		n.rebalance()
	}
}

// publishRoot assembles the immutable bucketState to publish for this bucket.
// If the bucket was not written, the existing state is reused; otherwise the
// materialized root (now immutable by convention) is published. Publishing is
// O(1): a new root pointer, with unchanged subtrees shared by pointer.
func (b *Bucket) publishRoot() *bucketState {
	if b.rootNode == nil && !b.layoutDirty {
		return b.baseState()
	}
	root := b.rootNode
	size := int64(0)
	if root == nil {
		if bs := b.baseState(); bs != nil {
			root = bs.root
			size = bs.size
		}
	} else {
		size = root.subtreeSize
		b.detachPublishedNodes()
	}
	return &bucketState{
		root:   root,
		layout: normalizeBucketLayout(b.layout),
		size:   size,
	}
}

// detachPublishedNodes removes tx-local back references from nodes that are
// about to become part of the immutable published tree. The tree links are the
// inode child pointers; bucket/parent are only needed while building a write tx.
func (b *Bucket) detachPublishedNodes() {
	for n := range b.dirty {
		n.bucket = nil
		n.parent = nil
	}
	b.rootNode = nil
	b.dirty = nil
}

// size returns the logical payload size of the bucket's tx view in bytes.
func (b *Bucket) size() int64 {
	root := b.rootView()
	if root == nil {
		return 0
	}
	var sz int64
	var walk func(n *node)
	walk = func(n *node) {
		sz += int64(n.size())
		if !n.isLeaf {
			for i := range n.inodes {
				walk(n.inodes[i].child)
			}
		}
	}
	walk(root)
	return sz
}

// BucketStats records statistics about resources used by a bucket.
type BucketStats struct {
	// Tree statistics.
	KeyN  int // number of keys/value pairs
	Depth int // number of levels in B+tree

	// Page size utilization.
	BranchInuse int // bytes actually used for branch data
	LeafInuse   int // bytes actually used for leaf data
}

func (s *BucketStats) Add(other BucketStats) {
	s.KeyN += other.KeyN
	if s.Depth < other.Depth {
		s.Depth = other.Depth
	}
	s.BranchInuse += other.BranchInuse
	s.LeafInuse += other.LeafInuse
}

// BucketStructure records the structure of a bucket.
type BucketStructure struct {
	Name     string            `json:"name"`
	KeyN     int               `json:"keyN"`
	Children []BucketStructure `json:"buckets,omitempty"`
}

// cloneBytes returns a copy of a given slice.
func cloneBytes(v []byte) []byte {
	var clone = make([]byte, len(v))
	copy(clone, v)
	return clone
}
