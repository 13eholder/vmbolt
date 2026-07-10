package vmbolt

import (
	"bytes"
	"fmt"
	"sort"
)

const (
	defaultLeafMaxNodeSizeBytes   = 1024 * 1024
	defaultBranchMaxNodeSizeBytes = 16 * 1024
	defaultMinNodeMergeBytes      = defaultLeafMaxNodeSizeBytes / 4
	nodeHeaderOverheadBytes       = 32
	nodeInodeOverheadBytes        = 24
	minKeysPerNode                = 2
)

func inodeSize(in inode) int {
	return nodeInodeOverheadBytes + len(in.key) + len(in.value)
}

// inode is one entry in a B+tree node.
// Leaf nodes use key/value (child == nil); branch nodes use key/child
// (value == nil, child != nil). The child pointer makes the published tree a
// self-referential, structurally-shared persistent B+tree: a write copies only
// the root-to-leaf path it touches, and unchanged subtrees are shared by
// pointer across generations.
type inode struct {
	flags uint32
	key   []byte
	value []byte // leaf only
	child *node  // branch only
}

// node is the unified B+tree node. A node is mutable while a write transaction
// builds it and immutable by convention once published in a bucketState (i.e.
// reachable from a published root with the transaction done).
type node struct {
	bucket      *Bucket
	isLeaf      bool
	unbalanced  bool
	spilled     bool
	deleted     bool
	key         []byte
	parent      *node
	inodes      []inode
	appendHint  bool
	subtreeSize int64
}

// root returns the top-level node this node is attached to.
func (n *node) root() *node {
	if n.parent == nil {
		return n
	}
	return n.parent.root()
}

// minKeys returns the minimum number of inodes this node should have.
func (n *node) minKeys() int {
	if n.isLeaf {
		return 1
	}
	return 2
}

// size returns the serialized size of the node (used for split threshold).
func (n *node) size() int {
	sz := nodeHeaderOverheadBytes
	for i := 0; i < len(n.inodes); i++ {
		sz += inodeSize(n.inodes[i])
	}
	return sz
}

// sizeLessThan returns true if the node is less than a given size.
func (n *node) sizeLessThan(v int) bool {
	sz := nodeHeaderOverheadBytes
	for i := 0; i < len(n.inodes); i++ {
		sz += inodeSize(n.inodes[i])
		if sz >= v {
			return false
		}
	}
	return true
}

func (n *node) maxNodeSize() int {
	if n.isLeaf {
		return n.bucket.layout.leafMaxNodeSize
	}
	return n.bucket.layout.branchMaxNodeSize
}

// childAt returns the child node at a given index, materializing (COW) the
// child into this write transaction if it is still a published (immutable) node.
func (n *node) childAt(index int) *node {
	if n.isLeaf {
		panic(fmt.Sprintf("invalid childAt(%d) on a leaf node", index))
	}
	return n.bucket.childForWrite(n, index)
}

// childIndex returns the index for child in the parent. Dirty children can have
// a stale separator key until finalize refreshes the parent entry, so prefer
// pointer identity over key-based lookup.
func (n *node) childIndex(child *node) int {
	for i := range n.inodes {
		if n.inodes[i].child == child {
			return i
		}
	}
	panic("childIndex: child not found in parent")
}

// numChildren returns the number of children.
func (n *node) numChildren() int {
	return len(n.inodes)
}

// nextSibling returns the next node with the same parent.
func (n *node) nextSibling() *node {
	if n.parent == nil {
		return nil
	}
	index := n.parent.childIndex(n)
	if index >= n.parent.numChildren()-1 {
		return nil
	}
	return n.parent.childAt(index + 1)
}

// prevSibling returns the previous node with the same parent.
func (n *node) prevSibling() *node {
	if n.parent == nil {
		return nil
	}
	index := n.parent.childIndex(n)
	if index == 0 {
		return nil
	}
	return n.parent.childAt(index - 1)
}

// put inserts a key/value (leaf) or key/child (branch).
func (n *node) put(oldKey, newKey, value []byte, child *node, flags uint32) {
	if len(oldKey) <= 0 {
		panic("put: zero-length old key")
	} else if len(newKey) <= 0 {
		panic("put: zero-length new key")
	}

	// Find insertion index.
	oldLen := len(n.inodes)
	index := sort.Search(len(n.inodes), func(i int) bool { return bytes.Compare(n.inodes[i].key, oldKey) != -1 })

	// Add capacity and shift nodes if we don't have an exact match and need to insert.
	exact := len(n.inodes) > 0 && index < len(n.inodes) && bytes.Equal(n.inodes[index].key, oldKey)
	if !exact {
		n.inodes = append(n.inodes, inode{})
		copy(n.inodes[index+1:], n.inodes[index:])
	}
	n.appendHint = !exact && index == oldLen

	inode := &n.inodes[index]
	inode.flags = flags
	inode.key = newKey
	inode.value = value
	inode.child = child
}

// del removes a key from the node.
func (n *node) del(key []byte) {
	// Find index of key.
	index := sort.Search(len(n.inodes), func(i int) bool { return bytes.Compare(n.inodes[i].key, key) != -1 })

	// Exit if the key isn't found.
	if index >= len(n.inodes) || !bytes.Equal(n.inodes[index].key, key) {
		return
	}

	// Delete inode from the node and clear the tail slot so removed keys,
	// values, or children do not remain reachable through the backing array.
	copy(n.inodes[index:], n.inodes[index+1:])
	n.inodes[len(n.inodes)-1] = inode{}
	n.inodes = n.inodes[:len(n.inodes)-1]

	// Mark the node as needing rebalancing.
	n.unbalanced = true
}

// delChild removes a child entry from a branch node by pointer identity.
func (n *node) delChild(child *node) {
	for i := range n.inodes {
		if n.inodes[i].child != child {
			continue
		}
		copy(n.inodes[i:], n.inodes[i+1:])
		n.inodes[len(n.inodes)-1] = inode{}
		n.inodes = n.inodes[:len(n.inodes)-1]
		n.unbalanced = true
		return
	}
}

// split breaks up a node into multiple smaller nodes, if appropriate.
// This should only be called from the spill() function.
func (n *node) split(sz int) []*node {
	var nodes []*node

	node := n
	for {
		// Split node into two.
		a, b := node.splitTwo(sz)
		nodes = append(nodes, a)

		// If we can't split then exit the loop.
		if b == nil {
			break
		}

		// Set node to b so it gets split on the next iteration.
		node = b
	}

	return nodes
}

// splitTwo breaks up a node into two smaller nodes, if appropriate.
// This should only be called from the split() function.
func (n *node) splitTwo(sz int) (*node, *node) {
	// Ignore the split if the node doesn't have enough keys for two valid
	// nodes or if the node can fit in a single node.
	minKeys := n.minKeys()
	if len(n.inodes) <= (minKeys*2) || n.sizeLessThan(sz) {
		return n, nil
	}

	splitIndex := n.splitIndex(sz)

	// Split node into two separate nodes.
	// If there's no parent then we'll need to create one.
	if n.parent == nil {
		n.parent = &node{bucket: n.bucket}
		n.bucket.dirty[n.parent] = true
	}

	// Create a new node and add it to the parent.
	next := &node{bucket: n.bucket, isLeaf: n.isLeaf, parent: n.parent}
	n.bucket.dirty[next] = true

	// Split inodes across two independent slices. Keeping the old backing array
	// would retain references to large values from the other half of the split.
	leftInodes := append([]inode(nil), n.inodes[:splitIndex]...)
	rightInodes := append([]inode(nil), n.inodes[splitIndex:]...)
	for i := range n.inodes {
		n.inodes[i] = inode{}
	}
	n.inodes = leftInodes
	next.inodes = rightInodes
	if !n.isLeaf {
		n.reparentDirtyChildren(n)
		next.reparentDirtyChildren(next)
	}
	// Update the statistics.
	n.bucket.tx.stats.IncSplit(1)

	return n, next
}

// splitIndex finds the position where a node will fill a given threshold.
// It returns the index as well as the size of the first node.
// This is only be called from split().
func (n *node) splitIndex(maxNodeSize int) int {
	if n.bucket.layout.mode == BucketModeAppend && n.appendHint {
		return n.appendSplitIndex(maxNodeSize)
	}

	threshold := int(float64(maxNodeSize) * n.bucket.layout.fillPercent)
	index := 0
	sz := nodeHeaderOverheadBytes

	// Loop until we only have the minimum number of keys required for the second node.
	minKeys := n.minKeys()
	for i := 0; i < len(n.inodes)-minKeys; i++ {
		index = i
		inode := n.inodes[i]
		elsize := inodeSize(inode)

		// If we have at least the minimum number of keys and adding another
		// node would put us over the threshold then exit and return.
		if index >= minKeys && sz+elsize > threshold {
			break
		}

		// Add the element size to the total size.
		sz += elsize
	}

	return index
}

func (n *node) appendSplitIndex(maxNodeSize int) int {
	rightMin := max(n.bucket.layout.appendRightMinKey, 1)

	minKeys := n.minKeys()
	rightCount := max(rightMin, minKeys)
	rightCount = min(rightCount, len(n.inodes)-minKeys)

	limit := len(n.inodes) - rightCount
	threshold := int(float64(maxNodeSize) * n.bucket.layout.fillPercent)
	index := minKeys
	sz := nodeHeaderOverheadBytes
	for i := 0; i < limit; i++ {
		elsize := inodeSize(n.inodes[i])
		if i >= minKeys && sz+elsize > threshold {
			break
		}
		sz += elsize
		index = i + 1
	}
	if index < minKeys {
		return minKeys
	}
	if index > limit {
		return limit
	}
	return index
}

func (n *node) reparentDirtyChildren(parent *node) {
	for i := range n.inodes {
		child := n.inodes[i].child
		if child != nil && n.bucket.dirty[child] {
			child.parent = parent
		}
	}
}

// finalize spills the subtree under n: it recursively finalizes copied children,
// splits oversize nodes, and wires parent inodes to point at the finalized
// children. There are no node ids to assign; parent/child linkage is by pointer.
func (n *node) finalize() error {
	var tx = n.bucket.tx
	if n.spilled {
		return nil
	}

	// Spill copied children first (descend via inodes.child for nodes that this
	// tx has materialized). Published (shared) children need no work.
	children := make([]*node, 0, len(n.inodes))
	for i := range n.inodes {
		c := n.inodes[i].child
		if c != nil && n.bucket.dirty[c] {
			children = append(children, c)
		}
	}
	for _, c := range children {
		if err := c.finalize(); err != nil {
			return err
		}
	}

	// Split nodes into appropriate sizes. The first node will always be n.
	var nodes = n.split(n.maxNodeSize())
	for _, node := range nodes {
		node.spilled = true

		// Update the parent entry to point at the finalized child.
		if node.parent != nil {
			var key = node.key
			if len(key) == 0 {
				Assert(len(node.inodes) != 0, "finalize: node has no inodes")
				key = node.inodes[0].key
			}
			Assert(len(key) != 0, fmt.Sprintf("finalize: zero-length key, inodes=%d, isLeaf=%v", len(node.inodes), node.isLeaf))

			node.parent.put(key, node.inodes[0].key, nil, node, 0)
			node.key = node.inodes[0].key
			Assert(len(node.key) > 0, "finalize: zero-length node key")
		}

		// Update the statistics.
		tx.stats.IncSpill(1)
	}

	// If the root node split and created a new root then finalize that as well.
	if n.parent != nil && !n.parent.spilled {
		return n.parent.finalize()
	}

	return nil
}

// rebalance attempts to combine the node with sibling nodes if the node fill
// size is below a threshold or if there are not enough keys.
func (n *node) rebalance() {
	if n.deleted {
		return
	}
	if !n.unbalanced {
		return
	}
	n.unbalanced = false

	// Update statistics.
	n.bucket.tx.stats.IncRebalance(1)

	// Root node has special handling.
	if n.parent == nil {
		n.collapseRoot()
		return
	}

	// Empty nodes must always be removed, even in append mode. Append mode only
	// skips low-fill sibling merge; it cannot keep empty children reachable.
	if n.numChildren() == 0 {
		parent := n.parent
		parent.delChild(n)
		n.deleted = true
		n.parent = nil
		n.unbalanced = false
		parent.rebalance()
		return
	}

	if n.bucket.layout.mode == BucketModeAppend {
		return
	}

	// Ignore if node is above threshold (25% when FillPercent is set to DefaultFillPercent) and has enough keys.
	var threshold = defaultMinNodeMergeBytes
	if n.size() > threshold && len(n.inodes) > n.minKeys() {
		return
	}

	Assert(n.parent.numChildren() > 1, "parent must have at least 2 children")

	// Merge with right sibling if idx == 0, otherwise left sibling.
	var leftNode, rightNode *node
	var useNextSibling = n.parent.childIndex(n) == 0
	if useNextSibling {
		leftNode = n
		rightNode = n.nextSibling()
	} else {
		leftNode = n.prevSibling()
		rightNode = n
	}

	// If both nodes are too small then merge them.
	// Reparent all child nodes being moved from right to left.
	for _, inode := range rightNode.inodes {
		if inode.child != nil && rightNode.bucket.dirty[inode.child] {
			inode.child.parent = leftNode
		}
	}

	// Copy over inodes from right node to left node and remove right node.
	leftNode.inodes = append(leftNode.inodes, rightNode.inodes...)
	parent := n.parent
	parent.delChild(rightNode)
	rightNode.deleted = true
	rightNode.parent = nil
	rightNode.unbalanced = false
	parent.rebalance()
}

func (n *node) collapseRoot() {
	if n.isLeaf {
		return
	}
	if len(n.inodes) == 0 {
		n.isLeaf = true
		return
	}
	if len(n.inodes) != 1 {
		return
	}

	child := n.childAt(0)
	n.isLeaf = child.isLeaf
	n.inodes = child.inodes[:]
	for _, inode := range n.inodes {
		if inode.child != nil && n.bucket.dirty[inode.child] {
			inode.child.parent = n
		}
	}
	child.parent = nil
}

// // dump writes the node subtree to STDERR for debugging purposes.
// func (n *node) dump() {
// 	n.dumpTo(os.Stderr)
// }

// func (n *node) dumpTo(w io.Writer) {
// 	n.dumpAt(w, 0, make(map[*node]bool))
// }

// func (n *node) dumpAt(w io.Writer, depth int, seen map[*node]bool) {
// 	indent := bytes.Repeat([]byte("  "), depth)
// 	if n == nil {
// 		fmt.Fprintf(w, "%s<nil>\n", indent)
// 		return
// 	}

// 	typ := "branch"
// 	if n.isLeaf {
// 		typ = "leaf"
// 	}

// 	fmt.Fprintf(w, "%snode=%p type=%s count=%d size=%d key=%s parent=%p bucket=%p dirty=%t spilled=%t unbalanced=%t\n",
// 		indent, n, typ, len(n.inodes), n.size(), dumpBytes(n.key), n.parent, n.bucket, n.bucket != nil && n.bucket.dirty[n], n.spilled, n.unbalanced)

// 	if seen[n] {
// 		fmt.Fprintf(w, "%s  <already seen>\n", indent)
// 		return
// 	}
// 	seen[n] = true

// 	for i := range n.inodes {
// 		in := &n.inodes[i]
// 		if n.isLeaf {
// 			fmt.Fprintf(w, "%s  [%d] leaf key=%s value=%s valueLen=%d flags=%d\n",
// 				indent, i, dumpBytes(in.key), dumpBytes(in.value), len(in.value), in.flags)
// 		} else {
// 			fmt.Fprintf(w, "%s  [%d] branch key=%s child=%p flags=%d\n",
// 				indent, i, dumpBytes(in.key), in.child, in.flags)
// 			if in.child != nil {
// 				in.child.dumpAt(w, depth+1, seen)
// 			}
// 		}
// 	}
// }

// func dumpBytes(v []byte) string {
// 	const max = 16
// 	if len(v) == 0 {
// 		return `""`
// 	}
// 	if len(v) <= max {
// 		return fmt.Sprintf("%q", v)
// 	}
// 	return fmt.Sprintf("%q...(%d bytes)", v[:max], len(v))
// }
