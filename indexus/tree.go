package indexus

import "sync"

type tree[N any] struct {
	children [2]*tree[N]
	node     N
}

func trieBit(idx int, value []byte) byte { return value[idx/8] >> (7 - idx%8) & 1 }

func (t *tree[N]) Insert(idx int, id []byte, node N) {
	if idx/8 == len(id) {
		t.node = node
		return
	}
	bit := trieBit(idx, id)
	if t.children[bit] == nil {
		t.children[bit] = &tree[N]{}
	}
	t.children[bit].Insert(idx+1, id, node)
}

func (t *tree[N]) Traverse(idx int, value []byte, process func(int, []byte, N)) {
	// Mutate/restore the path buffer in place. Callbacks must not retain it.
	if child := t.children[0]; child != nil {
		child.Traverse(idx+1, value, process)
	}
	if child := t.children[1]; child != nil {
		bit := byte(1 << (7 - uint(idx%8)))
		value[idx/8] |= bit
		child.Traverse(idx+1, value, process)
		value[idx/8] &^= bit
	}
	if idx > 0 && t.children[0] == nil && t.children[1] == nil {
		process(idx, value, t.node)
	}
}

func (t *tree[N]) Range(idx int, owner, candidate, value []byte, process func(int, []byte, N)) {
	if idx/8 == len(owner) {
		return
	}
	own, target := trieBit(idx, owner), trieBit(idx, candidate)
	for side, child := range t.children {
		if child == nil || (own != target && byte(side) != target) {
			continue
		}
		mask := byte(side) << (7 - uint(idx%8))
		if mask != 0 {
			value[idx/8] |= mask
		}
		if own != target {
			child.Traverse(idx+1, value, process)
		} else {
			child.Range(idx+1, owner, candidate, value, process)
		}
		if mask != 0 {
			value[idx/8] &^= mask
		}
	}
}

func (t *tree[N]) Truncate(idx int, owner, branch []byte) {
	if idx/8 == len(owner) {
		return
	}
	bit := trieBit(idx, branch)
	if trieBit(idx, owner) != bit {
		t.children[bit] = nil
		return
	}
	for _, child := range t.children {
		if child != nil {
			child.Truncate(idx+1, owner, branch)
		}
	}
}

func (t *tree[N]) Update(idx int, value []byte, process func(int, []byte, N)) bool {
	if idx/8 == len(value) {
		process(idx, value, t.node)
		return true
	}
	child := t.children[trieBit(idx, value)]
	return child != nil && child.Update(idx+1, value, process)
}

func (t *tree[N]) Get(idx int, value []byte) (N, bool) {
	if idx/8 == len(value) {
		return t.node, true
	}
	if child := t.children[trieBit(idx, value)]; child != nil {
		return child.Get(idx+1, value)
	}
	return t.node, false
}

func (t *tree[N]) Nearest(idx int, value []byte) N {
	for idx/8 != len(value) {
		bit := trieBit(idx, value)
		child := t.children[bit]
		if child == nil {
			child = t.children[bit^1]
		}
		if child == nil {
			break
		}
		t = child
		idx++
	}
	return t.node
}

func (t *tree[N]) Remove(idx int, value []byte) bool {
	if idx/8 == len(value) {
		return true
	}
	bit := trieBit(idx, value)
	if child := t.children[bit]; child != nil && child.Remove(idx+1, value) {
		t.children[bit] = nil
		return t.children[bit^1] == nil
	}
	return false
}

// nearestK visits the matching branch first: leaves arrive in XOR distance
// order without sorting or inspecting any ownership rule.
func (t *tree[N]) nearestK(idx int, value []byte, k int, out *[]N) {
	if len(*out) >= k {
		return
	}
	if idx/8 == len(value) {
		*out = append(*out, t.node)
		return
	}
	first := trieBit(idx, value)
	for _, side := range [2]byte{first, first ^ 1} {
		if child := t.children[side]; child != nil {
			child.nearestK(idx+1, value, k, out)
		}
	}
}

// ExtractK fills each distance bucket with up to k nearest contacts.
func (t *tree[N]) ExtractK(idx int, value []byte, k int, routing *[160][]N) {
	if idx/8 == len(value) {
		return
	}
	bit := trieBit(idx, value)
	if child := t.children[bit]; child != nil {
		child.ExtractK(idx+1, value, k, routing)
	}
	if sibling := t.children[bit^1]; sibling != nil {
		out := make([]N, 0, k)
		sibling.nearestK(idx+1, value, k, &out)
		routing[idx] = out
	}
}

func (t *tree[N]) Extract(idx int, value []byte, routing *[160]N) {
	if idx/8 == len(value) {
		return
	}
	bit := trieBit(idx, value)
	if child := t.children[bit]; child != nil {
		child.Extract(idx+1, value, routing)
	}
	if sibling := t.children[bit^1]; sibling != nil {
		routing[idx] = sibling.Nearest(idx+1, value)
	}
}

type BST[N any] struct {
	mu   *sync.RWMutex
	tree *tree[N]
}

func NewBST[N any]() *BST[N] {
	return &BST[N]{
		mu:   &sync.RWMutex{},
		tree: &tree[N]{},
	}
}

func (bst *BST[N]) Insert(idx int, id []byte, node N) {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	bst.tree.Insert(idx, id, node)
}

func (bst *BST[N]) Reset() {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	bst.tree = &tree[N]{}
}

func (bst *BST[N]) Update(idx int, id []byte, process func(int, []byte, N)) {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	bst.tree.Update(idx, id, process)
}

func (bst *BST[N]) Upsert(idx int, id []byte, new N, process func(int, []byte, N)) {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	_, exist := bst.tree.Get(0, id)
	if !exist {
		bst.tree.Insert(0, id, new)
	}

	bst.tree.Update(idx, id, process)
}

func (bst *BST[N]) Traverse(idx int, value []byte, process func(int, []byte, N)) {
	// Read-only walk (Observe / Count / listOwnedKeys). The tree walk mutates
	// the path buffer in place, so copy under RLock — concurrent callers may
	// share a buffer (tests) and must not race on those bits.
	bst.mu.RLock()
	defer bst.mu.RUnlock()

	path := make([]byte, len(value))
	copy(path, value)
	bst.tree.Traverse(idx, path, process)
}

func (bst *BST[N]) Range(idx int, owner, candidate, value []byte, process func(int, []byte, N)) {
	bst.mu.RLock()
	defer bst.mu.RUnlock()

	path := make([]byte, len(value))
	copy(path, value)
	bst.tree.Range(idx, owner, candidate, path, process)
}

func (bst *BST[N]) Truncate(idx int, owner, branch []byte) {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	bst.tree.Truncate(idx, owner, branch)
}

func (bst *BST[N]) Get(idx int, value []byte) (N, bool) {
	bst.mu.RLock()
	defer bst.mu.RUnlock()

	return bst.tree.Get(idx, value)
}

// Read inspects the node for value under the read lock. When N is a reference
// type the writers mutate it in place, so touching what Get returned races with
// them; the callback is the only place it is safe to look.
func (bst *BST[N]) Read(idx int, value []byte, process func(N, bool)) {
	bst.mu.RLock()
	defer bst.mu.RUnlock()

	node, exist := bst.tree.Get(idx, value)
	process(node, exist)
}

func (bst *BST[N]) Nearest(idx int, value []byte) N {
	bst.mu.RLock()
	defer bst.mu.RUnlock()

	return bst.tree.Nearest(idx, value)
}

func (bst *BST[N]) Remove(idx int, value []byte) bool {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	return bst.tree.Remove(idx, value)
}

func (bst *BST[N]) Extract(idx int, value []byte, routing *[160]N) {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	bst.tree.Extract(idx, value, routing)
}

func (bst *BST[N]) ExtractK(idx int, value []byte, k int, routing *[160][]N) {
	bst.mu.Lock()
	defer bst.mu.Unlock()

	bst.tree.ExtractK(idx, value, k, routing)
}
