package indexus

import "github.com/indexus/go-indexus-core/internal/tree"

func (n *Node) topologyView() *tree.View {
	if n == nil || n.mesh == nil {
		return tree.NewView(0)
	}
	return n.mesh.currentView()
}

func xorCompareBytes(key, a, b []byte) int {
	return tree.XORCompare(FromSlice(key), FromSlice(a), FromSlice(b))
}
