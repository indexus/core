package indexus

func (n *Node) topologyView() *View {
	if n != nil && n.mesh != nil {
		return n.mesh.currentView()
	}
	if n == nil || n.mesh == nil {
		return NewView(0)
	}
	return n.mesh.currentView()
}

func xorCompareBytes(key, a, b []byte) int {
	return XORCompare(FromSlice(key), FromSlice(a), FromSlice(b))
}
