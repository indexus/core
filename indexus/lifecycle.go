package indexus

func (n *Node) ClientReady() bool {
	return n != nil && n.mesh != nil && n.topologyView().HasName(n.Name())
}
