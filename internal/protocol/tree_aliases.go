package protocol

import "github.com/indexus/go-indexus-core/internal/tree"

// internal/storage still names these through protocol; its rewrite belongs to
// the storage lot. Nothing else may use them.

// Deprecated: use tree.ID.
type ID = tree.ID

// Deprecated: use tree.Key.
type Key = tree.Key

// Deprecated: use tree.ZoneKey.
type ZoneKey = tree.ZoneKey

// Deprecated: use tree.VNodeDescriptor.
type VNodeDescriptor = tree.VNodeDescriptor

// Deprecated: use tree.View.
type View = tree.View

// Deprecated: use tree.NewZoneKey.
func NewZoneKey(collection, location string) (ZoneKey, error) {
	return tree.NewZoneKey(collection, location)
}

// Deprecated: use tree.NewView.
func NewView(generation uint64) *View {
	return tree.NewView(generation)
}

// Deprecated: use tree.NewViewFrom.
func NewViewFrom(generation uint64, active []VNodeDescriptor) (*View, error) {
	return tree.NewViewFrom(generation, active)
}

// Deprecated: use tree.EncodeName.
func EncodeName(id ID) string {
	return tree.EncodeName(id)
}
