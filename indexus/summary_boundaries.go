package indexus

// summaryBoundaryIndex indexes a derived cache only. It neither grants write
// authority nor changes contribution validation. All access holds summaryMu.
// New zones are processed once; a membership change rebuilds the index once.
type summaryBoundaryIndex struct {
	digest   [32]byte
	self     string
	byParent map[string]map[Key]struct{}
	pending  []Key
}

func (x *summaryBoundaryIndex) note(key Key) {
	if x.byParent != nil {
		x.pending = append(x.pending, key)
	}
}

func (x *summaryBoundaryIndex) forOwner(zones map[Key]*summaryZone, view *View, self, parentOwner string) map[Key]struct{} {
	if x.byParent == nil || x.digest != view.Digest || x.self != self {
		x.byParent = make(map[string]map[Key]struct{})
		x.digest, x.self = view.Digest, self
		for key := range zones {
			x.add(key, view, self)
		}
	} else {
		for _, key := range x.pending {
			x.add(key, view, self)
		}
	}
	x.pending = nil
	return x.byParent[parentOwner]
}

func (x *summaryBoundaryIndex) add(key Key, view *View, self string) {
	child, err := NewZoneKey(key.Collection, key.Location)
	if err != nil {
		return
	}
	owner, _ := view.OwnerName(child.ID)
	if owner != self {
		return
	}
	parent := BASE64.Parent(key.Location)
	if parent == "" {
		return
	}
	zone, err := NewZoneKey(key.Collection, parent)
	if err != nil {
		return
	}
	parentOwner, _ := view.OwnerName(zone.ID)
	if parentOwner == self {
		return
	}
	if x.byParent[parentOwner] == nil {
		x.byParent[parentOwner] = make(map[Key]struct{})
	}
	x.byParent[parentOwner][key] = struct{}{}
}
