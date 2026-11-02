package causal

import (
	"reflect"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func TestDeltaSinceOrdersAliasedZoneTransfersCanonically(t *testing.T) {
	root, g, _, _ := fixture(t)
	refs := []protocol.ZoneKey{
		{Collection: "alpha", Location: "aa", ID: protocol.ID{200, 1}},
		{Collection: "alpha", Location: "aaa", ID: protocol.ID{200, 1}},
		{Collection: "beta", Location: "aa", ID: protocol.ID{200, 1}},
	}
	var transfers []ZoneTransfer
	for _, zone := range refs {
		transfers = append(transfers, ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: "move", Zone: zone, From: g.Holder, To: Holder{"J", "j", "disk-j"}, Seq: 1})
	}
	r := replica(t, root, g)
	merge(t, r, TopologyDelta{ZoneTransfers: []ZoneTransfer{transfers[2], transfers[0], transfers[1]}})
	for range 100 {
		if got := r.DeltaSince(nil).ZoneTransfers; !reflect.DeepEqual(got, transfers) {
			t.Fatalf("aliased addresses have unstable export order: %+v", got)
		}
	}
}
