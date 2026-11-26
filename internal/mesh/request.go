package mesh

import (
	"context"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/tree"
)

const (
	KindMembership        = "membership"
	KindRights            = "rights"
	KindSummaryContribute = "summary-contribute"
	KindSummaryGet        = "summary-get"
)

type Request struct {
	// Iterative means the caller conducts fallback discovery. Targets still
	// follow durable routing hints but do not recursively scan membership.
	Iterative bool `json:",omitempty"`

	Directory          []storage.RegionReferral `json:",omitempty"`
	Locations          []string                 `json:",omitempty"`
	Cold               *ColdProposal            `json:",omitempty"`
	Retirement         *causal.Member           `json:",omitempty"`
	Kind               string
	Membership         *MembershipPacket             `json:",omitempty"`
	RoutingDigest      causal.Digest                 `json:",omitzero"`
	Page               *storage.InventoryPageRequest `json:",omitempty"`
	Zone               tree.ZoneKey                  `json:",omitzero"`
	Region             tree.Region                   `json:",omitzero"`
	Input              causal.Digest                 `json:",omitzero"`
	Target, Owner      causal.Endpoint               `json:",omitzero"`
	TargetVNode        tree.VNodeDescriptor          `json:",omitzero"`
	Operation          causal.TransferID             `json:",omitzero"`
	Transfer           *storage.CausalTransfer       `json:",omitempty"`
	Cession            *causal.Cession               `json:",omitempty"`
	ZoneTransfers      []causal.ZoneTransfer         `json:",omitempty"`
	Seals              []storage.ZoneSeal            `json:",omitempty"`
	Mutations          []storage.Mutation            `json:",omitempty"`
	Batch              []storage.ZoneMutations       `json:",omitempty"`
	Record             *storage.Record               `json:",omitempty"`
	RequestID          string                        `json:",omitempty"`
	Visited            []causal.Owner                `json:",omitempty"`
	Hops               int                           `json:",omitempty"` // observation only, not a protocol limit
	Subdivide, Spawned bool                          `json:",omitempty"`
	// grainKiB is what the grain of this handoff holds; local, never sent.
	grainKiB             int
	Contributions        []Contribution          `json:",omitempty"`
	SummaryPage          *SummaryPage            `json:",omitempty"`
	Zones                []tree.ZoneKey          `json:",omitempty"`
	FallbackEntries      []storage.FallbackEntry `json:",omitempty"`
	RecordID, Collection string                  `json:",omitempty"`
	Description          []byte                  `json:",omitempty"`
	Descriptions         [][]byte                `json:",omitempty"`
	Host                 string                  `json:"-"`
}

type Contribution struct {
	// Incomplete invalidates a formerly complete subtree; never fold its value.
	Incomplete bool `json:",omitempty"`
	Epoch      uint64
	Holder     causal.Endpoint
	Collection string
	Location   string
	Metrics    []float64
	Revision   uint64
	Generation uint64
	Count      int
	// Exact is the one location of every record below Location, or empty
	// when there are several (or from a peer that does not send it). The
	// parent names that child by it (docs/protocol/query.md).
	Exact string `json:",omitempty"`
	// Digest is the hex SHA-256 of the collection's description, when it has
	// one (DESC-4): the parent folds the value only with that description.
	Digest string `json:",omitempty"`
}

// SummaryPage is the cursor of a paged boundary poll. Keys sort by collection
// then location; the page holds the keys strictly after (Collection, Location).
type SummaryPage struct {
	Collection, Location string
	Limit                int
}

// SummaryStatus versions cache completeness in the sender's persistent summary
// incarnation and volatile message stream, never in a membership/global epoch.
type SummaryStatus struct {
	Holder      causal.Endpoint
	Epoch       uint64
	Revision    uint64
	Unavailable bool
}

type Response struct {
	SummaryStatus  *SummaryStatus           `json:",omitempty"`
	Directory      []storage.RegionReferral `json:",omitempty"`
	Endpoint       causal.Endpoint          `json:",omitzero"`
	ColdPin        *storage.ColdPin         `json:",omitempty"`
	ColdDirty      bool                     `json:",omitempty"`
	Membership     *MembershipReply         `json:",omitempty"`
	RoutingDigest  causal.Digest            `json:",omitzero"`
	Page           *storage.InventoryPage   `json:",omitempty"`
	Rights         []causal.Right           `json:",omitempty"`
	Progress       map[string]uint64        `json:",omitempty"`
	Cession        *causal.Cession          `json:",omitempty"`
	Mutation       storage.Mutation         `json:",omitzero"`
	AppliedRegion  *tree.Region             `json:",omitempty"`
	AppliedBy      causal.Endpoint          `json:",omitzero"`
	Applied        bool                     `json:",omitempty"`
	AppliedCount   int                      `json:",omitempty"`
	FallbackEntry  *storage.FallbackEntry   `json:",omitempty"`
	Record         *storage.Record          `json:",omitempty"`
	Degraded       bool                     `json:",omitempty"`
	Inventory      []storage.Snapshot       `json:",omitempty"`
	Contributions  []Contribution           `json:",omitempty"`
	SummaryMore    bool                     `json:",omitempty"`
	Previous       *storage.Record          `json:",omitempty"`
	AppliedLocally bool                     `json:"-"`
	Durability     string                   `json:",omitempty"`
	Description    []byte                   `json:",omitempty"`
}
type Transport interface {
	Exchange(context.Context, string, Request) (Response, error)
}
