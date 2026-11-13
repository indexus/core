// Public protocol facade. The implementation and ownership rules live in
// internal/protocol; these aliases expose them to SDK-facing adapters.
package indexus

import "github.com/indexus/go-indexus-core/internal/protocol"

// Protocol types.
type Encoder = protocol.Encoder
type ActivationComponent = protocol.ActivationComponent
type HotInput = protocol.HotInput
type ID = protocol.ID
type Key = protocol.Key
type Machine = protocol.Machine
type TopologyPlan = protocol.TopologyPlan
type ZoneStats = protocol.ZoneStats
type ValidatedPlan = protocol.ValidatedPlan
type MachineState = protocol.MachineState
type Decision = protocol.Decision
type VNodeDescriptor = protocol.VNodeDescriptor
type View = protocol.View
type Delta = protocol.Delta
type ZoneKey = protocol.ZoneKey
type MachineID = protocol.MachineID

const (
	ReasonHotSplit  = protocol.ReasonHotSplit
	KindNone        = protocol.KindNone
	KindHotSplit    = protocol.KindHotSplit
	KindRegionalAdd = protocol.KindRegionalAdd
)

var (
	BASE4  = protocol.BASE4
	BASE64 = protocol.BASE64
)

var (
	MergeEncodings            = protocol.MergeEncodings
	ChildCandidates           = protocol.ChildCandidates
	IsDirectChild             = protocol.IsDirectChild
	DecodeName                = protocol.DecodeName
	EncodeName                = protocol.EncodeName
	BuildActivationComponents = protocol.BuildActivationComponents
	Guard                     = protocol.Guard
	PlanHotSplit              = protocol.PlanHotSplit
	FromSlice                 = protocol.FromSlice
	NewMachine                = protocol.NewMachine
	ValidatePlan              = protocol.ValidatePlan
	CommonPrefixLen           = protocol.CommonPrefixLen
	SetBit                    = protocol.SetBit
	EvaluateMachine           = protocol.EvaluateMachine
	NewView                   = protocol.NewView
	Apply                     = protocol.Apply
	XORCompare                = protocol.XORCompare
	ZoneID                    = protocol.ZoneID
	NewZoneKey                = protocol.NewZoneKey
)
