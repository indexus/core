// Package protocol implements the correctness kernel of Indexus.
//
// ROLE
//
//	Deterministic ownership, topology transitions, capacity, handoff and
//	scaling plans. The rules hold without a node, a network or a disk.
//
// MODEL
//
//	owner(z) = argmin_v XOR(z, v), v in V_active.
//
// INVARIANTS
//
//	ID-1 OWN-1 TOPO-1 PLAN-1 HOT-1 HOT-2 REG-1 CAP-1 MOVE-1
//	HND-1 HND-2 HND-3 HND-4 MIR-1 ACT-1 DAG-1 HIER-1
//	FWD-1 FWD-2 AUTO-1 AUTO-2 EXP-1
//
//	The normative text is docs/protocol/invariants.md.
//	What is actually proved today is docs/protocol/verification.md.
//
// NON-GOALS
//
//	No HTTP. No filesystem. No EC2. No peer.Contact. No global cluster oracle.
//	Skeleton refinement is not implemented; cold balloon plans stay advisory (EXP-1).
//
// VERIFICATION
//
//	protocol_contract_test.go is the short reading of the contract.
//	invariants_test.go names ID-1, TOPO-1, EXP-1 and AUTO-1.
//	Property and fuzz tests in this package explore the same rules.
//	internal/modelcheck searches for an illegal state. It does not measure cost.
//	INDEXUS_LONG=1 explores more space. It adds no rule.
package protocol
