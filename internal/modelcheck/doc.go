// Package modelcheck searches for a legal action sequence that breaks an invariant.
//
// ROLE
//
//	An independent state machine. Not a second Indexus, not a benchmark.
//
// MODEL
//
//	A tiny world: one donor, one joiner, a topology store, a handoff phase,
//	acked writes and capacity buckets. Actions are the legal transitions.
//
// INVARIANTS
//
//	After each transition the world is checked against the kernel rules it
//	can see: OWN-1, CAP-1, HND-2, HND-3. It does not measure time-to-relief.
//
// NON-GOALS
//
//	No realistic dataset. No throughput. No HTTP.
//
// VERIFICATION
//
//	model_test.go is the short explore. INDEXUS_LONG=1 widens it.
//	INDEXUS_SOAK=1 is the long chaos run. Same rules.
package modelcheck
