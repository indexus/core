// Package traffic counts P2P RPC volume for operators.
//
// ROLE
//
//	Periodic INFO lines about which routes dominate.
//
// MODEL
//
//	None.
//
// INVARIANTS
//
//	Counters must not change ownership, admission or handoff.
//
// NON-GOALS
//
//	Not a proof of FWD-1 or of throughput targets.
//
// VERIFICATION
//
//	traffic_test.go checks the counter, not the protocol.
package traffic
