package storage

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

// Rebuild the same immutable knowledge on each iteration, excluding disk I/O.
// This measures validation/allocation on control changes, not insert latency.
func BenchmarkCausalKnowledgeRebuild(b *testing.B) {
	for _, count := range []int{256, 1024, 4096} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			holder := causal.Holder{VNode: "D", Host: "D", Storage: "disk-d"}
			state := CausalState{Root: protocol.VNodeDescriptor{Name: "D", ID: protocol.ID{1}}, Genesis: causal.Genesis{Cluster: "bench", Holder: holder}}
			for i := 0; i < count; i++ {
				var id protocol.ID
				binary.BigEndian.PutUint64(id[4:], uint64(i+1))
				zone, err := protocol.NewZoneKey("0000000000000001", protocol.EncodeName(id))
				if err != nil {
					b.Fatal(err)
				}
				state.Delta.ZoneTransfers = append(state.Delta.ZoneTransfers, causal.ZoneTransfer{DataDigest: causal.Hash("fixture frozen bytes"), Operation: fmt.Sprintf("move-%08d", i), Zone: zone, From: holder, To: causal.Holder{VNode: "J", Host: "J", Storage: "disk-j"}, Seq: 1})
			}
			store := &Store{node: "D"}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				store.causalFacts.Store(nil)
				if _, err := store.causalKnowledge(state); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
