package causal

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/protocol"
)

func BenchmarkZoneTransferHistory(b *testing.B) {
	for _, size := range []int{128, 1024} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			g := Genesis{Cluster: "test", Holder: Holder{"D", "d", "disk-d"}}
			transfers := make([]ZoneTransfer, size)
			for i := range transfers {
				var id protocol.ID
				binary.BigEndian.PutUint64(id[4:], uint64(i+1))
				zone, err := protocol.NewZoneKey("0AABCDEFGH123456", protocol.EncodeName(id))
				if err != nil {
					b.Fatal(err)
				}
				transfers[i] = ZoneTransfer{DataDigest: Hash("fixture frozen bytes"), Operation: "move", Zone: zone, From: g.Holder, To: Holder{"J", "j", "disk-j"}, Seq: 1}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				a, err := NewAuthority(g)
				if err != nil {
					b.Fatal(err)
				}
				if err := a.MergeZoneTransfers(transfers); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
