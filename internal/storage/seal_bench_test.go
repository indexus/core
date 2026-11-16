package storage

import (
	"fmt"
	"github.com/indexus/go-indexus-core/internal/protocol"
	"testing"
)

func BenchmarkSnapshotSeal(b *testing.B) {
	for _, count := range []int{64, 1024} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			zone, err := protocol.NewZoneKey("Demo000000000000", "aa")
			if err != nil {
				b.Fatal(err)
			}
			snap := Snapshot{Zone: zone, Seq: uint64(count)}
			for i := count - 1; i >= 0; i-- {
				record := Record{Collection: "Demo000000000000", Location: "aa", ID: fmt.Sprintf("row-%04d", i), Metrics: []float64{float64(i), 2, 3}}
				snap.Records = append(snap.Records, record)
				snap.Requests = append(snap.Requests, requestReceipt(Mutation{RequestID: record.ID, Seq: uint64(i + 1), Record: record}, digest(record)))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := snap.Seal(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkStoredZoneKeyDecode(b *testing.B) {
	raw := []byte("Demo000000000000\x00aa")
	b.ReportAllocs()
	for b.Loop() {
		zone, err := zoneFromBytes(raw)
		if err != nil || zone.Collection != "Demo000000000000" || zone.Location != "aa" {
			b.Fatal(zone, err)
		}
	}
}
