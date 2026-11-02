package mesh

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/indexus/go-indexus-core/internal/cluster"
	"github.com/indexus/go-indexus-core/internal/protocol"
)

type pageMutationTransport struct {
	Transport
	target     *Service
	mutations  int
	every      bool
	firstPages int
}

func (p *pageMutationTransport) Exchange(ctx context.Context, host string, request Request) (Response, error) {
	out, err := p.Transport.Exchange(ctx, host, request)
	if err == nil && request.Page != nil && request.Page.After == nil && out.Page != nil && !out.Page.Done {
		p.firstPages++
		if p.every || p.mutations == 0 {
			p.mutations++
			_, _, _, err = p.target.Store.ApplyRecord(0, fmt.Sprintf("between-%d", p.mutations), cluster.Record{Collection: "collection", Location: "aa", ID: fmt.Sprintf("between-%d", p.mutations)})
		}
	}
	return out, err
}
func TestPaginatedQueryRetriesWholeReadAfterMutation(t *testing.T) {
	net, nodes := meshFixture(t, 2)
	target, ingress := nodes[0], nodes[1]
	for i := 0; i < 12; i++ {
		if _, _, _, err := target.Store.ApplyRecord(0, fmt.Sprint(i), cluster.Record{Collection: "collection", Location: "aa", ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	transport := &pageMutationTransport{Transport: net, target: target}
	ingress.Peers = transport
	zone, _ := protocol.NewZoneKey("collection", "a")
	rows, err := ingress.query(context.Background(), Request{Kind: KindInventoryPrefix, Zone: zone, Page: &cluster.InventoryPageRequest{ByteLimit: 1}})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, snapshot := range rows {
		for _, row := range snapshot.Records {
			if seen[row.ID] {
				t.Fatal("retry duplicated prior page")
			}
			seen[row.ID] = true
		}
	}
	if len(rows) != 1 || len(seen) != 13 || transport.mutations != 1 || transport.firstPages != 2 {
		t.Fatalf("retry did not replace whole read: snapshots=%d rows=%d changes=%d attempts=%d", len(rows), len(seen), transport.mutations, transport.firstPages)
	}
}
func TestPaginatedQueryBoundsRetriesAndNeverReturnsPartialResult(t *testing.T) {
	net, nodes := meshFixture(t, 2)
	target, ingress := nodes[0], nodes[1]
	for i := 0; i < 3; i++ {
		if _, _, _, err := target.Store.ApplyRecord(0, fmt.Sprint(i), cluster.Record{Collection: "collection", Location: "aa", ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	transport := &pageMutationTransport{Transport: net, target: target, every: true}
	ingress.Peers = transport
	rows, err := ingress.query(context.Background(), Request{Kind: "inventory", Page: &cluster.InventoryPageRequest{ByteLimit: 1}})
	if !errors.Is(err, cluster.ErrReadChanged) || rows != nil || transport.firstPages != 8 {
		t.Fatalf("unstable read returned success/unbounded retries: rows=%d err=%v attempts=%d", len(rows), err, transport.firstPages)
	}
}
func TestPaginatedQueryHonorsAlreadyCancelledContext(t *testing.T) {
	_, nodes := meshFixture(t, 1)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if rows, err := nodes[0].QueryPrefix(ctx, "collection", "a"); !errors.Is(err, context.Canceled) || rows != nil {
		t.Fatalf("cancelled read: %v", err)
	}
}

func TestPaginatedQueryRejectsHostReusedByAnotherPhysicalHolder(t *testing.T) {
	net, nodes := meshFixture(t, 3)
	// All three disks know genesis. The discovery host now answers from a
	// different empty disk, which has no installed grant for the expected holder.
	net.nodes[nodes[0].Self.Host] = nodes[1]
	rows, err := nodes[2].QueryPrefix(context.Background(), "collection", "a")
	if !errors.Is(err, cluster.ErrNotReady) || rows != nil {
		t.Fatalf("wrong physical disk certified an empty complete result: rows=%d err=%v", len(rows), err)
	}
}
