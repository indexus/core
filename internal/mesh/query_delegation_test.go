package mesh

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/storage"
	"github.com/indexus/go-indexus-core/internal/testkit"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// The observer never learns either handoff. Both donors compact their receipts
// before the read. A single receiver hop, or deriving referrals only from open
// operations, silently returns an incomplete result in this schedule.
func TestQueryFollowsCompactedSuccessorsWithoutGlobalKnowledge(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		t.Run(fmt.Sprintf("unavailable=%t", unavailable), func(t *testing.T) {
			net, nodes := meshFixture(t, 4)
			a, b, c, reader := nodes[0], nodes[1], nodes[2], nodes[3]
			ctx, cancel := context.WithTimeout(context.Background(), testkit.RaceScale(10*time.Second))
			defer cancel()
			row := storage.Record{Collection: "Demo000000000000", Location: "aa", ID: "seed"}
			if _, err := a.Store.Write("seed", row); err != nil {
				t.Fatal(err)
			}
			var checkedFrozen bool
			for i, pair := range [][2]*Service{{a, b}, {b, c}} {
				if i == 1 {
					row.ID = "ACK-only-on-B"
					if _, err := b.Store.Write(row.ID, row); err != nil {
						t.Fatal(err)
					}
					net.before = func(r Request) error {
						if r.Kind != "install-zone" || checkedFrozen {
							return nil
						}
						checkedFrozen = true
						for _, node := range nodes {
							node.knowledge.build.Lock()
							defer node.knowledge.build.Unlock()
						}
						rows, err := reader.QueryPrefixMetrics(ctx, row.Collection, "@")
						if err != nil || len(rowSet(t, rows, row.Collection, "@")) != 2 {
							return fmt.Errorf("frozen intermediary lost its earlier ACK: %+v %v", rows, err)
						}
						return nil
					}
				}
				source, target := pair[0], pair[1]
				state, err := source.Store.CausalState()
				if err != nil {
					t.Fatal(err)
				}
				authority, err := state.Authority()
				if err != nil {
					t.Fatal(err)
				}
				_, token, err := authority.HolderOf(tree.ID{})
				if err != nil {
					t.Fatal(err)
				}
				op := fmt.Sprintf("relay-%d", i)
				if err := source.handoff(ctx, Request{Operation: op, Token: token, Target: target.Self, TargetVNode: target.VNode, Region: tree.Region{}}); err != nil {
					t.Fatal(err)
				}
				if err := target.publishActivation(); err != nil {
					t.Fatal(err)
				}
				for _, node := range pair {
					if err := node.Store.CollectTransferred(op); err != nil {
						t.Fatal(err)
					}
					for {
						err := node.Store.CompactAuthority(ctx)
						if err == nil {
							break
						}
						if (!errors.Is(err, storage.ErrNotReady) && !errors.Is(err, storage.ErrReadChanged)) || ctx.Err() != nil {
							t.Fatal(err)
						}
						time.Sleep(time.Millisecond)
					}
					state, err := node.Store.CausalState()
					if err != nil || len(state.Transfers) != 0 || len(state.Delta.Certificates) != 0 {
						t.Fatalf("old receipts were not removed: %+v %v", state.Transfers, err)
					}
				}
			}
			if !checkedFrozen {
				t.Fatal("did not read while intermediate B was frozen before C installed")
			}
			row.ID = "ACK-only-on-C"
			if _, err := c.Store.Write(row.ID, row); err != nil {
				t.Fatal(err)
			}
			before, err := reader.Store.CausalRouting()
			if err != nil {
				t.Fatal(err)
			}
			for _, node := range nodes {
				node.knowledge.build.Lock()
				defer node.knowledge.build.Unlock()
			}
			calls := map[string]int{}
			var callsMu sync.Mutex
			reader.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
				if !inventoryRPC(r.Kind) || r.Knowledge != nil || r.KnowledgeVersion != (causal.Digest{}) || !r.AsyncKnowledge {
					return Response{}, fmt.Errorf("inventory attempted a global metadata exchange")
				}
				callsMu.Lock()
				calls[host]++
				callsMu.Unlock()
				out, err := net.Exchange(ctx, host, r)
				if out.hasKnowledge() {
					return Response{}, fmt.Errorf("inventory returned global Knowledge")
				}
				return out, err
			})
			net.setBlocked(c.Self.Host, unavailable)
			rows, err := reader.QueryPrefixMetrics(ctx, row.Collection, "@")
			if unavailable {
				if err == nil || rows != nil || err.Error() != "partition" {
					t.Fatalf("missing successor returned partial success: %+v %v", rows, err)
				}
			} else if got := rowSet(t, rows, row.Collection, "@"); err != nil || len(got) != 3 {
				t.Fatalf("lost earlier ACK: %v %v", got, err)
			}
			if calls[a.Self.Host] != 1 || calls[b.Self.Host] != 1 || calls[c.Self.Host] != 1 {
				t.Fatalf("did not follow exactly A -> B -> C: %v", calls)
			}
			after, _ := reader.Store.CausalRouting()
			if after.FactsDigest() != before.FactsDigest() {
				t.Fatal("read needed a global authority repair")
			}
		})
	}
}

func TestInventoryAlwaysCompactAndRefusesKnowledgeCarry(t *testing.T) {
	_, nodes := meshFixture(t, 1)
	node := nodes[0]
	knowledge, err := node.Knowledge(nil)
	if err != nil {
		t.Fatal(err)
	}
	node.knowledge.build.Lock()
	defer node.knowledge.build.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r := Request{Kind: "inventory", Page: &storage.InventoryPageRequest{}}
	out, err := node.Handle(ctx, r) // no opt-in flag is required
	if err != nil || !out.AsyncKnowledge || out.hasKnowledge() || out.Page == nil {
		t.Fatalf("inventory attempted full-mode fallback: %+v %v", out, err)
	}
	before, _ := node.Store.Revision()
	r.Knowledge = &knowledge
	if _, err := node.Handle(ctx, r); !errors.Is(err, causal.ErrConflict) {
		t.Fatalf("inventory accepted a global metadata carry: %v", err)
	}
	after, _ := node.Store.Revision()
	if before != after {
		t.Fatal("refused carry mutated durable state")
	}
}

func TestQueryFollowsAllSourcesOfUninstalledRegions(t *testing.T) {
	net, nodes := meshFixture(t, 4)
	a, b, receiver, reader := nodes[0], nodes[1], nodes[2], nodes[3]
	ctx, cancel := context.WithTimeout(context.Background(), testkit.RaceScale(10*time.Second))
	defer cancel()
	const collection = "Demo000000000000"
	var zones [2]tree.ZoneKey
	for _, location := range tree.ChildCandidates(tree.BASE64, "@") {
		z, _ := tree.NewZoneKey(collection, location)
		zones[int(z.ID[0])/128] = z
	}
	for i, z := range zones {
		if z.Collection == "" {
			t.Fatal("missing half-space fixture")
		}
		if _, err := a.Store.Write(fmt.Sprint(i), storage.Record{Collection: collection, Location: z.Location, ID: fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	state, _ := a.Store.CausalState()
	if err := a.handoff(ctx, Request{Operation: "split-sources", Token: state.Genesis.Token(), Target: b.Self, TargetVNode: b.VNode, Region: tree.Region{Mask: tree.ID{128}, Value: tree.ID{128}}}); err != nil {
		t.Fatal(err)
	}
	if err := b.publishActivation(); err != nil {
		t.Fatal(err)
	}
	for i, source := range []*Service{a, b} {
		state, err := source.Store.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		if err := receiver.Store.MergeCausal(state.Delta); err != nil {
			t.Fatal(err)
		}
		authority, err := state.Authority()
		if err != nil {
			t.Fatal(err)
		}
		_, token, err := authority.HolderOf(zones[i].ID)
		if err != nil {
			t.Fatal(err)
		}
		grant, err := authority.Grant(token)
		if err != nil {
			t.Fatal(err)
		}
		op := fmt.Sprintf("uninstalled-%d", i)
		offer, err := source.Store.PrepareCausal(op, token, receiver.Self, grant.Region)
		if err != nil {
			t.Fatal(err)
		}
		if err := receiver.Store.StageCausal(offer); err != nil {
			t.Fatal(err)
		}
		var keys []tree.ZoneKey
		for _, snap := range offer.Snapshots {
			keys = append(keys, snap.Zone)
		}
		if _, err := source.Store.EmitZoneTransfers(op, keys); err != nil {
			t.Fatal(err)
		}
		if _, err := source.Store.EmitCausal(op); err != nil {
			t.Fatal(err)
		}
		state, err = source.Store.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		if err := reader.Store.MergeCausal(state.Delta); err != nil {
			t.Fatal(err)
		}
	}
	// R is the only known regional holder, but neither region is installed.
	// Forwarding its normal read to just one arbitrary incoming source loses
	// the other source unless its delegated page also refers to both sources.
	for _, node := range nodes {
		node.knowledge.build.Lock()
		defer node.knowledge.build.Unlock()
	}
	reader.Peers = net
	page, err := reader.call(ctx, receiver.Self.Host, Request{Kind: "inventory", Page: &storage.InventoryPageRequest{Delegated: true}})
	if err != nil {
		t.Fatal(err)
	}
	needed := map[causal.Holder]bool{}
	for _, holder := range page.Referrals {
		needed[holder] = true
	}
	if !needed[a.Self] || !needed[b.Self] {
		t.Fatalf("receiver did not refer to both durable incoming sources: %v", needed)
	}
	for _, z := range zones {
		rows, err := reader.QueryPrefixMetrics(ctx, collection, z.Location)
		if err != nil || len(rowSet(t, rows, collection, z.Location)) != 1 {
			t.Fatalf("scoped incoming read incomplete: %+v %v", rows, err)
		}
	}
	rows, err := reader.QueryPrefixMetrics(ctx, collection, "@")
	if err != nil || len(rowSet(t, rows, collection, "@")) != 2 {
		t.Fatalf("incomplete successful read across two incoming sources: %+v %v", rows, err)
	}
}

func TestJoinReplansCompactedParentWithoutInventoryRepair(t *testing.T) {
	net, nodes := meshFixture(t, 3)
	a, b, joiner := nodes[0], nodes[1], nodes[2]
	ctx, cancel := context.WithTimeout(context.Background(), testkit.RaceScale(10*time.Second))
	defer cancel()
	for i, pair := range [][2]*Service{{a, b}, {b, a}} {
		source, target := pair[0], pair[1]
		state, err := source.Store.CausalState()
		if err != nil {
			t.Fatal(err)
		}
		authority, err := state.Authority()
		if err != nil {
			t.Fatal(err)
		}
		_, token, err := authority.HolderOf(tree.ID{})
		if err != nil {
			t.Fatal(err)
		}
		op := fmt.Sprintf("old-parent-%d", i)
		if err := source.handoff(ctx, Request{Operation: op, Token: token, Target: target.Self, TargetVNode: target.VNode, Region: tree.Region{}}); err != nil {
			t.Fatal(err)
		}
		if err := target.publishActivation(); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			state, err := b.Store.CausalState()
			if err != nil {
				t.Fatal(err)
			}
			if err := joiner.Store.MergeCausal(state.Delta); err != nil {
				t.Fatal(err)
			}
		}
		for _, node := range pair {
			if err := node.Store.CollectTransferred(op); err != nil {
				t.Fatal(err)
			}
			for {
				err := node.Store.CompactAuthority(ctx)
				if err == nil {
					break
				}
				if (!errors.Is(err, storage.ErrNotReady) && !errors.Is(err, storage.ErrReadChanged)) || ctx.Err() != nil {
					t.Fatal(err)
				}
				time.Sleep(time.Millisecond)
			}
		}
	}
	var staleParent atomic.Bool
	joiner.Peers = transportFunc(func(ctx context.Context, host string, r Request) (Response, error) {
		out, err := net.Exchange(ctx, host, r)
		if r.Kind == "handoff" && host == b.Self.Host && errors.Is(err, causal.ErrDependency) {
			staleParent.Store(true)
		}
		return out, err
	})
	if err := joiner.Join(ctx); err != nil {
		t.Fatal(err)
	}
	if !staleParent.Load() {
		t.Fatal("compacted predecessor was never requested")
	}
}

func TestQueryNeverReturnsEmptyDuringPhysicalReturnBeforePlacementPublication(t *testing.T) {
	net, nodes := meshFixture(t, 2)
	original, reader := nodes[0], nodes[1]
	ctx, cancel := context.WithTimeout(context.Background(), testkit.RaceScale(10*time.Second))
	defer cancel()
	row := storage.Record{Collection: "Demo000000000000", Location: "aa", ID: "seed"}
	if _, err := original.Store.Write(row.ID, row); err != nil {
		t.Fatal(err)
	}
	state, _ := original.Store.CausalState()
	disk, err := storage.OpenWithOptions(filepath.Join(t.TempDir(), "other"), original.Self.VNode, "test", 1<<26, testStore)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { disk.Close() })
	holder, _ := disk.CausalHolder("other-host")
	other := &Service{Store: disk, Self: holder, VNode: original.VNode, Peers: net}
	t.Cleanup(other.Close)
	if err := disk.InitCausalReceiver(state.Root, state.Genesis); err != nil {
		t.Fatal(err)
	}
	net.mu.Lock()
	net.nodes[holder.Host] = other
	net.mu.Unlock()
	if err := other.ReceiveMove(ctx, original.Self.Host); err != nil {
		t.Fatal(err)
	}
	row.ID = "ACK-on-other-disk"
	if _, err := other.Store.Write(row.ID, row); err != nil {
		t.Fatal(err)
	}
	state, _ = other.Store.CausalState()
	if err := reader.Store.MergeCausal(state.Delta); err != nil {
		t.Fatal(err)
	}
	if err := original.Store.InitCausalReceiver(state.Root, state.Genesis); err != nil {
		t.Fatal(err)
	}
	var probed atomic.Bool
	net.before = func(r Request) error {
		if r.Kind != "exchange" || probed.Load() {
			return nil
		}
		state, err := other.Store.CausalState()
		if err != nil {
			return err
		}
		if state.Moving == nil {
			return nil
		}
		for _, tr := range state.Transfers {
			if !tr.Installed {
				return nil
			}
		}
		probed.Store(true)
		// The return bytes are installed and the donor collected its copy,
		// but MOVE publication still names the donor as physical placement.
		rows, err := reader.QueryPrefixMetrics(ctx, row.Collection, "@")
		if err != nil && (errors.Is(err, storage.ErrNotOwner) || errors.Is(err, storage.ErrNotReady)) {
			return nil // Explicit unavailability is safe in this placement gap.
		}
		if err != nil || len(rowSet(t, rows, row.Collection, "@")) != 2 {
			return fmt.Errorf("physical return reported incomplete success: rows=%+v err=%v", rows, err)
		}
		return nil
	}
	if err := original.ReceiveMove(ctx, other.Self.Host); err != nil {
		t.Fatal(err)
	}
	if !probed.Load() {
		t.Fatal("return placement gap was not exercised")
	}
	rows, err := reader.QueryPrefixMetrics(ctx, row.Collection, "@")
	if err != nil || len(rowSet(t, rows, row.Collection, "@")) != 2 {
		t.Fatalf("return did not restore a complete read: %+v %v", rows, err)
	}
}
