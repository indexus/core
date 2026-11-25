package mesh

import (
	"github.com/indexus/go-indexus-core/internal/causal"
	"github.com/indexus/go-indexus-core/internal/tree"
)

// zoneRoutes are exact-zone write hints learned from ACKs: the disk that
// applied a zone's last routed write. Bounded like peer cursors (ring
// eviction). A hint is never authority, nor a membership fact: the disk it
// names verifies its own and relays a write it does not hold, so a wrong hint
// costs one relay. The owner of a zoneRoutes holds the lock guarding it.
type zoneRoutes struct {
	m     map[tree.Key]causal.Endpoint
	order []tree.Key
	next  int
}

func (r *zoneRoutes) get(key tree.Key) (causal.Endpoint, bool) {
	h, ok := r.m[key]
	return h, ok && h.Valid()
}

func (r *zoneRoutes) put(key tree.Key, holder causal.Endpoint) {
	if !holder.Valid() {
		return
	}
	if r.m == nil {
		r.m = map[tree.Key]causal.Endpoint{}
	}
	if _, ok := r.m[key]; !ok {
		if len(r.order) < membershipPeerLimit {
			r.order = append(r.order, key)
		} else {
			delete(r.m, r.order[r.next])
			r.order[r.next] = key
			r.next = (r.next + 1) % membershipPeerLimit
		}
	}
	r.m[key] = holder
}

// drop forgets the hint for key if it still names holder. The entry keeps its
// ring slot, so every key in m appears exactly once in order.
func (r *zoneRoutes) drop(key tree.Key, holder causal.Endpoint) {
	if h, ok := r.m[key]; ok && h == holder {
		r.m[key] = causal.Endpoint{}
	}
}

// forget drops the hint for key, whatever it names.
func (r *zoneRoutes) forget(key tree.Key) {
	if _, ok := r.m[key]; ok {
		r.m[key] = causal.Endpoint{}
	}
}
