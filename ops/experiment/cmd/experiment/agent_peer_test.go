package main

import (
	"net/url"
	"testing"
	"time"

	"github.com/indexus/go-indexus-core/internal/autoscale"
)

func TestPeerAgentAdmitsByTheRuleOfItsPeer(t *testing.T) {
	a := newPeerAgent("http://taker", 50, 20*time.Second, "", "", "")
	a.peer.Observe(10, -1, 0)
	if asked, _, ok := a.admit(url.Values{}); asked || !ok {
		t.Fatal("a spawn that offers no half is not a peer's decision")
	}
	if _, _, ok := a.admit(url.Values{"giver": {"http://giver"}, "from": {"x"}, "half": {"10"}}); ok {
		t.Fatal("an unreadable load was admitted")
	}
	if asked, half, ok := a.admit(url.Values{"giver": {"http://giver"}, "from": {"30"}, "half": {"45"}}); !asked || half != 45 || ok {
		t.Fatal("a half that leaves the taker over its target and hotter than its giver was admitted")
	}
	if asked, half, ok := a.admit(url.Values{"giver": {"http://giver"}, "from": {"80"}, "half": {"20"}}); !asked || half != 20 || !ok {
		t.Fatal("a fitting half was refused")
	}
}

func TestAnAskRelievesItsMachineOnlyForLoad(t *testing.T) {
	for signal, relief := range map[string]bool{"writes": true, "cpu": true, "queue": true, "items": false, "mem": false, "disk": false} {
		if got := (scaleAsk{Signal: signal}).relieves(); got != relief {
			t.Errorf("signal %s relieves %v", signal, got)
		}
	}
	if !(scaleAsk{Reason: autoscale.ReasonHostPressure}).relieves() {
		t.Error("host pressure does not relieve")
	}
}
