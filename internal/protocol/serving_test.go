package protocol

import (
	"testing"
)

func TestShadowVnodeExcludedFromXOR(t *testing.T) {
	shadow := &VNode{ID: []byte{1}, Name: "J", State: VNodeShadow}
	if shadow.ParticipatesInXOR() {
		t.Fatal("SHADOW must not participate in owner()")
	}
}

func TestForwardOnlyDoesNotServeResidual(t *testing.T) {
	v := &VNode{Name: "D", State: VNodeForwardOnly}
	if v.ParticipatesInXOR() {
		t.Fatal("FORWARD_ONLY is not V_active")
	}
}
