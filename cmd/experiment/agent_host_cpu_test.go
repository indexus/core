package main

import "testing"

func TestHostCPUCountsSystemWaitAndStealWithoutDoubleCountingGuests(t *testing.T) {
	var m hostCPUMeter
	if _, ok := m.observe("cpu 100 0 0 100 0 0 0 0 50 0\ncpu0 ignored"); ok {
		t.Fatal("one sample cannot measure a rate")
	}
	// 100 elapsed ticks, 40 idle: the rest includes wait/steal and guest CPU.
	raw := "cpu 120 0 10 140 10 0 0 20 70 0\ncpu0 ignored"
	if got, ok := m.observe(raw); !ok || got != 60 {
		t.Fatalf("host CPU=%v, valid=%v", got, ok)
	}
	if got, ok := m.observe(raw); !ok || got != 60 {
		t.Fatalf("same tick lost the latest rate: %v %v", got, ok)
	}
	if _, ok := m.observe("cpu 0 0 0 0"); ok {
		t.Fatal("reset counters are not a rate")
	}
	for _, raw := range []string{"", "cpu0 1 2 3 4", "cpu 1 invalid 3 4"} {
		if _, ok := m.observe(raw); ok {
			t.Fatalf("invalid aggregate accepted: %q", raw)
		}
	}
}
