package storage

import "testing"

// Two vnodes of one machine differ only by their port, whatever the scheme.
func TestMachineOfIgnoresSchemeAndPort(t *testing.T) {
	for host, want := range map[string]string{
		"10.77.0.187:19100":         "10.77.0.187",
		"https://10.77.0.187:35807": "10.77.0.187",
		"node-3":                    "node-3",
		"[::1]:21000":               "::1",
		"http://example.test":       "example.test",
	} {
		if got := machineOf(host); got != want {
			t.Errorf("machineOf(%q) = %q, want %q", host, got, want)
		}
	}
}
