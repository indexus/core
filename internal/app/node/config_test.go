package node

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func configurationFile(t *testing.T, mutate func(map[string]any)) string {
	t.Helper()
	document := map[string]any{
		"storage":  map[string]any{"path": "data/backup"},
		"identity": map[string]any{"name": "AAAAAAAAAAAAAAAB", "network": "test-network", "cluster": "test-cluster", "issuer": "http://127.0.0.1:22000"},
		"network":  map[string]any{"listen": "127.0.0.1:21000", "monitoring": "127.0.0.1:19000", "advertise": []string{"127.0.0.1"}},
	}
	if mutate != nil {
		mutate(document)
	}
	raw, err := json.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "node.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}
func TestConfigurationHasOneSourceAndPreservesDistinctIdentities(t *testing.T) {
	t.Setenv("INDEXUS_CLUSTER", "wrong")
	t.Setenv("INDEXUS_MEM_REFUSE_PCT", "1")
	t.Setenv("INDEXUS_TOPOLOGY", "http://wrong:21000")
	path := configurationFile(t, nil)
	config, err := parseConfig([]string{"serve", "-config", path})
	if err != nil {
		t.Fatal(err)
	}
	if !config.RequireAuth || config.CreateCluster || config.InitializeOnly || config.ClusterID != "test-cluster" || config.NetworkID != "test-network" || config.MemoryRefuse != 60 || len(config.Bootstraps) != 0 {
		t.Fatalf("incorrect production config: %+v", config)
	}
	if config.Storage != filepath.Join(filepath.Dir(path), "data/backup") || config.NodeKeyPath != filepath.Join(filepath.Dir(path), "data/node.ed25519") {
		t.Fatal("paths depend on working directory")
	}
	if config.StorageMemory != 0 {
		t.Fatalf("storage memory without the setting: %d", config.StorageMemory)
	}
	sized, err := parseConfig([]string{"serve", "-config", configurationFile(t, func(m map[string]any) {
		m["storage"].(map[string]any)["memory_bytes"] = 512 << 20
	})})
	if err != nil || sized.StorageMemory != 512<<20 {
		t.Fatalf("storage.memory_bytes: %d %v", sized.StorageMemory, err)
	}
	init, err := parseConfig([]string{"init", "-config", path})
	if err != nil || !init.CreateCluster || !init.InitializeOnly {
		t.Fatalf("init: %+v %v", init, err)
	}
	move, err := parseConfig([]string{"move", "-config", path, "-from", "https://127.0.0.1:21001"})
	if err != nil || move.MoveFrom == "" || move.CreateCluster {
		t.Fatalf("move: %+v %v", move, err)
	}
}
func TestInvalidConfigurationFailsClosed(t *testing.T) {
	for name, mutate := range map[string]func(map[string]any){
		"unknown knob":    func(m map[string]any) { m["delegation"] = 5000 },
		"no trust":        func(m map[string]any) { delete(m["identity"].(map[string]any), "issuer") },
		"negative budget": func(m map[string]any) { m["limits"] = map[string]any{"data_bytes": -1} },
		"unsafe memory":   func(m map[string]any) { m["limits"] = map[string]any{"memory_refuse_pct": 101} },
		"tiny store":      func(m map[string]any) { m["storage"].(map[string]any)["memory_bytes"] = 1 << 20 },
		"bad listen":      func(m map[string]any) { m["network"].(map[string]any)["listen"] = "127.0.0.1:0" },
		"credentials in discovery": func(m map[string]any) {
			m["network"].(map[string]any)["bootstrap"] = []string{"http://secret@host:21000"}
		},
		"path in discovery": func(m map[string]any) {
			m["network"].(map[string]any)["bootstrap"] = []string{"http://host:21000/item"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := loadConfig(configurationFile(t, mutate)); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
	path := configurationFile(t, nil)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.WriteString(" {}")
	f.Close()
	if _, err := loadConfig(path); err == nil {
		t.Fatal("multiple JSON objects accepted")
	}
	for _, args := range [][]string{{"-delegation", "5000"}, {"serve", "-createCluster"}, {"move", "-config", configurationFile(t, nil)}, {"unknown"}} {
		if _, err := parseConfig(args); err == nil {
			t.Fatalf("invalid invocation accepted: %v", args)
		}
	}
}
func TestDiscoveryUsesTheSameOriginsForPeersAndAuthority(t *testing.T) {
	path := configurationFile(t, func(m map[string]any) {
		m["network"].(map[string]any)["bootstrap"] = []string{"https://[::1]:21005/", "http://127.0.0.1:21006"}
	})
	config, err := loadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(config.Bootstraps) != 2 || config.Bootstraps[0].Port() != 21005 || !strings.Contains(config.TopologyEndpoints, "https://[::1]:21005") {
		t.Fatal("discovery disagrees with authority endpoints")
	}
	if _, err := parseConfig([]string{"init", "-config", path}); err == nil {
		t.Fatal("genesis accepted alongside bootstrap")
	}
}
