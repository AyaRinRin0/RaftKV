package config

import (
	"path/filepath"
	"testing"
)

func TestLoadShippedConfigs(t *testing.T) {
	for _, name := range []string{"node1.json", "node2.json", "node3.json"} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(filepath.Join("..", "..", "configs", name))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.ID == "" {
				t.Fatal("ID is empty")
			}
			if len(cfg.Peers) != 3 {
				t.Fatalf("peers = %d, want 3", len(cfg.Peers))
			}
			if cfg.SnapshotThreshold != 100 {
				t.Fatalf("snapshot_threshold = %d, want 100", cfg.SnapshotThreshold)
			}
			self, ok := cfg.PeerByID(cfg.ID)
			if !ok {
				t.Fatalf("self %q not in peers", cfg.ID)
			}
			if self.HTTPAddr != cfg.HTTPAddr {
				t.Fatalf("self http_addr = %q, want %q", self.HTTPAddr, cfg.HTTPAddr)
			}
		})
	}
}

func TestLoadDeployConfigs(t *testing.T) {
	for _, name := range []string{"node1.json", "node2.json", "node3.json"} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(filepath.Join("..", "..", "deploy", "configs", name))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if !cfg.EnableAdmin {
				t.Fatal("deploy config should enable admin for the demo")
			}
			if len(cfg.Peers) != 3 {
				t.Fatalf("peers = %d, want 3", len(cfg.Peers))
			}
			if cfg.SnapshotThreshold != 100 {
				t.Fatalf("snapshot_threshold = %d, want 100", cfg.SnapshotThreshold)
			}
		})
	}
}

func TestLoadFiveNodeConfigs(t *testing.T) {
	for _, name := range []string{"node1.json", "node2.json", "node3.json", "node4.json", "node5.json"} {
		t.Run(name, func(t *testing.T) {
			cfg, err := Load(filepath.Join("..", "..", "configs5", name))
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if len(cfg.Peers) != 5 {
				t.Fatalf("peers = %d, want 5", len(cfg.Peers))
			}
			if cfg.SnapshotThreshold != 100 {
				t.Fatalf("snapshot_threshold = %d, want 100", cfg.SnapshotThreshold)
			}
		})
	}
}

func TestValidateRejectsMissingSelf(t *testing.T) {
	cfg := &Config{
		ID:       "n1",
		HTTPAddr: "127.0.0.1:8001",
		RPCAddr:  "127.0.0.1:9001",
		DataDir:  "data/n1",
		Peers: []Peer{
			{ID: "n2", HTTPAddr: "127.0.0.1:8002", RPCAddr: "127.0.0.1:9002"},
		},
	}
	if err := cfg.Validate(); err == nil {
		t.Fatal("expected validation error when peers omit self")
	}
}

func TestValidateAllowsBindAndAdvertiseDifference(t *testing.T) {
	cfg := &Config{
		ID:       "n1",
		HTTPAddr: "0.0.0.0:8001",
		RPCAddr:  "0.0.0.0:9001",
		DataDir:  "/data/n1",
		Peers: []Peer{
			{ID: "n1", HTTPAddr: "localhost:8001", RPCAddr: "n1:9001"},
			{ID: "n2", HTTPAddr: "localhost:8002", RPCAddr: "n2:9002"},
		},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}
