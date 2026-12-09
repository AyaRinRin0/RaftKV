// Package config loads and validates per-node configuration.
package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
)

// Peer describes another node in the cluster.
type Peer struct {
	ID       string `json:"id"`
	HTTPAddr string `json:"http_addr"`
	RPCAddr  string `json:"rpc_addr"`
}

// Config is the configuration of a single node.
type Config struct {
	ID                string `json:"id"`
	HTTPAddr          string `json:"http_addr"`
	RPCAddr           string `json:"rpc_addr"`
	DataDir           string `json:"data_dir"`
	EnableAdmin       bool   `json:"enable_admin"`
	SnapshotThreshold int    `json:"snapshot_threshold"`
	Peers             []Peer `json:"peers"`
}

// Load reads a JSON config file, rejects unknown fields and validates it.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("parse config %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config %s: %w", path, err)
	}
	return &cfg, nil
}

// Validate checks required fields, duplicate peer IDs and self consistency.
func (c *Config) Validate() error {
	if c.ID == "" {
		return fmt.Errorf("id is required")
	}
	if c.HTTPAddr == "" {
		return fmt.Errorf("http_addr is required")
	}
	if c.RPCAddr == "" {
		return fmt.Errorf("rpc_addr is required")
	}
	if c.DataDir == "" {
		return fmt.Errorf("data_dir is required")
	}
	if len(c.Peers) == 0 {
		return fmt.Errorf("peers is required")
	}

	seen := make(map[string]bool, len(c.Peers))
	selfFound := false
	for _, p := range c.Peers {
		if p.ID == "" || p.HTTPAddr == "" || p.RPCAddr == "" {
			return fmt.Errorf("peer %q must have id, http_addr and rpc_addr", p.ID)
		}
		if seen[p.ID] {
			return fmt.Errorf("duplicate peer id %q", p.ID)
		}
		seen[p.ID] = true
		if p.ID == c.ID {
			selfFound = true
			// The advertised address in peers may differ from the bind address
			// (for example 0.0.0.0 inside Docker vs localhost for clients).
		}
	}
	if !selfFound {
		return fmt.Errorf("peers must include this node %q", c.ID)
	}
	return nil
}

// PeerByID returns the peer with the given ID.
func (c *Config) PeerByID(id string) (Peer, bool) {
	for _, p := range c.Peers {
		if p.ID == id {
			return p, true
		}
	}
	return Peer{}, false
}
