// Package api exposes the node's HTTP API. W2 wires /status to the Raft node;
// KV handlers are still placeholders until I3.
package api

import (
	"encoding/json"
	"net/http"

	"raftkv/internal/config"
	"raftkv/internal/raft"
)

// Server owns the HTTP handlers for one node.
type Server struct {
	cfg  *config.Config
	node *raft.Node
}

// New creates an API server for the given node config and Raft node.
func New(cfg *config.Config, node *raft.Node) *Server {
	return &Server{cfg: cfg, node: node}
}

// Handler returns the HTTP router.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /status", s.handleStatus)

	// KV and admin routes are registered early so the interface is stable;
	// they return 501 until the KV layer lands in I3/I4.
	mux.HandleFunc("GET /kv", s.handleNotImplemented)
	mux.HandleFunc("GET /kv/{key}", s.handleNotImplemented)
	mux.HandleFunc("PUT /kv/{key}", s.handleNotImplemented)
	mux.HandleFunc("DELETE /kv/{key}", s.handleNotImplemented)
	mux.HandleFunc("POST /admin/kill", s.handleNotImplemented)
	mux.HandleFunc("POST /admin/partition", s.handleNotImplemented)
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type peerStatus struct {
	ID        string `json:"id"`
	Reachable bool   `json:"reachable"`
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st := s.node.Status()

	peers := make([]peerStatus, 0, len(s.cfg.Peers)-1)
	for _, p := range s.cfg.Peers {
		if p.ID == s.cfg.ID {
			continue
		}
		// Reachability is filled in once log replication tracks per-peer
		// progress; until then report false rather than guessing.
		peers = append(peers, peerStatus{ID: p.ID})
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"node":              st.ID,
		"role":              st.Role,
		"term":              st.Term,
		"commitIndex":       st.CommitIndex,
		"lastApplied":       st.LastApplied,
		"lastLogIndex":      st.LastLogIndex,
		"lastLogTerm":       st.LastLogTerm,
		"baseIndex":         st.BaseIndex,
		"lastSnapshotIndex": st.LastSnapshotIndex,
		"leader":            st.LeaderID,
		"peers":             peers,
	})
}

func (s *Server) handleNotImplemented(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusNotImplemented, map[string]any{
		"ok":    false,
		"error": "not implemented yet",
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
