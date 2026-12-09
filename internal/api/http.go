// Package api exposes the node's HTTP API: KV operations, health and status.
package api

import (
	"context"
	"crypto/rand"
	"embed"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"strconv"
	"strings"
	"time"

	"raftkv/internal/config"
	"raftkv/internal/kv"
	"raftkv/internal/raft"
)

//go:embed static
var staticFiles embed.FS

const (
	clientIDHeader  = "X-Client-ID"
	requestIDHeader = "X-Request-ID"

	kvRequestTimeout = 5 * time.Second
	maxBodyBytes     = 1 << 20 // 1 MiB
)

// StatusSource provides a snapshot of the Raft node state.
type StatusSource interface {
	Status() raft.Status
}

// KVService is the client-facing KV service.
type KVService interface {
	Put(ctx context.Context, key, value, clientID string, requestID uint64) (kv.Response, error)
	Get(ctx context.Context, key, clientID string, requestID uint64) (kv.Response, error)
	Delete(ctx context.Context, key, clientID string, requestID uint64) (kv.Response, error)
	List(prefix string) []string
}

// Server owns the HTTP handlers for one node.
type Server struct {
	cfg     *config.Config
	status  StatusSource
	service KVService
	kill    func()
}

// New creates an API server for the given node config, Raft status source and
// KV service.
func New(cfg *config.Config, status StatusSource, service KVService) *Server {
	return &Server{cfg: cfg, status: status, service: service}
}

// SetKillFunc installs the callback used by POST /admin/kill. Without it the
// endpoint returns 503 even when admin mode is enabled.
func (s *Server) SetKillFunc(kill func()) { s.kill = kill }

// Handler returns the HTTP router.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /metrics", s.handleMetrics)

	mux.HandleFunc("GET /kv", s.handleList)
	mux.HandleFunc("GET /kv/{key...}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key...}", s.handlePut)
	mux.HandleFunc("DELETE /kv/{key...}", s.handleDelete)

	if staticRoot, err := fs.Sub(staticFiles, "static"); err == nil {
		mux.Handle("GET /", http.FileServer(http.FS(staticRoot)))
	}

	// Keep disabled admin routes invisible without shadowing the console.
	for _, method := range []string{"GET", "POST", "PUT", "DELETE"} {
		mux.HandleFunc(method+" /admin/", http.NotFound)
	}
	if s.cfg.EnableAdmin {
		mux.HandleFunc("POST /admin/kill", s.handleKill)
		mux.HandleFunc("POST /admin/partition", s.handleNotImplemented)
	}
	return withCORS(mux)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

type peerStatus struct {
	ID        string `json:"id"`
	Reachable bool   `json:"reachable"`
	Known     bool   `json:"known"`
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st := s.status.Status()

	peers := make([]peerStatus, 0, len(s.cfg.Peers)-1)
	if len(st.Peers) > 0 {
		for _, peer := range st.Peers {
			peers = append(peers, peerStatus{
				ID:        peer.ID,
				Reachable: peer.Reachable,
				Known:     peer.Known,
			})
		}
	} else {
		for _, p := range s.cfg.Peers {
			if p.ID == s.cfg.ID {
				continue
			}
			peers = append(peers, peerStatus{ID: p.ID})
		}
	}

	leaderAddr := ""
	if st.LeaderID != "" && s.cfg != nil {
		if peer, ok := s.cfg.PeerByID(st.LeaderID); ok {
			leaderAddr = peer.HTTPAddr
		}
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
		"leaderAddr":        leaderAddr,
		"peers":             peers,
	})
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "key is required"})
		return
	}

	var payload struct {
		Value string `json:"value"`
	}
	body := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	decoder := json.NewDecoder(body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "invalid json body"})
		return
	}

	clientID, requestID := requestIdentity(r)
	ctx, cancel := context.WithTimeout(r.Context(), kvRequestTimeout)
	defer cancel()

	response, err := s.service.Put(ctx, key, payload.Value, clientID, requestID)
	if err != nil {
		s.writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "index": response.Index})
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "key is required"})
		return
	}

	clientID, requestID := requestIdentity(r)
	ctx, cancel := context.WithTimeout(r.Context(), kvRequestTimeout)
	defer cancel()

	response, err := s.service.Get(ctx, key, clientID, requestID)
	if err != nil {
		s.writeServiceError(w, err)
		return
	}
	if !response.Found {
		writeJSON(w, http.StatusNotFound, map[string]any{"ok": false, "error": "key not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "value": response.Value, "index": response.Index,
	})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "key is required"})
		return
	}

	clientID, requestID := requestIdentity(r)
	ctx, cancel := context.WithTimeout(r.Context(), kvRequestTimeout)
	defer cancel()

	response, err := s.service.Delete(ctx, key, clientID, requestID)
	if err != nil {
		s.writeServiceError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "index": response.Index})
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	keys := s.service.List(r.URL.Query().Get("prefix"))
	if keys == nil {
		keys = []string{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "keys": keys})
}

func (s *Server) writeServiceError(w http.ResponseWriter, err error) {
	var notLeader *raft.NotLeaderError
	if errors.As(err, &notLeader) {
		leaderAddr := ""
		if s.cfg != nil {
			if peer, ok := s.cfg.PeerByID(notLeader.LeaderID); ok {
				leaderAddr = peer.HTTPAddr
			}
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok":         false,
			"error":      "not leader",
			"leader":     notLeader.LeaderID,
			"leaderAddr": leaderAddr,
		})
		return
	}

	switch {
	case errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusGatewayTimeout, map[string]any{"ok": false, "error": "timeout"})
	case errors.Is(err, kv.ErrRetry):
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"ok": false, "error": "retry"})
	case errors.Is(err, kv.ErrInvalidKey):
		writeJSON(w, http.StatusBadRequest, map[string]any{"ok": false, "error": "key is required"})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]any{"ok": false, "error": "internal error"})
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	st := s.status.Status()
	var b strings.Builder

	help := func(name, description, kind string) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", name, description, name, kind)
	}

	help("raftkv_raft_term", "Current Raft term", "gauge")
	fmt.Fprintf(&b, "raftkv_raft_term %d\n", st.Term)

	help("raftkv_raft_role", "Current Raft role (1 for the active role)", "gauge")
	for _, role := range []string{"follower", "candidate", "leader"} {
		value := 0
		if st.Role == role {
			value = 1
		}
		fmt.Fprintf(&b, "raftkv_raft_role{role=%q} %d\n", role, value)
	}

	gauges := []struct {
		name  string
		help  string
		value int
	}{
		{"raftkv_raft_commit_index", "Committed log index", st.CommitIndex},
		{"raftkv_raft_last_applied", "Last applied log index", st.LastApplied},
		{"raftkv_raft_last_log_index", "Last log index", st.LastLogIndex},
		{"raftkv_raft_base_index", "Snapshot base index", st.BaseIndex},
		{"raftkv_raft_snapshot_index", "Last snapshot index", st.LastSnapshotIndex},
	}
	for _, gauge := range gauges {
		help(gauge.name, gauge.help, "gauge")
		fmt.Fprintf(&b, "%s %d\n", gauge.name, gauge.value)
	}

	help("raftkv_peer_reachable", "Whether the peer was recently heard from", "gauge")
	help("raftkv_peer_known", "Whether this node has any contact with the peer", "gauge")
	for _, peer := range st.Peers {
		reachable, known := 0, 0
		if peer.Reachable {
			reachable = 1
		}
		if peer.Known {
			known = 1
		}
		fmt.Fprintf(&b, "raftkv_peer_reachable{peer=%q} %d\n", peer.ID, reachable)
		fmt.Fprintf(&b, "raftkv_peer_known{peer=%q} %d\n", peer.ID, known)
	}

	if metrics, ok := s.status.(interface{ Metrics() raft.Metrics }); ok {
		m := metrics.Metrics()
		counters := []struct {
			name  string
			help  string
			value int64
		}{
			{"raftkv_raft_elections_total", "Elections started", m.Elections},
			{"raftkv_raft_leader_changes_total", "Times this node became leader", m.LeaderChanges},
			{"raftkv_raft_snapshots_total", "Snapshots created", m.Snapshots},
			{"raftkv_raft_install_snapshots_total", "Snapshots installed", m.InstallSnapshots},
			{"raftkv_raft_append_entries_total", "AppendEntries RPCs received", m.AppendEntriesCalls},
		}
		for _, counter := range counters {
			help(counter.name, counter.help, "counter")
			fmt.Fprintf(&b, "%s %d\n", counter.name, counter.value)
		}
	}

	if metrics, ok := s.service.(interface{ Metrics() kv.Metrics }); ok {
		m := metrics.Metrics()
		counters := []struct {
			name  string
			help  string
			value int64
		}{
			{"raftkv_kv_puts_total", "Applied put commands", m.Puts},
			{"raftkv_kv_gets_total", "Applied get commands", m.Gets},
			{"raftkv_kv_deletes_total", "Applied delete commands", m.Deletes},
			{"raftkv_kv_dedup_hits_total", "Duplicate requests served from session cache", m.DedupHits},
			{"raftkv_kv_apply_errors_total", "Commands rejected by the state machine", m.ApplyErrors},
		}
		for _, counter := range counters {
			help(counter.name, counter.help, "counter")
			fmt.Fprintf(&b, "%s %d\n", counter.name, counter.value)
		}
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}

func (s *Server) handleKill(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.EnableAdmin || s.kill == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ok": false, "error": "admin kill is not configured",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "message": "node is shutting down",
	})
	s.kill()
}

func (s *Server) handleNotImplemented(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusNotImplemented, map[string]any{
		"ok": false, "error": "not implemented yet",
	})
}

// withCORS allows the demo console to call a different node (for example a
// follower redirecting a write to the leader). The console is a local demo
// UI; production deployments should restrict origins.
func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Methods", "GET, PUT, DELETE, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, X-Client-ID, X-Request-ID")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// requestIdentity reads the retry identity from headers. If a header is
// missing it generates a fresh value, so dedup only applies to clients that
// deliberately reuse both headers across retries.
func requestIdentity(r *http.Request) (clientID string, requestID uint64) {
	clientID = strings.TrimSpace(r.Header.Get(clientIDHeader))
	if clientID == "" {
		clientID = randomClientID()
	}

	if raw := strings.TrimSpace(r.Header.Get(requestIDHeader)); raw != "" {
		if parsed, err := strconv.ParseUint(raw, 10, 64); err == nil {
			requestID = parsed
		}
	}
	if requestID == 0 {
		requestID = randomRequestID()
	}
	return clientID, requestID
}

func randomClientID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("client-%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf[:])
}

func randomRequestID() uint64 {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return uint64(time.Now().UnixNano())
	}
	id := binary.BigEndian.Uint64(buf[:])
	if id == 0 {
		id = 1
	}
	return id
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
