// Package api exposes the node's HTTP API: KV operations, health and status.
package api

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"raftkv/internal/config"
	"raftkv/internal/kv"
	"raftkv/internal/raft"
)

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
}

// New creates an API server for the given node config, Raft status source and
// KV service.
func New(cfg *config.Config, status StatusSource, service KVService) *Server {
	return &Server{cfg: cfg, status: status, service: service}
}

// Handler returns the HTTP router.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /status", s.handleStatus)

	mux.HandleFunc("GET /kv", s.handleList)
	mux.HandleFunc("GET /kv/{key}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	mux.HandleFunc("DELETE /kv/{key}", s.handleDelete)

	// Admin endpoints are wired in W8 behind --enable-admin.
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
	st := s.status.Status()

	peers := make([]peerStatus, 0, len(s.cfg.Peers)-1)
	for _, p := range s.cfg.Peers {
		if p.ID == s.cfg.ID {
			continue
		}
		// Reachability is filled in once per-peer progress is tracked.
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

func (s *Server) handleNotImplemented(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusNotImplemented, map[string]any{
		"ok": false, "error": "not implemented yet",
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
