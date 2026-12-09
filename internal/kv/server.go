// Package kv implements the replicated key-value service on top of Raft.
package kv

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"

	"raftkv/internal/raft"
)

// resultWindow bounds how many applied results are retained for late waiters.
const resultWindow = 1024

var (
	// ErrRetry means the proposal at the awaited index was overwritten by a
	// different client request (leadership changed). The caller should retry.
	ErrRetry = errors.New("kv: proposal overwritten; retry")
	// ErrInvalidKey means the request did not carry a key.
	ErrInvalidKey = errors.New("kv: key is required")
	// ErrNoNode means SetNode has not been called yet.
	ErrNoNode = errors.New("kv: raft node is not set")
)

// Command is the replicated command applied by the state machine.
type Command struct {
	Op        string `json:"op"`
	Key       string `json:"key,omitempty"`
	Value     string `json:"value,omitempty"`
	ClientID  string `json:"client_id,omitempty"`
	RequestID uint64 `json:"request_id,omitempty"`
}

// Response is the result of applying one command.
type Response struct {
	OK    bool   `json:"ok"`
	Value string `json:"value,omitempty"`
	Found bool   `json:"found,omitempty"`
	Index int    `json:"index,omitempty"`
	Error string `json:"error,omitempty"`
}

type appliedResult struct {
	ClientID  string
	RequestID uint64
	Response  Response
}

// Metrics are process-local counters exposed by /metrics.
type Metrics struct {
	Puts        int64
	Gets        int64
	Deletes     int64
	DedupHits   int64
	ApplyErrors int64
}

// Server is both the KV state machine and the client-facing service. It is
// passed to raft.NewNode as the StateMachine, then wired back to the node with
// SetNode before Start.
type Server struct {
	node   *raft.Node
	logger *slog.Logger

	mu       sync.Mutex
	data     map[string]string
	sessions map[string]session
	waiters  map[int]chan appliedResult
	results  map[int]appliedResult

	puts        atomic.Int64
	gets        atomic.Int64
	deletes     atomic.Int64
	dedupHits   atomic.Int64
	applyErrors atomic.Int64
}

// NewServer returns an empty KV service.
func NewServer() *Server {
	return &Server{
		logger:   slog.Default().With("component", "kv"),
		data:     make(map[string]string),
		sessions: make(map[string]session),
		waiters:  make(map[int]chan appliedResult),
		results:  make(map[int]appliedResult),
	}
}

// SetNode wires the Raft node used for proposals. Call it once before Start.
func (s *Server) SetNode(node *raft.Node) { s.node = node }

// Metrics returns process-local counters for /metrics.
func (s *Server) Metrics() Metrics {
	return Metrics{
		Puts:        s.puts.Load(),
		Gets:        s.gets.Load(),
		Deletes:     s.deletes.Load(),
		DedupHits:   s.dedupHits.Load(),
		ApplyErrors: s.applyErrors.Load(),
	}
}

// Put writes or overwrites key.
func (s *Server) Put(ctx context.Context, key, value, clientID string, requestID uint64) (Response, error) {
	if key == "" {
		return Response{}, ErrInvalidKey
	}
	return s.propose(ctx, Command{
		Op: "put", Key: key, Value: value, ClientID: clientID, RequestID: requestID,
	})
}

// Get reads key through ReadIndex, then reads the locally applied state at a
// point at least as new as the confirmed commit index. It does not write a log
// entry, so polling reads no longer grow the log.
func (s *Server) Get(ctx context.Context, key, clientID string, requestID uint64) (Response, error) {
	if key == "" {
		return Response{}, ErrInvalidKey
	}
	if s.node == nil {
		return Response{}, ErrNoNode
	}

	index, err := s.node.ReadIndex(ctx)
	if err != nil {
		return Response{}, err
	}

	s.mu.Lock()
	value, found := s.data[key]
	s.mu.Unlock()

	s.gets.Add(1)
	return Response{OK: true, Value: value, Found: found, Index: index}, nil
}

// Delete removes key. Deleting a missing key succeeds.
func (s *Server) Delete(ctx context.Context, key, clientID string, requestID uint64) (Response, error) {
	if key == "" {
		return Response{}, ErrInvalidKey
	}
	return s.propose(ctx, Command{
		Op: "delete", Key: key, ClientID: clientID, RequestID: requestID,
	})
}

// List returns keys with the given prefix from the locally applied state. It
// is intended for console display and is not a linearizable read.
func (s *Server) List(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	keys := make([]string, 0, len(s.data))
	for key := range s.data {
		if len(prefix) == 0 || len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			keys = append(keys, key)
		}
	}
	sortStrings(keys)
	return keys
}

func (s *Server) propose(ctx context.Context, cmd Command) (Response, error) {
	if s.node == nil {
		return Response{}, ErrNoNode
	}
	raw, err := json.Marshal(cmd)
	if err != nil {
		return Response{}, err
	}

	index, _, err := s.node.Propose(raw)
	if err != nil {
		return Response{}, err
	}
	return s.waitForResult(ctx, index, cmd.ClientID, cmd.RequestID)
}

func (s *Server) waitForResult(ctx context.Context, index int, clientID string, requestID uint64) (Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	s.mu.Lock()
	if result, ok := s.results[index]; ok {
		delete(s.results, index)
		s.mu.Unlock()
		return checkResult(result, clientID, requestID)
	}

	waiter := make(chan appliedResult, 1)
	s.waiters[index] = waiter
	s.mu.Unlock()

	select {
	case result := <-waiter:
		return checkResult(result, clientID, requestID)
	case <-ctx.Done():
		s.mu.Lock()
		if s.waiters[index] == waiter {
			delete(s.waiters, index)
		}
		// The apply loop may have delivered the result as the context fired.
		select {
		case result := <-waiter:
			s.mu.Unlock()
			return checkResult(result, clientID, requestID)
		default:
		}
		s.mu.Unlock()
		return Response{}, ctx.Err()
	}
}

func checkResult(result appliedResult, clientID string, requestID uint64) (Response, error) {
	if result.ClientID != clientID || result.RequestID != requestID {
		return Response{}, ErrRetry
	}
	return result.Response, nil
}

func (s *Server) trimResultsLocked(index int) {
	cutoff := index - resultWindow
	if cutoff <= 0 {
		return
	}
	for idx := range s.results {
		if idx < cutoff {
			delete(s.results, idx)
		}
	}
}
