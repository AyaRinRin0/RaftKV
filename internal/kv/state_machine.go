package kv

import (
	"encoding/json"

	"raftkv/internal/transport"
)

// stateSnapshot is the data stored by Raft during log compaction.
type stateSnapshot struct {
	Data     map[string]string  `json:"data"`
	Sessions map[string]session `json:"sessions"`
}

// Apply implements raft.StateMachine. Commands are deterministic and deduped
// by (clientID, requestID).
func (s *Server) Apply(entry transport.LogEntry) {
	if len(entry.Command) == 0 {
		return // Raft leader no-op
	}

	var cmd Command
	if err := json.Unmarshal(entry.Command, &cmd); err != nil {
		s.logger.Error("decode replicated command", "index", entry.Index, "err", err)
		return
	}

	s.mu.Lock()
	response := s.applyLocked(entry.Index, cmd)
	result := appliedResult{ClientID: cmd.ClientID, RequestID: cmd.RequestID, Response: response}
	if waiter, ok := s.waiters[entry.Index]; ok {
		waiter <- result
		delete(s.waiters, entry.Index)
	} else {
		s.results[entry.Index] = result
		s.trimResultsLocked(entry.Index)
	}
	s.mu.Unlock()
}

// applyLocked executes one command. The caller holds s.mu.
func (s *Server) applyLocked(index int, cmd Command) Response {
	if cmd.ClientID != "" && cmd.RequestID != 0 {
		if cached, ok := s.lookupSessionLocked(cmd.ClientID, cmd.RequestID); ok {
			s.dedupHits.Add(1)
			return cached
		}
	}

	response := Response{OK: true, Index: index}
	switch cmd.Op {
	case "put":
		s.puts.Add(1)
		s.data[cmd.Key] = cmd.Value
	case "get":
		s.gets.Add(1)
		value, found := s.data[cmd.Key]
		response.Value = value
		response.Found = found
	case "delete":
		s.deletes.Add(1)
		delete(s.data, cmd.Key)
	default:
		s.applyErrors.Add(1)
		response.OK = false
		response.Error = "unknown op"
	}

	if response.OK && cmd.ClientID != "" && cmd.RequestID != 0 {
		s.storeSessionLocked(cmd.ClientID, cmd.RequestID, response)
	}
	return response
}

// Snapshot implements raft.StateMachine.
func (s *Server) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	snapshot := stateSnapshot{
		Data:     make(map[string]string, len(s.data)),
		Sessions: make(map[string]session, len(s.sessions)),
	}
	for key, value := range s.data {
		snapshot.Data[key] = value
	}
	for clientID, sess := range s.sessions {
		snapshot.Sessions[clientID] = sess
	}
	return json.Marshal(snapshot)
}

// Restore implements raft.StateMachine.
func (s *Server) Restore(data []byte) error {
	if len(data) == 0 {
		s.mu.Lock()
		s.data = make(map[string]string)
		s.sessions = make(map[string]session)
		s.mu.Unlock()
		return nil
	}

	var snapshot stateSnapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return err
	}
	if snapshot.Data == nil {
		snapshot.Data = make(map[string]string)
	}
	if snapshot.Sessions == nil {
		snapshot.Sessions = make(map[string]session)
	}

	s.mu.Lock()
	s.data = snapshot.Data
	s.sessions = snapshot.Sessions
	s.mu.Unlock()
	return nil
}
