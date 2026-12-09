package kv

import "sort"

// session records the last request handled for a client. A retry with the same
// or an older requestID returns the cached response instead of re-executing.
type session struct {
	LastRequestID uint64   `json:"last_request_id"`
	LastResponse  Response `json:"last_response"`
}

func (s *Server) lookupSessionLocked(clientID string, requestID uint64) (Response, bool) {
	sess, ok := s.sessions[clientID]
	if !ok || requestID > sess.LastRequestID {
		return Response{}, false
	}
	return sess.LastResponse, true
}

func (s *Server) storeSessionLocked(clientID string, requestID uint64, response Response) {
	s.sessions[clientID] = session{
		LastRequestID: requestID,
		LastResponse:  response,
	}
}

func sortStrings(values []string) {
	sort.Strings(values)
}
