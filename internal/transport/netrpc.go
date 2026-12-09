package transport

import (
	"fmt"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// RPCServer serves the Raft Handler over net/rpc.
type RPCServer struct {
	ln  net.Listener
	srv *rpc.Server
}

// NewRPCServer listens on addr and serves Raft RPCs until Close is called.
func NewRPCServer(addr string, handler Handler) (*RPCServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", addr, err)
	}

	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &rpcService{handler: handler}); err != nil {
		_ = ln.Close()
		return nil, fmt.Errorf("register raft rpc service: %w", err)
	}

	go func() {
		// Accept blocks until the listener is closed during shutdown.
		srv.Accept(ln)
	}()

	return &RPCServer{ln: ln, srv: srv}, nil
}

// Addr returns the actual listen address, useful when binding port 0 in tests.
func (s *RPCServer) Addr() string { return s.ln.Addr().String() }

// Close stops accepting new RPCs.
func (s *RPCServer) Close() error { return s.ln.Close() }

type rpcService struct {
	handler Handler
}

func (s *rpcService) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) error {
	*reply = s.handler.RequestVote(args)
	return nil
}

func (s *rpcService) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) error {
	*reply = s.handler.AppendEntries(args)
	return nil
}

func (s *rpcService) InstallSnapshot(args InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	*reply = s.handler.InstallSnapshot(args)
	return nil
}

// RPCTransport calls peers over net/rpc. Each call dials the peer, which is
// simple and adequate for a course prototype; W3 can add connection reuse.
type RPCTransport struct {
	mu      sync.RWMutex
	addrs   map[string]string
	timeout time.Duration
}

// NewRPCTransport builds a transport from peer ID to RPC address.
func NewRPCTransport(addrs map[string]string, timeout time.Duration) *RPCTransport {
	if timeout <= 0 {
		timeout = 500 * time.Millisecond
	}
	copied := make(map[string]string, len(addrs))
	for id, addr := range addrs {
		copied[id] = addr
	}
	return &RPCTransport{addrs: copied, timeout: timeout}
}

// RequestVote sends a vote request to peerID.
func (t *RPCTransport) RequestVote(peerID string, args RequestVoteArgs) (RequestVoteReply, error) {
	var reply RequestVoteReply
	err := t.call(peerID, "Raft.RequestVote", args, &reply)
	return reply, err
}

// AppendEntries sends a heartbeat or log entries to peerID.
func (t *RPCTransport) AppendEntries(peerID string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	var reply AppendEntriesReply
	err := t.call(peerID, "Raft.AppendEntries", args, &reply)
	return reply, err
}

// InstallSnapshot sends a snapshot to peerID.
func (t *RPCTransport) InstallSnapshot(peerID string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	var reply InstallSnapshotReply
	err := t.call(peerID, "Raft.InstallSnapshot", args, &reply)
	return reply, err
}

func (t *RPCTransport) call(peerID, method string, args, reply any) error {
	t.mu.RLock()
	addr, ok := t.addrs[peerID]
	t.mu.RUnlock()
	if !ok {
		return fmt.Errorf("%w: %s", ErrPeerNotFound, peerID)
	}

	conn, err := net.DialTimeout("tcp", addr, t.timeout)
	if err != nil {
		return fmt.Errorf("dial %s (%s): %w", peerID, addr, err)
	}
	client := rpc.NewClient(conn)
	defer client.Close()

	call := client.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case done := <-call.Done:
		return done.Error
	case <-time.After(t.timeout):
		return fmt.Errorf("rpc %s to %s: timeout after %s", method, peerID, t.timeout)
	}
}
