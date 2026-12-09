// Package transport defines the RPC messages exchanged between Raft nodes and
// the transport abstraction used by the Raft core. Keeping the messages here
// lets tests swap the in-memory network for net/rpc without touching Raft.
package transport

import "errors"

// ErrPeerNotFound is returned when the destination node is not registered.
var ErrPeerNotFound = errors.New("transport: peer not found")

// ErrMessageDropped simulates a lost message in the in-memory network.
var ErrMessageDropped = errors.New("transport: message dropped")

// LogEntry is a single replicated log record.
type LogEntry struct {
	Term    int
	Index   int
	Command []byte
}

// RequestVoteArgs is sent by a candidate to request a vote.
type RequestVoteArgs struct {
	Term         int
	CandidateID  string
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply is the response to RequestVote.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate entries and heartbeat.
// ReadSeq is used by ReadIndex to confirm leadership with a majority.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     string
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
	ReadSeq      uint64
}

// AppendEntriesReply is the response to AppendEntries. ConflictTerm and
// ConflictIndex let the leader skip a whole conflicting term on backtracking.
// ReadSeq echoes the request field for ReadIndex confirmation.
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
	ReadSeq       uint64
}

// InstallSnapshotArgs carries a snapshot to a lagging follower.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          string
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply is the response to InstallSnapshot. Success reports
// whether the follower durably installed the snapshot.
type InstallSnapshotReply struct {
	Term    int
	Success bool
}

// Handler is implemented by a Raft node. The in-memory network dispatches
// calls to these methods directly; a network transport will encode them.
type Handler interface {
	RequestVote(args RequestVoteArgs) RequestVoteReply
	AppendEntries(args AppendEntriesArgs) AppendEntriesReply
	InstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply
}

// Transport sends RPCs to peers by ID.
type Transport interface {
	RequestVote(peerID string, args RequestVoteArgs) (RequestVoteReply, error)
	AppendEntries(peerID string, args AppendEntriesArgs) (AppendEntriesReply, error)
	InstallSnapshot(peerID string, args InstallSnapshotArgs) (InstallSnapshotReply, error)
}
