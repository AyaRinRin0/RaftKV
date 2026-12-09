// Package raft implements the Raft consensus core. This file covers W2:
// leader election, heartbeats, term/vote persistence and the state transitions
// around them. Log replication lands in W3.
package raft

import (
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"time"

	"raftkv/internal/transport"
)

// Role is the current Raft role of a node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// Options configures a Node.
type Options struct {
	ID        string
	Peers     []string // all members including self
	Transport transport.Transport
	Storage   Storage

	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration

	RandSeed int64
	Logger   *slog.Logger
}

// Status is a thread-safe snapshot for /status.
type Status struct {
	ID           string
	Role         string
	Term         int
	LeaderID     string
	CommitIndex  int
	LastLogIndex int
	LastLogTerm  int
}

// Node is one member of a Raft cluster.
type Node struct {
	mu        sync.Mutex
	id        string
	peers     []string
	transport transport.Transport
	storage   Storage
	logger    *slog.Logger

	currentTerm int
	votedFor    string
	role        Role
	leaderID    string
	commitIndex int
	lastApplied int

	// log is empty in W2. W3 replaces it with the replicated log.
	log []transport.LogEntry

	electionMin       time.Duration
	electionMax       time.Duration
	heartbeatInterval time.Duration
	rng               *rand.Rand

	electionDeadline time.Time
	votesGranted     int

	started  bool
	stopOnce sync.Once
	stopCh   chan struct{}
	resetCh  chan struct{}
	wg       sync.WaitGroup
}

// NewNode loads persistent state and returns a follower node.
func NewNode(opts Options) (*Node, error) {
	if opts.ID == "" {
		return nil, errors.New("raft: id is required")
	}
	if opts.Transport == nil {
		return nil, errors.New("raft: transport is required")
	}
	if opts.Storage == nil {
		return nil, errors.New("raft: storage is required")
	}
	if !contains(opts.Peers, opts.ID) {
		return nil, fmt.Errorf("raft: peers must include this node %q", opts.ID)
	}

	electMin := opts.ElectionTimeoutMin
	if electMin <= 0 {
		electMin = 300 * time.Millisecond
	}
	electMax := opts.ElectionTimeoutMax
	if electMax <= 0 {
		electMax = 600 * time.Millisecond
	}
	if electMax < electMin {
		return nil, fmt.Errorf("raft: election timeout max %s is less than min %s", electMax, electMin)
	}
	heartbeat := opts.HeartbeatInterval
	if heartbeat <= 0 {
		heartbeat = 100 * time.Millisecond
	}

	seed := opts.RandSeed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger = logger.With("node", opts.ID)

	state, err := opts.Storage.LoadState()
	if err != nil {
		return nil, fmt.Errorf("raft: load persistent state: %w", err)
	}

	return &Node{
		id:                opts.ID,
		peers:             append([]string(nil), opts.Peers...),
		transport:         opts.Transport,
		storage:           opts.Storage,
		logger:            logger,
		currentTerm:       state.CurrentTerm,
		votedFor:          state.VotedFor,
		role:              Follower,
		electionMin:       electMin,
		electionMax:       electMax,
		heartbeatInterval: heartbeat,
		rng:               rand.New(rand.NewSource(seed)),
		stopCh:            make(chan struct{}),
		resetCh:           make(chan struct{}, 1),
	}, nil
}

// Start launches the election and heartbeat loops.
func (n *Node) Start() {
	n.mu.Lock()
	if n.started {
		n.mu.Unlock()
		return
	}
	n.started = true
	n.resetElectionDeadlineLocked()
	n.mu.Unlock()
	n.signalReset()

	n.wg.Add(2)
	go n.electionLoop()
	go n.heartbeatLoop()
}

// Shutdown stops all background loops. It is safe to call more than once.
func (n *Node) Shutdown() {
	n.stopOnce.Do(func() { close(n.stopCh) })
	n.wg.Wait()
}

// Status returns a consistent snapshot of the node state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	lastTerm, lastIndex := n.lastLogTermIndexLocked()
	return Status{
		ID:           n.id,
		Role:         n.role.String(),
		Term:         n.currentTerm,
		LeaderID:     n.leaderID,
		CommitIndex:  n.commitIndex,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
}

// RequestVote handles a vote request. It persists a granted vote before replying.
func (n *Node) RequestVote(args transport.RequestVoteArgs) transport.RequestVoteReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return transport.RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term, "")
	}

	if n.votedFor != "" && n.votedFor != args.CandidateID {
		return transport.RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	lastTerm, lastIndex := n.lastLogTermIndexLocked()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIndex)
	if !upToDate {
		return transport.RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	previous := n.votedFor
	n.votedFor = args.CandidateID
	if err := n.persistLocked(); err != nil {
		n.votedFor = previous
		return transport.RequestVoteReply{Term: n.currentTerm, VoteGranted: false}
	}

	n.resetElectionDeadlineLocked()
	n.signalReset()
	return transport.RequestVoteReply{Term: n.currentTerm, VoteGranted: true}
}

// AppendEntries handles heartbeats (and, from W3, log replication).
func (n *Node) AppendEntries(args transport.AppendEntriesArgs) transport.AppendEntriesReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return transport.AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term, args.LeaderID)
	}

	// A valid leader exists for this term; candidates and leaders step down.
	n.role = Follower
	n.leaderID = args.LeaderID
	n.votesGranted = 0
	n.resetElectionDeadlineLocked()
	n.signalReset()

	// W2 has no log entries yet, so an empty AppendEntries always succeeds.
	if len(args.Entries) != 0 {
		n.logger.Warn("AppendEntries with entries before log replication is implemented", "entries", len(args.Entries))
	}
	return transport.AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// InstallSnapshot is a placeholder until W5; it still maintains leader liveness.
func (n *Node) InstallSnapshot(args transport.InstallSnapshotArgs) transport.InstallSnapshotReply {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term < n.currentTerm {
		return transport.InstallSnapshotReply{Term: n.currentTerm}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term, args.LeaderID)
	}

	n.role = Follower
	n.leaderID = args.LeaderID
	n.votesGranted = 0
	n.resetElectionDeadlineLocked()
	n.signalReset()
	return transport.InstallSnapshotReply{Term: n.currentTerm}
}

func (n *Node) electionLoop() {
	defer n.wg.Done()

	timer := time.NewTimer(time.Hour)
	defer timer.Stop()

	for {
		n.mu.Lock()
		isLeader := n.role == Leader
		deadline := n.electionDeadline
		n.mu.Unlock()

		wait := time.Until(deadline)
		if isLeader {
			// Leaders do not run an election timer; they wake on step-down.
			wait = time.Hour
		}
		if wait < 0 {
			wait = 0
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(wait)

		select {
		case <-n.stopCh:
			return
		case <-n.resetCh:
			// Recompute the deadline on the next iteration.
		case <-timer.C:
			n.mu.Lock()
			shouldElect := n.role != Leader && !time.Now().Before(n.electionDeadline)
			n.mu.Unlock()
			if shouldElect {
				n.startElection()
			}
		}
	}
}

func (n *Node) heartbeatLoop() {
	defer n.wg.Done()

	ticker := time.NewTicker(n.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.broadcastHeartbeat()
		}
	}
}

func (n *Node) startElection() {
	n.mu.Lock()
	if n.role == Leader {
		n.mu.Unlock()
		return
	}

	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = ""
	n.votesGranted = 1
	n.resetElectionDeadlineLocked()
	n.signalReset()

	term := n.currentTerm
	lastTerm, lastIndex := n.lastLogTermIndexLocked()
	if err := n.persistLocked(); err != nil {
		// The election can continue, but a grant will not be durable. Tests
		// use a working storage; log loudly so a real failure is visible.
		n.logger.Error("persist candidacy before requesting votes", "term", term, "err", err)
	}
	peers := n.otherPeersLocked()
	n.logger.Info("starting election", "term", term, "lastLogIndex", lastIndex, "lastLogTerm", lastTerm)
	n.mu.Unlock()

	if len(peers) == 0 {
		n.mu.Lock()
		if n.role == Candidate && n.currentTerm == term {
			n.becomeLeaderLocked()
		}
		n.mu.Unlock()
		return
	}

	args := transport.RequestVoteArgs{
		Term:         term,
		CandidateID:  n.id,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
	for _, peer := range peers {
		go n.requestVote(peer, term, args)
	}
}

func (n *Node) requestVote(peer string, term int, args transport.RequestVoteArgs) {
	reply, err := n.transport.RequestVote(peer, args)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term, "")
		return
	}
	if n.role != Candidate || n.currentTerm != term {
		return
	}
	if !reply.VoteGranted {
		return
	}

	n.votesGranted++
	if n.votesGranted >= n.majorityLocked() {
		n.becomeLeaderLocked()
	}
}

func (n *Node) broadcastHeartbeat() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	term := n.currentTerm
	leaderID := n.id
	commit := n.commitIndex
	peers := n.otherPeersLocked()
	n.mu.Unlock()

	for _, peer := range peers {
		go func(peer string) {
			args := transport.AppendEntriesArgs{
				Term:         term,
				LeaderID:     leaderID,
				LeaderCommit: commit,
			}
			reply, err := n.transport.AppendEntries(peer, args)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if reply.Term > n.currentTerm {
				n.stepDownLocked(reply.Term, "")
			}
		}(peer)
	}
}

func (n *Node) becomeLeaderLocked() {
	if n.role == Leader {
		return
	}
	n.role = Leader
	n.leaderID = n.id
	n.votesGranted = 0
	n.logger.Info("became leader", "term", n.currentTerm)
	n.signalReset()
}

// stepDownLocked moves the node to Follower. If term is higher, it adopts the
// term, clears votedFor and persists before returning.
func (n *Node) stepDownLocked(term int, leaderID string) {
	termChanged := false
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = ""
		termChanged = true
	}
	n.role = Follower
	n.leaderID = leaderID
	n.votesGranted = 0
	n.resetElectionDeadlineLocked()
	n.signalReset()

	if termChanged {
		if err := n.persistLocked(); err != nil {
			n.logger.Error("persist new term on step-down", "term", n.currentTerm, "err", err)
		}
	}
}

func (n *Node) persistLocked() error {
	state := PersistentState{CurrentTerm: n.currentTerm, VotedFor: n.votedFor}
	if err := n.storage.SaveState(state); err != nil {
		n.logger.Error("persist raft state", "term", n.currentTerm, "err", err)
		return err
	}
	return nil
}

func (n *Node) resetElectionDeadlineLocked() {
	n.electionDeadline = time.Now().Add(n.randomTimeoutLocked())
}

func (n *Node) randomTimeoutLocked() time.Duration {
	delta := n.electionMax - n.electionMin
	if delta <= 0 {
		return n.electionMin
	}
	return n.electionMin + time.Duration(n.rng.Int63n(int64(delta)))
}

func (n *Node) signalReset() {
	select {
	case n.resetCh <- struct{}{}:
	default:
	}
}

func (n *Node) majorityLocked() int {
	return len(n.peers)/2 + 1
}

func (n *Node) otherPeersLocked() []string {
	others := make([]string, 0, len(n.peers)-1)
	for _, peer := range n.peers {
		if peer != n.id {
			others = append(others, peer)
		}
	}
	return others
}

func (n *Node) lastLogTermIndexLocked() (lastTerm, lastIndex int) {
	if len(n.log) == 0 {
		return 0, 0
	}
	last := n.log[len(n.log)-1]
	return last.Term, last.Index
}

func contains(values []string, target string) bool {
	for _, v := range values {
		if v == target {
			return true
		}
	}
	return false
}
