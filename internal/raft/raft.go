// Package raft implements the Raft consensus core. W2 covers leader election,
// heartbeats and term/vote persistence; W3 adds log replication, commit
// advancement and the apply channel. Log persistence and snapshots land in
// W4/W5.
package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"raftkv/internal/transport"
)

const maxEntriesPerAppend = 64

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

// NotLeaderError is returned by Propose on a non-leader node. LeaderID is the
// last known leader, which the KV layer can return to clients as a hint.
type NotLeaderError struct {
	LeaderID string
}

func (e *NotLeaderError) Error() string {
	if e.LeaderID == "" {
		return "raft: not leader"
	}
	return fmt.Sprintf("raft: not leader (leader=%s)", e.LeaderID)
}

// StateMachine is the application state driven by committed entries. Apply is
// invoked by the single apply loop; Snapshot and Restore are serialized with
// Apply by the node. Implementations do not need their own locking, but must
// not call back into the Node.
type StateMachine interface {
	Apply(entry transport.LogEntry)
	Snapshot() ([]byte, error)
	Restore(data []byte) error
}

// Options configures a Node.
type Options struct {
	ID        string
	Peers     []string // all members including self
	Transport transport.Transport
	Storage   Storage

	StateMachine      StateMachine
	SnapshotThreshold int // entries applied since the last snapshot; 0 uses 1000, <0 disables

	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	HeartbeatInterval  time.Duration

	RandSeed int64
	Logger   *slog.Logger
}

// PeerStatus is this node's local view of another member's health.
type PeerStatus struct {
	ID        string
	Reachable bool
	Known     bool
}

// Metrics are process-local counters exposed by /metrics.
type Metrics struct {
	Elections          int64
	LeaderChanges      int64
	Snapshots          int64
	InstallSnapshots   int64
	AppendEntriesCalls int64
}

type readWaiter struct {
	term  int
	index int
	acks  map[string]bool
	ch    chan error
}

// Status is a thread-safe snapshot for /status.
type Status struct {
	ID                string
	Role              string
	Term              int
	LeaderID          string
	CommitIndex       int
	LastApplied       int
	LastLogIndex      int
	LastLogTerm       int
	BaseIndex         int
	LastSnapshotIndex int
	Peers             []PeerStatus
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
	log         Log

	electionMin       time.Duration
	electionMax       time.Duration
	heartbeatInterval time.Duration
	rng               *rand.Rand

	electionDeadline time.Time
	votesGranted     int

	nextIndex     map[string]int
	matchIndex    map[string]int
	replicating   map[string]bool
	needsSnapshot map[string]bool
	lastContact   map[string]time.Time

	applyCh     chan transport.LogEntry
	applyNotify chan struct{}
	replicateCh chan struct{}
	appliedCh   chan struct{}

	nextReadSeq uint64
	readWaiters map[uint64]*readWaiter

	stateMachine      StateMachine
	snapshotThreshold int
	publishApply      bool
	smMu              sync.Mutex
	snapMu            sync.Mutex
	lastSnapshotIndex int
	lastSnapshotTerm  int
	snapshotData      []byte

	started  bool
	stopOnce sync.Once
	stopCh   chan struct{}
	resetCh  chan struct{}
	wg       sync.WaitGroup

	elections          atomic.Int64
	leaderChanges      atomic.Int64
	snapshots          atomic.Int64
	installSnapshots   atomic.Int64
	appendEntriesCalls atomic.Int64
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
	snapshot, err := opts.Storage.LoadSnapshot()
	if err != nil {
		return nil, fmt.Errorf("raft: load snapshot: %w", err)
	}
	entries, err := opts.Storage.LoadLog()
	if err != nil {
		return nil, fmt.Errorf("raft: load persistent log: %w", err)
	}

	baseIndex, baseTerm := 0, 0
	commitIndex, lastApplied := 0, 0
	lastSnapshotIndex, lastSnapshotTerm := 0, 0
	var snapshotData []byte
	if snapshot != nil && snapshot.LastIncludedIndex > 0 {
		baseIndex = snapshot.LastIncludedIndex
		baseTerm = snapshot.LastIncludedTerm
		commitIndex = baseIndex
		lastApplied = baseIndex
		lastSnapshotIndex = baseIndex
		lastSnapshotTerm = baseTerm
		snapshotData = append([]byte(nil), snapshot.Data...)
		if opts.StateMachine != nil {
			if err := opts.StateMachine.Restore(snapshot.Data); err != nil {
				return nil, fmt.Errorf("raft: restore snapshot at index %d: %w", baseIndex, err)
			}
		}
	}

	kept := make([]transport.LogEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.Index > baseIndex {
			kept = append(kept, entry)
		}
	}
	entries = kept

	threshold := opts.SnapshotThreshold
	if threshold == 0 {
		threshold = 1000
	}
	if threshold < 0 {
		threshold = 0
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
		commitIndex:       commitIndex,
		lastApplied:       lastApplied,
		log:               Log{entries: entries, baseIndex: baseIndex, baseTerm: baseTerm},
		electionMin:       electMin,
		electionMax:       electMax,
		heartbeatInterval: heartbeat,
		rng:               rand.New(rand.NewSource(seed)),
		nextIndex:         make(map[string]int, len(opts.Peers)),
		matchIndex:        make(map[string]int, len(opts.Peers)),
		replicating:       make(map[string]bool, len(opts.Peers)),
		needsSnapshot:     make(map[string]bool, len(opts.Peers)),
		lastContact:       make(map[string]time.Time, len(opts.Peers)),
		applyCh:           make(chan transport.LogEntry, 256),
		applyNotify:       make(chan struct{}, 1),
		replicateCh:       make(chan struct{}, 1),
		appliedCh:         make(chan struct{}, 1),
		readWaiters:       make(map[uint64]*readWaiter),
		stateMachine:      opts.StateMachine,
		snapshotThreshold: threshold,
		publishApply:      opts.StateMachine == nil,
		lastSnapshotIndex: lastSnapshotIndex,
		lastSnapshotTerm:  lastSnapshotTerm,
		snapshotData:      snapshotData,
		stopCh:            make(chan struct{}),
		resetCh:           make(chan struct{}, 1),
	}, nil
}

// Start launches the election, replication and apply loops.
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

	n.wg.Add(3)
	go n.electionLoop()
	go n.replicationLoop()
	go n.applyLoop()
}

// Shutdown stops all background loops and closes the storage. It is safe to
// call more than once.
func (n *Node) Shutdown() {
	n.stopOnce.Do(func() { close(n.stopCh) })
	n.wg.Wait()
	if closer, ok := n.storage.(interface{ Close() error }); ok {
		if err := closer.Close(); err != nil {
			n.logger.Warn("close storage", "err", err)
		}
	}
}

// ApplyCh yields committed entries in index order. Consumers must keep reading;
// a full buffer backpressures the apply loop.
func (n *Node) ApplyCh() <-chan transport.LogEntry { return n.applyCh }

// Status returns a consistent snapshot of the node state.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:                n.id,
		Role:              n.role.String(),
		Term:              n.currentTerm,
		LeaderID:          n.leaderID,
		CommitIndex:       n.commitIndex,
		LastApplied:       n.lastApplied,
		LastLogIndex:      n.log.LastIndex(),
		LastLogTerm:       n.log.LastTerm(),
		BaseIndex:         n.log.BaseIndex(),
		LastSnapshotIndex: n.lastSnapshotIndex,
		Peers:             n.peerStatusesLocked(),
	}
}

// Metrics returns process-local counters for /metrics.
func (n *Node) Metrics() Metrics {
	return Metrics{
		Elections:          n.elections.Load(),
		LeaderChanges:      n.leaderChanges.Load(),
		Snapshots:          n.snapshots.Load(),
		InstallSnapshots:   n.installSnapshots.Load(),
		AppendEntriesCalls: n.appendEntriesCalls.Load(),
	}
}

// Propose appends a command to the leader's log. It returns once the entry is
// appended, not once committed; callers wait on ApplyCh for the result.
func (n *Node) Propose(command []byte) (index, term int, err error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.role != Leader {
		return 0, 0, &NotLeaderError{LeaderID: n.leaderID}
	}

	index = n.log.LastIndex() + 1
	term = n.currentTerm
	entry := transport.LogEntry{
		Term:    term,
		Index:   index,
		Command: append([]byte(nil), command...),
	}
	if err := n.storage.AppendLog(entry); err != nil {
		n.logger.Error("persist proposed entry", "index", index, "err", err)
		return 0, 0, fmt.Errorf("raft: persist entry %d: %w", index, err)
	}
	n.log.Append(entry)
	n.advanceCommitLocked()
	n.kickReplication()
	return index, term, nil
}

// ReadIndex confirms leadership with a heartbeat majority and returns the
// commit index captured at confirmation. Callers may read local state once it
// has been applied up to that index.
func (n *Node) ReadIndex(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	n.mu.Lock()
	if n.role != Leader {
		leaderID := n.leaderID
		n.mu.Unlock()
		return 0, &NotLeaderError{LeaderID: leaderID}
	}
	term := n.currentTerm
	n.mu.Unlock()

	// A new leader must first commit an entry in its own term so that its
	// commitIndex includes all entries committed by previous leaders.
	if err := n.waitTermCommit(ctx, term); err != nil {
		return 0, err
	}

	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term {
		leaderID := n.leaderID
		n.mu.Unlock()
		return 0, &NotLeaderError{LeaderID: leaderID}
	}

	index := n.commitIndex
	seq := n.nextReadSeq
	n.nextReadSeq++
	waiter := &readWaiter{
		term:  term,
		index: index,
		acks:  map[string]bool{n.id: true},
		ch:    make(chan error, 1),
	}
	n.readWaiters[seq] = waiter

	if len(waiter.acks) >= n.majorityLocked() {
		delete(n.readWaiters, seq)
		n.mu.Unlock()
	} else {
		peers := n.otherPeersLocked()
		n.mu.Unlock()

		for _, peer := range peers {
			go n.confirmRead(peer, seq, term)
		}

		select {
		case err := <-waiter.ch:
			if err != nil {
				return 0, err
			}
		case <-ctx.Done():
			n.mu.Lock()
			if n.readWaiters[seq] == waiter {
				delete(n.readWaiters, seq)
			}
			n.mu.Unlock()
			return 0, ctx.Err()
		case <-n.stopCh:
			return 0, errors.New("raft: node stopped")
		}
	}

	if err := n.waitApplied(ctx, index, term); err != nil {
		return 0, err
	}
	return index, nil
}

func (n *Node) confirmRead(peer string, seq uint64, term int) {
	reply, err := n.transport.AppendEntries(peer, transport.AppendEntriesArgs{
		Term:     term,
		LeaderID: n.id,
		ReadSeq:  seq,
	})
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	if reply.Term > n.currentTerm {
		n.stepDownLocked(reply.Term, "")
		return
	}
	if reply.Term != term || reply.ReadSeq != seq {
		return
	}

	waiter := n.readWaiters[seq]
	if waiter == nil || waiter.term != term {
		return
	}
	waiter.acks[peer] = true
	if len(waiter.acks) >= n.majorityLocked() {
		select {
		case waiter.ch <- nil:
		default:
		}
		delete(n.readWaiters, seq)
	}
}

func (n *Node) waitTermCommit(ctx context.Context, term int) error {
	for {
		n.mu.Lock()
		if n.role != Leader || n.currentTerm != term {
			leaderID := n.leaderID
			n.mu.Unlock()
			return &NotLeaderError{LeaderID: leaderID}
		}
		if n.commitIndex > 0 && n.log.Term(n.commitIndex) == term {
			n.mu.Unlock()
			return nil
		}
		n.mu.Unlock()

		select {
		case <-n.applyNotify:
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stopCh:
			return errors.New("raft: node stopped")
		}
	}
}

func (n *Node) waitApplied(ctx context.Context, index, term int) error {
	for {
		n.mu.Lock()
		if n.role != Leader || n.currentTerm != term {
			leaderID := n.leaderID
			n.mu.Unlock()
			return &NotLeaderError{LeaderID: leaderID}
		}
		applied := n.lastApplied
		n.mu.Unlock()

		if applied >= index {
			return nil
		}

		select {
		case <-n.appliedCh:
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		case <-n.stopCh:
			return errors.New("raft: node stopped")
		}
	}
}

func (n *Node) failReadWaitersLocked(err error) {
	for seq, waiter := range n.readWaiters {
		select {
		case waiter.ch <- err:
		default:
		}
		delete(n.readWaiters, seq)
	}
}

func (n *Node) signalApplied() {
	select {
	case n.appliedCh <- struct{}{}:
	default:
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

// AppendEntries handles heartbeats and log replication. Any valid leader RPC
// resets the election timer, even if the consistency check fails.
func (n *Node) AppendEntries(args transport.AppendEntriesArgs) (reply transport.AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	defer func() { reply.ReadSeq = args.ReadSeq }()
	n.appendEntriesCalls.Add(1)

	if args.Term < n.currentTerm {
		return transport.AppendEntriesReply{Term: n.currentTerm, Success: false}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term, args.LeaderID)
	}

	n.role = Follower
	n.leaderID = args.LeaderID
	n.votesGranted = 0
	n.markContactLocked(args.LeaderID)
	n.resetElectionDeadlineLocked()
	n.signalReset()

	// Consistency check on the entry preceding the new entries.
	if args.PrevLogIndex > n.log.LastIndex() {
		return transport.AppendEntriesReply{
			Term:          n.currentTerm,
			Success:       false,
			ConflictIndex: n.log.LastIndex() + 1,
		}
	}
	if args.PrevLogIndex >= n.log.BaseIndex() {
		if got := n.log.Term(args.PrevLogIndex); got != args.PrevLogTerm {
			return transport.AppendEntriesReply{
				Term:          n.currentTerm,
				Success:       false,
				ConflictTerm:  got,
				ConflictIndex: n.log.FirstIndexForTerm(got),
			}
		}
	}
	// If PrevLogIndex < BaseIndex the prefix is covered by a snapshot; accept.

	if !n.appendEntriesLocked(args) {
		return transport.AppendEntriesReply{Term: n.currentTerm, Success: false}
	}

	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + len(args.Entries)
		if lastNew > n.log.LastIndex() {
			lastNew = n.log.LastIndex()
		}
		if args.LeaderCommit < lastNew {
			lastNew = args.LeaderCommit
		}
		if lastNew > n.commitIndex {
			n.commitIndex = lastNew
			n.signalApply()
		}
	}

	return transport.AppendEntriesReply{Term: n.currentTerm, Success: true}
}

// appendEntriesLocked merges the leader's entries into the log. Entries are
// persisted before the in-memory log changes, so a crash never acknowledges an
// entry that is missing from the WAL.
func (n *Node) appendEntriesLocked(args transport.AppendEntriesArgs) bool {
	lastIndex := n.log.LastIndex()
	truncateAt := 0
	appendFrom := -1

	for i, entry := range args.Entries {
		if entry.Index <= n.log.BaseIndex() {
			continue
		}
		if entry.Index <= lastIndex {
			if n.log.Term(entry.Index) == entry.Term {
				continue
			}
			// Never truncate committed entries; a conflicting committed entry
			// would indicate a Raft safety violation.
			if entry.Index <= n.commitIndex {
				n.logger.Error("refusing to truncate committed entry",
					"index", entry.Index, "commitIndex", n.commitIndex)
				return false
			}
			truncateAt = entry.Index
			appendFrom = i
			break
		}
		if entry.Index == lastIndex+1 {
			appendFrom = i
		}
		break
	}

	if appendFrom < 0 {
		return true
	}

	expected := args.Entries[appendFrom].Index
	newEntries := make([]transport.LogEntry, 0, len(args.Entries)-appendFrom)
	for _, entry := range args.Entries[appendFrom:] {
		if entry.Index != expected {
			break
		}
		newEntries = append(newEntries, entry)
		expected++
	}
	if len(newEntries) == 0 {
		return true
	}

	if truncateAt > 0 {
		if err := n.storage.TruncateLog(truncateAt); err != nil {
			n.logger.Error("truncate persistent log", "index", truncateAt, "err", err)
			return false
		}
	}
	if err := n.storage.AppendLog(newEntries...); err != nil {
		n.logger.Error("persist appended entries", "from", newEntries[0].Index, "err", err)
		return false
	}

	if truncateAt > 0 {
		n.log.TruncateFrom(truncateAt)
	}
	for _, entry := range newEntries {
		n.log.Append(entry)
	}
	return true
}

// InstallSnapshot is a placeholder until W5; it still maintains leader liveness.
func (n *Node) InstallSnapshot(args transport.InstallSnapshotArgs) transport.InstallSnapshotReply {
	n.snapMu.Lock()
	defer n.snapMu.Unlock()

	n.mu.Lock()
	if args.Term < n.currentTerm {
		term := n.currentTerm
		n.mu.Unlock()
		return transport.InstallSnapshotReply{Term: term, Success: false}
	}
	if args.Term > n.currentTerm {
		n.stepDownLocked(args.Term, args.LeaderID)
	}

	n.role = Follower
	n.leaderID = args.LeaderID
	n.votesGranted = 0
	n.markContactLocked(args.LeaderID)
	n.resetElectionDeadlineLocked()
	n.signalReset()

	if args.LastIncludedIndex <= n.commitIndex {
		term := n.currentTerm
		n.mu.Unlock()
		return transport.InstallSnapshotReply{Term: term, Success: true}
	}
	term := n.currentTerm
	n.mu.Unlock()

	if n.stateMachine != nil {
		n.smMu.Lock()
		err := n.stateMachine.Restore(args.Data)
		n.smMu.Unlock()
		if err != nil {
			n.logger.Error("restore installed snapshot", "index", args.LastIncludedIndex, "err", err)
			return transport.InstallSnapshotReply{Term: term, Success: false}
		}
	}

	snapshot := Snapshot{
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
		Data:              append([]byte(nil), args.Data...),
	}
	if err := n.storage.SaveSnapshot(snapshot); err != nil {
		n.logger.Error("persist installed snapshot", "index", args.LastIncludedIndex, "err", err)
		return transport.InstallSnapshotReply{Term: term, Success: false}
	}
	if err := n.storage.TruncateLog(args.LastIncludedIndex + 1); err != nil {
		n.logger.Error("truncate log for snapshot", "index", args.LastIncludedIndex, "err", err)
		return transport.InstallSnapshotReply{Term: term, Success: false}
	}
	if err := n.storage.CompactLog(args.LastIncludedIndex); err != nil {
		n.logger.Error("compact log for snapshot", "index", args.LastIncludedIndex, "err", err)
		return transport.InstallSnapshotReply{Term: term, Success: false}
	}

	n.mu.Lock()
	n.log.InstallSnapshot(args.LastIncludedIndex, args.LastIncludedTerm)
	n.commitIndex = args.LastIncludedIndex
	n.lastApplied = args.LastIncludedIndex
	n.lastSnapshotIndex = args.LastIncludedIndex
	n.lastSnapshotTerm = args.LastIncludedTerm
	n.snapshotData = append([]byte(nil), args.Data...)
	n.installSnapshots.Add(1)
	n.mu.Unlock()

	n.logger.Info("installed snapshot",
		"index", args.LastIncludedIndex, "term", args.LastIncludedTerm, "bytes", len(args.Data))
	return transport.InstallSnapshotReply{Term: term, Success: true}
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

func (n *Node) replicationLoop() {
	defer n.wg.Done()

	ticker := time.NewTicker(n.heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.startReplication()
		case <-n.replicateCh:
			n.startReplication()
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()

	for {
		n.mu.Lock()
		next := n.lastApplied + 1
		if next > n.commitIndex {
			n.mu.Unlock()
			select {
			case <-n.stopCh:
				return
			case <-n.applyNotify:
			}
			continue
		}
		entry, ok := n.log.Entry(next)
		if !ok {
			// The entry is covered by a snapshot; skip to the next index.
			n.lastApplied = next
			n.signalApplied()
			n.mu.Unlock()
			continue
		}
		n.mu.Unlock()

		if n.stateMachine != nil {
			n.smMu.Lock()
			n.mu.Lock()
			// Re-check under the state machine lock: InstallSnapshot may have
			// restored a newer state while this entry was being fetched.
			shouldApply := n.lastApplied+1 == entry.Index
			n.mu.Unlock()
			if shouldApply {
				n.stateMachine.Apply(entry)
			}
			n.smMu.Unlock()
		} else if n.publishApply {
			select {
			case n.applyCh <- entry:
			case <-n.stopCh:
				return
			}
		}

		n.mu.Lock()
		if n.lastApplied < entry.Index {
			n.lastApplied = entry.Index
		}
		n.signalApplied()
		trigger := n.stateMachine != nil &&
			n.snapshotThreshold > 0 &&
			n.lastApplied-n.lastSnapshotIndex >= n.snapshotThreshold
		snapIndex := n.lastApplied
		n.mu.Unlock()

		if trigger {
			n.takeSnapshot(snapIndex)
		}
	}
}

// takeSnapshot asks the state machine for its current state, persists it, then
// compacts the log. It runs inside the apply loop, so no Apply is in progress;
// snapMu serializes it with InstallSnapshot.
func (n *Node) takeSnapshot(index int) {
	n.snapMu.Lock()
	defer n.snapMu.Unlock()

	n.mu.Lock()
	if n.stateMachine == nil || index <= n.lastSnapshotIndex || index > n.lastApplied {
		n.mu.Unlock()
		return
	}
	term := n.log.Term(index)
	n.mu.Unlock()

	n.smMu.Lock()
	data, err := n.stateMachine.Snapshot()
	n.smMu.Unlock()
	if err != nil {
		n.logger.Error("state machine snapshot", "index", index, "err", err)
		return
	}

	snapshot := Snapshot{LastIncludedIndex: index, LastIncludedTerm: term, Data: data}
	if err := n.storage.SaveSnapshot(snapshot); err != nil {
		n.logger.Error("persist snapshot", "index", index, "err", err)
		return
	}
	if err := n.storage.CompactLog(index); err != nil {
		n.logger.Error("compact persistent log", "index", index, "err", err)
		return
	}

	n.mu.Lock()
	n.log.Compact(index, term)
	n.lastSnapshotIndex = index
	n.lastSnapshotTerm = term
	n.snapshotData = append([]byte(nil), data...)
	n.snapshots.Add(1)
	n.mu.Unlock()

	n.logger.Info("created snapshot", "index", index, "term", term, "bytes", len(data))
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
	n.elections.Add(1)
	n.resetElectionDeadlineLocked()
	n.signalReset()

	term := n.currentTerm
	lastTerm, lastIndex := n.lastLogTermIndexLocked()
	if err := n.persistLocked(); err != nil {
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

// startReplication kicks one replication goroutine per peer that is not
// already replicating. Each goroutine sends until the peer catches up.
func (n *Node) startReplication() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}

	peers := n.otherPeersLocked()
	toStart := make([]string, 0, len(peers))
	for _, peer := range peers {
		if n.replicating[peer] {
			continue
		}
		n.replicating[peer] = true
		toStart = append(toStart, peer)
	}
	n.mu.Unlock()

	for _, peer := range toStart {
		go n.replicateToPeer(peer)
	}
}

func (n *Node) replicateToPeer(peer string) {
	defer func() {
		n.mu.Lock()
		n.replicating[peer] = false
		n.mu.Unlock()
	}()

	for {
		n.mu.Lock()
		if n.role != Leader {
			n.mu.Unlock()
			return
		}

		term := n.currentTerm
		next := n.nextIndex[peer]
		if next < n.log.BaseIndex()+1 {
			next = n.log.BaseIndex() + 1
		}
		if next > n.log.LastIndex()+1 {
			next = n.log.LastIndex() + 1
		}

		// If the entry this follower needs is already compacted into the
		// leader's snapshot, ship the snapshot instead of the log prefix.
		// needsSnapshot also covers a follower that lost its local data while
		// the leader still remembers an old matchIndex.
		needSnapshot := n.log.BaseIndex() > 0 &&
			(n.needsSnapshot[peer] ||
				(n.matchIndex[peer] < n.log.BaseIndex() && next <= n.log.BaseIndex()+1))
		if needSnapshot {
			snapIndex := n.log.BaseIndex()
			snapTerm := n.log.BaseTerm()
			data := append([]byte(nil), n.snapshotData...)
			n.mu.Unlock()

			reply, err := n.transport.InstallSnapshot(peer, transport.InstallSnapshotArgs{
				Term:              term,
				LeaderID:          n.id,
				LastIncludedIndex: snapIndex,
				LastIncludedTerm:  snapTerm,
				Data:              data,
			})
			if err != nil {
				return
			}

			n.mu.Lock()
			n.markContactLocked(peer)
			if reply.Term > n.currentTerm {
				n.stepDownLocked(reply.Term, "")
				n.mu.Unlock()
				return
			}
			if n.role != Leader || n.currentTerm != term {
				n.mu.Unlock()
				return
			}
			if !reply.Success {
				n.mu.Unlock()
				return
			}
			if snapIndex > n.matchIndex[peer] {
				n.matchIndex[peer] = snapIndex
			}
			n.nextIndex[peer] = snapIndex + 1
			n.needsSnapshot[peer] = false
			n.mu.Unlock()
			continue
		}

		prevIndex := next - 1
		prevTerm := n.log.Term(prevIndex)
		entries := n.log.Slice(next, n.log.LastIndex()+1)
		if len(entries) > maxEntriesPerAppend {
			entries = entries[:maxEntriesPerAppend]
		}
		leaderCommit := n.commitIndex
		n.mu.Unlock()

		args := transport.AppendEntriesArgs{
			Term:         term,
			LeaderID:     n.id,
			PrevLogIndex: prevIndex,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		}
		reply, err := n.transport.AppendEntries(peer, args)
		if err != nil {
			return
		}

		n.mu.Lock()
		n.markContactLocked(peer)
		if reply.Term > n.currentTerm {
			n.stepDownLocked(reply.Term, "")
			n.mu.Unlock()
			return
		}
		if n.role != Leader || n.currentTerm != term {
			n.mu.Unlock()
			return
		}

		if reply.Success {
			match := prevIndex + len(entries)
			if match > n.matchIndex[peer] {
				n.matchIndex[peer] = match
			}
			if match >= n.log.BaseIndex() {
				n.needsSnapshot[peer] = false
			}
			n.nextIndex[peer] = match + 1
			n.advanceCommitLocked()

			more := n.nextIndex[peer] <= n.log.LastIndex()
			n.mu.Unlock()
			if more {
				continue
			}
			return
		}

		// Backtrack: prefer the leader's last index for the follower's
		// conflicting term; otherwise jump to the follower's conflict index.
		newNext := 0
		if reply.ConflictTerm > 0 {
			if idx := n.log.LastIndexForTerm(reply.ConflictTerm); idx > 0 {
				newNext = idx + 1
			}
		}
		if newNext == 0 {
			newNext = reply.ConflictIndex
		}
		if newNext < 1 {
			newNext = 1
		}
		if max := n.log.LastIndex() + 1; newNext > max {
			newNext = max
		}
		if n.log.BaseIndex() > 0 && newNext <= n.log.BaseIndex()+1 {
			// The follower needs an entry at or before the snapshot boundary;
			// fall back to InstallSnapshot on the next round.
			n.needsSnapshot[peer] = true
			n.mu.Unlock()
			return
		}

		if newNext == n.nextIndex[peer] {
			// No progress; retry on the next heartbeat instead of spinning.
			n.mu.Unlock()
			return
		}
		n.nextIndex[peer] = newNext
		n.mu.Unlock()
	}
}

func (n *Node) becomeLeaderLocked() {
	if n.role == Leader {
		return
	}
	n.role = Leader
	n.leaderID = n.id
	n.votesGranted = 0
	n.leaderChanges.Add(1)

	last := n.log.LastIndex()
	for _, peer := range n.otherPeersLocked() {
		n.nextIndex[peer] = last + 1
		n.matchIndex[peer] = 0
		n.needsSnapshot[peer] = false
	}

	// A no-op entry in the new term lets the leader commit entries from
	// previous terms as soon as it reaches a majority.
	noop := transport.LogEntry{Term: n.currentTerm, Index: last + 1}
	if err := n.storage.AppendLog(noop); err != nil {
		n.logger.Error("persist leader no-op", "index", noop.Index, "err", err)
		n.stepDownLocked(n.currentTerm, "")
		return
	}
	n.log.Append(noop)
	n.advanceCommitLocked()

	n.logger.Info("became leader", "term", n.currentTerm, "lastLogIndex", n.log.LastIndex())
	n.kickReplication()
}

// advanceCommitLocked commits the highest current-term entry replicated on a
// majority, then implicitly all earlier entries.
func (n *Node) advanceCommitLocked() {
	if n.role != Leader {
		return
	}

	for idx := n.log.LastIndex(); idx > n.commitIndex; idx-- {
		if n.log.Term(idx) != n.currentTerm {
			continue
		}
		count := 1 // self
		for _, peer := range n.otherPeersLocked() {
			if n.matchIndex[peer] >= idx {
				count++
			}
		}
		if count >= n.majorityLocked() {
			n.commitIndex = idx
			n.signalApply()
			return
		}
	}
}

func (n *Node) kickReplication() {
	select {
	case n.replicateCh <- struct{}{}:
	default:
	}
}

func (n *Node) signalApply() {
	select {
	case n.applyNotify <- struct{}{}:
	default:
	}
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
	n.failReadWaitersLocked(&NotLeaderError{LeaderID: leaderID})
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
	return n.log.LastTerm(), n.log.LastIndex()
}

func (n *Node) markContactLocked(peer string) {
	if peer == "" || peer == n.id {
		return
	}
	n.lastContact[peer] = time.Now()
}

func (n *Node) peerStatusesLocked() []PeerStatus {
	now := time.Now()
	ttl := 3 * n.heartbeatInterval
	peers := make([]PeerStatus, 0, len(n.peers)-1)
	for _, peer := range n.peers {
		if peer == n.id {
			continue
		}
		last, known := n.lastContact[peer]
		peers = append(peers, PeerStatus{
			ID:        peer,
			Known:     known,
			Reachable: known && now.Sub(last) <= ttl,
		})
	}
	return peers
}

func contains(values []string, target string) bool {
	for _, v := range values {
		if v == target {
			return true
		}
	}
	return false
}
