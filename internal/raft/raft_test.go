package raft

import (
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"raftkv/internal/testcluster"
	"raftkv/internal/transport"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestCluster(t *testing.T, n int) *testcluster.Cluster {
	t.Helper()

	index := 0
	return testcluster.Start(n, func(id string, peers []string, net *transport.Network) testcluster.Node {
		index++
		node, err := NewNode(Options{
			ID:                 id,
			Peers:              peers,
			Transport:          net.Client(id),
			Storage:            NewMemoryStorage(),
			ElectionTimeoutMin: 40 * time.Millisecond,
			ElectionTimeoutMax: 90 * time.Millisecond,
			HeartbeatInterval:  10 * time.Millisecond,
			RandSeed:           int64(index),
			Logger:             testLogger(),
		})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		node.Start()
		return node
	})
}

func waitForLeader(t *testing.T, c *testcluster.Cluster) string {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		leaders := make([]string, 0, 1)
		for id, node := range c.Nodes {
			if node.(*Node).Status().Role == "leader" {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		if len(leaders) > 1 {
			t.Fatalf("multiple leaders: %v (%s)", leaders, dumpCluster(c))
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("no leader elected in time (%s)", dumpCluster(c))
	return ""
}

func waitForRole(t *testing.T, node *Node, role string, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if node.Status().Role == role {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %s role = %s, want %s (status %+v)", node.id, node.Status().Role, role, node.Status())
}

func dumpCluster(c *testcluster.Cluster) string {
	var b strings.Builder
	for id, node := range c.Nodes {
		fmt.Fprintf(&b, "%s=%+v; ", id, node.(*Node).Status())
	}
	return b.String()
}

func newStandaloneNode(t *testing.T, id string, peers []string) *Node {
	t.Helper()

	net := transport.NewNetwork(1)
	node, err := NewNode(Options{
		ID:                 id,
		Peers:              peers,
		Transport:          net.Client(id),
		Storage:            NewMemoryStorage(),
		ElectionTimeoutMin: 40 * time.Millisecond,
		ElectionTimeoutMax: 90 * time.Millisecond,
		HeartbeatInterval:  10 * time.Millisecond,
		RandSeed:           1,
		Logger:             testLogger(),
	})
	if err != nil {
		t.Fatalf("NewNode(%s): %v", id, err)
	}
	return node
}

func TestInitialElectionAndStability(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	leaderStatus := c.Nodes[leader].(*Node).Status()
	if leaderStatus.Term == 0 {
		t.Fatal("leader term is 0")
	}

	time.Sleep(200 * time.Millisecond)

	settled := c.Nodes[leader].(*Node).Status()
	if settled.Role != "leader" || settled.Term != leaderStatus.Term {
		t.Fatalf("leader changed without failure: before=%+v after=%+v", leaderStatus, settled)
	}
	for id, node := range c.Nodes {
		st := node.(*Node).Status()
		if st.Term != settled.Term {
			t.Fatalf("%s term = %d, want %d", id, st.Term, settled.Term)
		}
		if id != leader && st.LeaderID != leader {
			t.Fatalf("%s leader = %q, want %q", id, st.LeaderID, leader)
		}
	}
}

func TestReelectionAfterLeaderFailure(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	oldLeader := waitForLeader(t, c)
	oldTerm := c.Nodes[oldLeader].(*Node).Status().Term

	c.Kill(oldLeader)
	newLeader := waitForLeader(t, c)
	if newLeader == oldLeader {
		t.Fatalf("killed leader %s was elected again", oldLeader)
	}

	newTerm := c.Nodes[newLeader].(*Node).Status().Term
	if newTerm <= oldTerm {
		t.Fatalf("new term = %d, want > %d", newTerm, oldTerm)
	}
}

func TestMinorityCannotElectLeader(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)

	ids := c.IDs()
	survivors := make([]string, 0, len(ids)-1)
	for _, id := range ids {
		if id != leader {
			survivors = append(survivors, id)
		}
	}
	c.Kill(leader)
	c.Kill(survivors[1])

	remaining := survivors[0]
	time.Sleep(300 * time.Millisecond)

	st := c.Nodes[remaining].(*Node).Status()
	if st.Role == "leader" {
		t.Fatalf("minority node %s became leader: %+v", remaining, st)
	}
}

func setLog(node *Node, entries ...transport.LogEntry) {
	node.log = Log{}
	if ms, ok := node.storage.(*MemoryStorage); ok {
		ms.mu.Lock()
		ms.log = append([]transport.LogEntry(nil), entries...)
		ms.mu.Unlock()
	}
	for _, entry := range entries {
		node.log.Append(entry)
	}
}

func TestRequestVoteRules(t *testing.T) {
	node := newStandaloneNode(t, "n1", []string{"n1", "n2", "n3"})
	node.currentTerm = 5
	setLog(node, transport.LogEntry{Term: 3, Index: 1})

	tests := []struct {
		name         string
		args         transport.RequestVoteArgs
		wantGranted  bool
		wantTerm     int
		wantVotedFor string
	}{
		{
			name:         "lower term rejected",
			args:         transport.RequestVoteArgs{Term: 4, CandidateID: "n2", LastLogTerm: 3, LastLogIndex: 1},
			wantGranted:  false,
			wantTerm:     5,
			wantVotedFor: "",
		},
		{
			name:         "stale log rejected",
			args:         transport.RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogTerm: 2, LastLogIndex: 1},
			wantGranted:  false,
			wantTerm:     5,
			wantVotedFor: "",
		},
		{
			name:         "up to date candidate granted",
			args:         transport.RequestVoteArgs{Term: 5, CandidateID: "n2", LastLogTerm: 3, LastLogIndex: 1},
			wantGranted:  true,
			wantTerm:     5,
			wantVotedFor: "n2",
		},
		{
			name:         "second candidate same term rejected",
			args:         transport.RequestVoteArgs{Term: 5, CandidateID: "n3", LastLogTerm: 3, LastLogIndex: 1},
			wantGranted:  false,
			wantTerm:     5,
			wantVotedFor: "n2",
		},
		{
			name:         "higher term grants and resets vote",
			args:         transport.RequestVoteArgs{Term: 6, CandidateID: "n3", LastLogTerm: 3, LastLogIndex: 1},
			wantGranted:  true,
			wantTerm:     6,
			wantVotedFor: "n3",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reply := node.RequestVote(tc.args)
			if reply.VoteGranted != tc.wantGranted {
				t.Fatalf("VoteGranted = %v, want %v", reply.VoteGranted, tc.wantGranted)
			}
			if reply.Term != tc.wantTerm {
				t.Fatalf("reply term = %d, want %d", reply.Term, tc.wantTerm)
			}
			if node.votedFor != tc.wantVotedFor {
				t.Fatalf("votedFor = %q, want %q", node.votedFor, tc.wantVotedFor)
			}
		})
	}

	stored, err := node.storage.LoadState()
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if stored.CurrentTerm != 6 || stored.VotedFor != "n3" {
		t.Fatalf("persisted state = %+v, want term 6 vote n3", stored)
	}
}

func TestRequestVoteRejectsShorterLogWithSameTerm(t *testing.T) {
	node := newStandaloneNode(t, "n1", []string{"n1", "n2", "n3"})
	node.currentTerm = 5
	setLog(node,
		transport.LogEntry{Term: 2, Index: 1},
		transport.LogEntry{Term: 3, Index: 2},
	)

	reply := node.RequestVote(transport.RequestVoteArgs{
		Term:         6,
		CandidateID:  "n2",
		LastLogTerm:  3,
		LastLogIndex: 1,
	})
	if reply.VoteGranted {
		t.Fatal("vote granted to candidate with shorter log")
	}
}

func TestLeaderStepsDownOnHigherTerm(t *testing.T) {
	node := newStandaloneNode(t, "n1", []string{"n1", "n2", "n3"})
	node.currentTerm = 5
	node.role = Leader
	node.votedFor = "n1"
	node.leaderID = "n1"

	reply := node.AppendEntries(transport.AppendEntriesArgs{Term: 6, LeaderID: "n2"})
	if !reply.Success {
		t.Fatal("AppendEntries rejected")
	}
	if node.role != Follower {
		t.Fatalf("role = %s, want follower", node.role)
	}
	if node.currentTerm != 6 || node.leaderID != "n2" || node.votedFor != "" {
		t.Fatalf("state = term %d leader %q votedFor %q", node.currentTerm, node.leaderID, node.votedFor)
	}
}

func TestPersistentStateSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage: %v", err)
	}

	opts := Options{
		ID:                 "n1",
		Peers:              []string{"n1"},
		Transport:          transport.NewNetwork(1).Client("n1"),
		Storage:            storage,
		ElectionTimeoutMin: 20 * time.Millisecond,
		ElectionTimeoutMax: 40 * time.Millisecond,
		HeartbeatInterval:  5 * time.Millisecond,
		RandSeed:           7,
		Logger:             testLogger(),
	}

	node, err := NewNode(opts)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	node.Start()
	waitForRole(t, node, "leader", 2*time.Second)
	term := node.Status().Term
	node.Shutdown()

	stored, err := storage.LoadState()
	if err != nil {
		t.Fatalf("LoadState: %v", err)
	}
	if stored.CurrentTerm != term {
		t.Fatalf("stored term = %d, want %d", stored.CurrentTerm, term)
	}
	if stored.VotedFor != "n1" {
		t.Fatalf("stored votedFor = %q, want n1", stored.VotedFor)
	}

	restartedStorage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen storage: %v", err)
	}
	restartOpts := opts
	restartOpts.Storage = restartedStorage

	restarted, err := NewNode(restartOpts)
	if err != nil {
		t.Fatalf("NewNode after restart: %v", err)
	}
	restarted.Start()
	defer restarted.Shutdown()
	waitForRole(t, restarted, "leader", 2*time.Second)

	if got := restarted.Status().Term; got <= term {
		t.Fatalf("term after restart = %d, want > %d", got, term)
	}
}
