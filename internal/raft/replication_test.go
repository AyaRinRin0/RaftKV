package raft

import (
	"context"
	"errors"
	"testing"
	"time"

	"raftkv/internal/transport"
)

func waitForIndex(t *testing.T, node *Node, index int, timeout time.Duration) transport.LogEntry {
	t.Helper()

	deadline := time.After(timeout)
	for {
		select {
		case entry := <-node.ApplyCh():
			if entry.Index == index {
				return entry
			}
		case <-deadline:
			t.Fatalf("node %s: timed out waiting for index %d (status %+v)", node.id, index, node.Status())
		}
	}
}

func collectEntries(t *testing.T, node *Node, lastIndex int, timeout time.Duration) map[int]transport.LogEntry {
	t.Helper()

	got := make(map[int]transport.LogEntry)
	deadline := time.After(timeout)
	for {
		if _, ok := got[lastIndex]; ok {
			return got
		}
		select {
		case entry := <-node.ApplyCh():
			got[entry.Index] = entry
		case <-deadline:
			t.Fatalf("node %s: timed out waiting for index %d (got %d entries, status %+v)",
				node.id, lastIndex, len(got), node.Status())
		}
	}
}

func waitForCommit(t *testing.T, node *Node, index int, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if node.Status().CommitIndex >= index {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %s: commitIndex = %d, want >= %d", node.id, node.Status().CommitIndex, index)
}

func waitForLastLog(t *testing.T, node *Node, index int, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if node.Status().LastLogIndex >= index {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %s: lastLogIndex = %d, want >= %d", node.id, node.Status().LastLogIndex, index)
}

func TestSingleNodeProposeApplies(t *testing.T) {
	c := newTestCluster(t, 1)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	node := c.Nodes[leader].(*Node)

	index, term, err := node.Propose([]byte("set a=1"))
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	if term == 0 {
		t.Fatal("Propose returned term 0")
	}

	entry := waitForIndex(t, node, index, 2*time.Second)
	if string(entry.Command) != "set a=1" {
		t.Fatalf("command = %q, want set a=1", entry.Command)
	}
	if node.Status().CommitIndex < index {
		t.Fatalf("commitIndex = %d, want >= %d", node.Status().CommitIndex, index)
	}
}

func TestLeaderReplicatesEntriesToAll(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	leaderNode := c.Nodes[leader].(*Node)

	commands := [][]byte{
		[]byte("put x 1"),
		[]byte("put y 2"),
		[]byte("delete x"),
	}
	for _, command := range commands {
		if _, _, err := leaderNode.Propose(command); err != nil {
			t.Fatalf("Propose(%q): %v", command, err)
		}
	}
	lastIndex := leaderNode.Status().LastLogIndex
	if lastIndex != len(commands)+1 {
		t.Fatalf("lastIndex = %d, want %d (no-op + commands)", lastIndex, len(commands)+1)
	}

	for id, node := range c.Nodes {
		entries := collectEntries(t, node.(*Node), lastIndex, 3*time.Second)

		noop, ok := entries[1]
		if !ok {
			t.Fatalf("%s: missing no-op entry at index 1", id)
		}
		if len(noop.Command) != 0 {
			t.Fatalf("%s: no-op command = %q, want empty", id, noop.Command)
		}

		for i, command := range commands {
			entry, ok := entries[i+2]
			if !ok {
				t.Fatalf("%s: missing entry at index %d", id, i+2)
			}
			if string(entry.Command) != string(command) {
				t.Fatalf("%s: entry %d = %q, want %q", id, i+2, entry.Command, command)
			}
		}
	}
}

func TestProposeOnFollowerReturnsLeaderHint(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	var follower *Node
	for id, node := range c.Nodes {
		if id != leader {
			follower = node.(*Node)
			break
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for follower.Status().LeaderID != leader && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if follower.Status().LeaderID != leader {
		t.Fatalf("follower leader hint = %q, want %q", follower.Status().LeaderID, leader)
	}

	_, _, err := follower.Propose([]byte("put x 1"))
	var notLeader *NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("err = %v, want NotLeaderError", err)
	}
	if notLeader.LeaderID != leader {
		t.Fatalf("leader hint = %q, want %q", notLeader.LeaderID, leader)
	}
}

func TestLeaderAppendsNoOpForCurrentTerm(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	node := c.Nodes[leader].(*Node)

	node.mu.Lock()
	entry, ok := node.log.Entry(1)
	term := node.currentTerm
	node.mu.Unlock()

	if !ok {
		t.Fatal("leader log is empty")
	}
	if entry.Term != term {
		t.Fatalf("no-op term = %d, want %d", entry.Term, term)
	}
	if len(entry.Command) != 0 {
		t.Fatalf("no-op command = %q, want empty", entry.Command)
	}
}

func TestLaggingFollowerCatchesUp(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	leaderNode := c.Nodes[leader].(*Node)

	var followerID string
	for id := range c.Nodes {
		if id != leader {
			followerID = id
			break
		}
	}
	follower := c.Nodes[followerID].(*Node)

	// Keep the isolated follower from campaigning while it misses heartbeats;
	// the test is about log catch-up, not a term change.
	follower.mu.Lock()
	follower.electionMin = 2 * time.Second
	follower.electionMax = 3 * time.Second
	follower.resetElectionDeadlineLocked()
	follower.mu.Unlock()
	follower.signalReset()

	// Isolate one follower from the leader in both directions.
	c.Net.BlockBoth(leader, followerID)

	index, _, err := leaderNode.Propose([]byte("put only-majority 1"))
	if err != nil {
		t.Fatalf("Propose: %v", err)
	}
	waitForCommit(t, leaderNode, index, 2*time.Second)

	if follower.Status().LastLogIndex >= index {
		t.Fatalf("isolated follower already has index %d; partition failed", index)
	}

	c.Net.UnblockBoth(leader, followerID)

	waitForLastLog(t, follower, index, 3*time.Second)
	entry := waitForIndex(t, follower, index, 3*time.Second)
	if string(entry.Command) != "put only-majority 1" {
		t.Fatalf("follower applied %q", entry.Command)
	}
}

func TestAppendEntriesConflictReply(t *testing.T) {
	node := newStandaloneNode(t, "n1", []string{"n1", "n2", "n3"})
	node.currentTerm = 1
	setLog(node,
		transport.LogEntry{Term: 1, Index: 1},
		transport.LogEntry{Term: 2, Index: 2},
		transport.LogEntry{Term: 2, Index: 3},
	)

	reply := node.AppendEntries(transport.AppendEntriesArgs{
		Term: 3, LeaderID: "n2", PrevLogIndex: 3, PrevLogTerm: 1,
	})
	if reply.Success {
		t.Fatal("expected rejection for term mismatch")
	}
	if reply.ConflictTerm != 2 || reply.ConflictIndex != 2 {
		t.Fatalf("conflict = term %d index %d, want term 2 index 2", reply.ConflictTerm, reply.ConflictIndex)
	}

	reply = node.AppendEntries(transport.AppendEntriesArgs{
		Term: 3, LeaderID: "n2", PrevLogIndex: 5, PrevLogTerm: 3,
	})
	if reply.Success {
		t.Fatal("expected rejection for prev index beyond log")
	}
	if reply.ConflictIndex != 4 {
		t.Fatalf("conflict index = %d, want 4", reply.ConflictIndex)
	}

	reply = node.AppendEntries(transport.AppendEntriesArgs{
		Term:         3,
		LeaderID:     "n2",
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		Entries:      []transport.LogEntry{{Term: 3, Index: 2}},
		LeaderCommit: 2,
	})
	if !reply.Success {
		t.Fatal("expected conflicting entries to be accepted")
	}
	if node.log.LastIndex() != 2 || node.log.Term(2) != 3 || node.log.Term(3) != 0 {
		t.Fatalf("log after truncate: last=%d term(2)=%d term(3)=%d",
			node.log.LastIndex(), node.log.Term(2), node.log.Term(3))
	}
	if node.commitIndex != 2 {
		t.Fatalf("commitIndex = %d, want 2", node.commitIndex)
	}
}

func TestAppendEntriesDoesNotTruncateMatchingEntries(t *testing.T) {
	node := newStandaloneNode(t, "n1", []string{"n1", "n2", "n3"})
	node.currentTerm = 2
	setLog(node,
		transport.LogEntry{Term: 1, Index: 1},
		transport.LogEntry{Term: 1, Index: 2},
	)

	reply := node.AppendEntries(transport.AppendEntriesArgs{
		Term:         2,
		LeaderID:     "n2",
		PrevLogIndex: 2,
		PrevLogTerm:  1,
		Entries:      []transport.LogEntry{{Term: 1, Index: 2}},
	})
	if !reply.Success {
		t.Fatal("expected success")
	}
	if node.log.LastIndex() != 2 || node.log.Term(2) != 1 {
		t.Fatalf("matching entry was disturbed: last=%d term(2)=%d", node.log.LastIndex(), node.log.Term(2))
	}
}

func TestReadIndexRequiresQuorum(t *testing.T) {
	c := newTestCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	node := c.Nodes[leader].(*Node)
	for _, id := range c.IDs() {
		if id != leader {
			c.Net.BlockBoth(leader, id)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := node.ReadIndex(ctx); err == nil {
		t.Fatal("ReadIndex succeeded without a quorum")
	}
}

func TestCommitOnlyAdvancesForCurrentTerm(t *testing.T) {
	node := newStandaloneNode(t, "n1", []string{"n1", "n2", "n3"})
	node.role = Leader
	node.currentTerm = 2
	node.matchIndex = map[string]int{"n2": 2, "n3": 0}
	node.nextIndex = map[string]int{"n2": 3, "n3": 1}
	setLog(node,
		transport.LogEntry{Term: 1, Index: 1},
		transport.LogEntry{Term: 1, Index: 2},
	)

	node.advanceCommitLocked()
	if node.commitIndex != 0 {
		t.Fatalf("committed old-term entries: commitIndex = %d, want 0", node.commitIndex)
	}

	node.log.Append(transport.LogEntry{Term: 2, Index: 3})
	node.matchIndex["n2"] = 3
	node.advanceCommitLocked()
	if node.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 after current-term majority", node.commitIndex)
	}
}
