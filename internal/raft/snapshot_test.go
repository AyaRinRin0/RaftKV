package raft

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"raftkv/internal/testcluster"
	"raftkv/internal/transport"
)

// testState is a small deterministic key-value state machine for snapshot
// tests. Commands have the form "key=value"; no-op entries are ignored.
type testState struct {
	mu   sync.Mutex
	data map[string]string
}

func newTestState() *testState {
	return &testState{data: make(map[string]string)}
}

func (s *testState) Apply(entry transport.LogEntry) {
	if len(entry.Command) == 0 {
		return
	}
	key, value, ok := splitCommand(string(entry.Command))
	if !ok {
		return
	}
	s.mu.Lock()
	s.data[key] = value
	s.mu.Unlock()
}

func (s *testState) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Marshal(s.data)
}

func (s *testState) Restore(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(data) == 0 {
		s.data = make(map[string]string)
		return nil
	}
	var restored map[string]string
	if err := json.Unmarshal(data, &restored); err != nil {
		return err
	}
	s.data = restored
	return nil
}

func (s *testState) get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	value, ok := s.data[key]
	return value, ok
}

func splitCommand(command string) (key, value string, ok bool) {
	for i := 0; i < len(command); i++ {
		if command[i] == '=' {
			return command[:i], command[i+1:], true
		}
	}
	return "", "", false
}

func waitForStatus(t *testing.T, node *Node, desc string, timeout time.Duration, cond func(Status) bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond(node.Status()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %s: timed out waiting for %s (status %+v)", node.id, desc, node.Status())
}

func waitForKey(t *testing.T, sm *testState, key, want string, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got, ok := sm.get(key); ok && got == want {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	got, ok := sm.get(key)
	t.Fatalf("state key %q = %q (present=%v), want %q", key, got, ok, want)
}

func TestSnapshotCompactsLogAndRestores(t *testing.T) {
	dir := t.TempDir()
	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage: %v", err)
	}

	state := newTestState()
	node, err := NewNode(Options{
		ID:                 "n1",
		Peers:              []string{"n1"},
		Transport:          transport.NewNetwork(1).Client("n1"),
		Storage:            storage,
		StateMachine:       state,
		SnapshotThreshold:  4,
		ElectionTimeoutMin: 20 * time.Millisecond,
		ElectionTimeoutMax: 40 * time.Millisecond,
		HeartbeatInterval:  5 * time.Millisecond,
		RandSeed:           21,
		Logger:             testLogger(),
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	node.Start()
	waitForRole(t, node, "leader", 2*time.Second)

	for _, command := range []string{"a=1", "b=2", "c=3", "d=4", "e=5"} {
		if _, _, err := node.Propose([]byte(command)); err != nil {
			t.Fatalf("Propose(%s): %v", command, err)
		}
	}

	waitForStatus(t, node, "entries applied", 3*time.Second, func(st Status) bool {
		return st.LastApplied >= 6
	})
	waitForStatus(t, node, "snapshot at index 4", 3*time.Second, func(st Status) bool {
		return st.LastSnapshotIndex >= 4 && st.BaseIndex >= 4
	})

	// Entries after the snapshot boundary stay in the WAL.
	entries, err := storage.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	if len(entries) != 2 || entries[0].Index != 5 || entries[1].Index != 6 {
		t.Fatalf("post-snapshot WAL entries = %+v, want indices 5 and 6", entries)
	}

	snapshot, err := storage.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if snapshot == nil || snapshot.LastIncludedIndex != 4 {
		t.Fatalf("snapshot = %+v, want last included index 4", snapshot)
	}

	if _, ok := state.get("c"); !ok {
		t.Fatal("state machine lost c before snapshot")
	}
	node.Shutdown()

	reopened, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen storage: %v", err)
	}
	restoredState := newTestState()
	restarted, err := NewNode(Options{
		ID:                 "n1",
		Peers:              []string{"n1"},
		Transport:          transport.NewNetwork(2).Client("n1"),
		Storage:            reopened,
		StateMachine:       restoredState,
		SnapshotThreshold:  4,
		ElectionTimeoutMin: 20 * time.Millisecond,
		ElectionTimeoutMax: 40 * time.Millisecond,
		HeartbeatInterval:  5 * time.Millisecond,
		RandSeed:           22,
		Logger:             testLogger(),
	})
	if err != nil {
		t.Fatalf("NewNode after restart: %v", err)
	}

	if got, ok := restoredState.get("c"); !ok || got != "3" {
		t.Fatalf("restored state c = %q (present=%v), want 3", got, ok)
	}
	if st := restarted.Status(); st.LastSnapshotIndex != 4 {
		t.Fatalf("restarted snapshot index = %d, want 4", st.LastSnapshotIndex)
	}

	restarted.Start()
	defer restarted.Shutdown()
	waitForRole(t, restarted, "leader", 2*time.Second)
	waitForKey(t, restoredState, "e", "5", 3*time.Second)
}

func newSnapshotNode(t *testing.T, id string, peers []string, net *transport.Network, dir string, seed int64, sm StateMachine, threshold int) *Node {
	t.Helper()

	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage(%s): %v", id, err)
	}
	node, err := NewNode(Options{
		ID:                 id,
		Peers:              peers,
		Transport:          net.Client(id),
		Storage:            storage,
		StateMachine:       sm,
		SnapshotThreshold:  threshold,
		ElectionTimeoutMin: 100 * time.Millisecond,
		ElectionTimeoutMax: 200 * time.Millisecond,
		HeartbeatInterval:  20 * time.Millisecond,
		RandSeed:           seed,
		Logger:             testLogger(),
	})
	if err != nil {
		t.Fatalf("NewNode(%s): %v", id, err)
	}
	return node
}

func newSnapshotCluster(t *testing.T, n, threshold int) (*testcluster.Cluster, map[string]string, map[string]*testState, []string) {
	t.Helper()

	root := t.TempDir()
	dirs := make(map[string]string, n)
	states := make(map[string]*testState, n)
	var peers []string
	index := 0

	c := testcluster.Start(n, func(id string, ids []string, net *transport.Network) testcluster.Node {
		if peers == nil {
			peers = append([]string(nil), ids...)
		}
		index++
		dirs[id] = filepath.Join(root, id)
		states[id] = newTestState()
		node := newSnapshotNode(t, id, ids, net, dirs[id], int64(index), states[id], threshold)
		node.Start()
		return node
	})
	return c, dirs, states, peers
}

func TestInstallSnapshotCatchesUpLaggingFollower(t *testing.T) {
	c, dirs, states, peers := newSnapshotCluster(t, 3, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	leaderNode := c.Nodes[leader].(*Node)

	for _, command := range []string{"a=1", "b=2"} {
		if _, _, err := leaderNode.Propose([]byte(command)); err != nil {
			t.Fatalf("Propose(%s): %v", command, err)
		}
	}
	waitForStatus(t, leaderNode, "first entries applied", 3*time.Second, func(st Status) bool {
		return st.LastApplied >= 3
	})

	var followerID string
	for id := range c.Nodes {
		if id != leader {
			followerID = id
			break
		}
	}
	followerNode := c.Nodes[followerID].(*Node)
	waitForStatus(t, followerNode, "follower caught up to index 3", 3*time.Second, func(st Status) bool {
		return st.LastApplied >= 3
	})

	c.Kill(followerID)

	for _, command := range []string{"c=3", "d=4", "e=5", "f=6"} {
		if _, _, err := leaderNode.Propose([]byte(command)); err != nil {
			t.Fatalf("Propose(%s): %v", command, err)
		}
	}
	waitForStatus(t, leaderNode, "snapshot at index 6", 5*time.Second, func(st Status) bool {
		return st.LastSnapshotIndex >= 6 && st.LastApplied >= 7
	})
	leaderLast := leaderNode.Status().LastLogIndex
	if leaderNode.Status().BaseIndex < 6 {
		t.Fatalf("leader base index = %d, want >= 6", leaderNode.Status().BaseIndex)
	}

	freshState := newTestState()
	states[followerID] = freshState
	restarted := newSnapshotNode(t, followerID, peers, c.Net, dirs[followerID], 99, freshState, 3)

	restarted.mu.Lock()
	restarted.electionMin = 2 * time.Second
	restarted.electionMax = 3 * time.Second
	restarted.mu.Unlock()

	c.Add(followerID, restarted)
	restarted.Start()

	waitForStatus(t, restarted, "snapshot installed and log caught up", 5*time.Second, func(st Status) bool {
		return st.BaseIndex >= 6 && st.LastLogIndex >= leaderLast && st.LastApplied >= leaderLast
	})
	if st := restarted.Status(); st.LastSnapshotIndex < 6 {
		t.Fatalf("follower snapshot index = %d, want >= 6", st.LastSnapshotIndex)
	}

	for key, want := range map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": "5", "f": "6"} {
		waitForKey(t, freshState, key, want, time.Second)
	}
}

// TestInstallSnapshotRecoversFollowerWithLostData covers a follower whose disk
// is wiped while the leader still remembers an old matchIndex. Backtracking
// must force InstallSnapshot instead of spinning on a compacted prefix.
func TestInstallSnapshotRecoversFollowerWithLostData(t *testing.T) {
	c, dirs, states, peers := newSnapshotCluster(t, 3, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)
	leaderNode := c.Nodes[leader].(*Node)

	for _, command := range []string{"a=1", "b=2"} {
		if _, _, err := leaderNode.Propose([]byte(command)); err != nil {
			t.Fatalf("Propose(%s): %v", command, err)
		}
	}
	waitForStatus(t, leaderNode, "first entries applied", 3*time.Second, func(st Status) bool {
		return st.LastApplied >= 3
	})

	var followerID string
	for id := range c.Nodes {
		if id != leader {
			followerID = id
			break
		}
	}
	waitForStatus(t, c.Nodes[followerID].(*Node), "follower caught up", 3*time.Second, func(st Status) bool {
		return st.LastApplied >= 3
	})

	c.Kill(followerID)
	if err := os.RemoveAll(dirs[followerID]); err != nil {
		t.Fatalf("remove follower data: %v", err)
	}

	for _, command := range []string{"c=3", "d=4", "e=5", "f=6"} {
		if _, _, err := leaderNode.Propose([]byte(command)); err != nil {
			t.Fatalf("Propose(%s): %v", command, err)
		}
	}
	waitForStatus(t, leaderNode, "snapshot at index 6", 5*time.Second, func(st Status) bool {
		return st.LastSnapshotIndex >= 6 && st.LastApplied >= 7
	})
	leaderLast := leaderNode.Status().LastLogIndex

	freshState := newTestState()
	states[followerID] = freshState
	restarted := newSnapshotNode(t, followerID, peers, c.Net, dirs[followerID], 100, freshState, 3)

	restarted.mu.Lock()
	restarted.electionMin = 2 * time.Second
	restarted.electionMax = 3 * time.Second
	restarted.mu.Unlock()

	c.Add(followerID, restarted)
	restarted.Start()

	waitForStatus(t, restarted, "snapshot after data loss", 5*time.Second, func(st Status) bool {
		return st.BaseIndex >= 6 && st.LastLogIndex >= leaderLast && st.LastApplied >= leaderLast
	})
	for key, want := range map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "e": "5", "f": "6"} {
		waitForKey(t, freshState, key, want, time.Second)
	}
}
