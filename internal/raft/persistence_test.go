package raft

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"raftkv/internal/testcluster"
	"raftkv/internal/transport"
)

// proposeOnLeader retries across a leadership change under file I/O load.
func proposeOnLeader(t *testing.T, c *testcluster.Cluster, command []byte) int {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		leaders := make([]string, 0, 1)
		for id, node := range c.Nodes {
			if node.(*Node).Status().Role == "leader" {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) > 1 {
			t.Fatalf("multiple leaders: %v", leaders)
		}
		if len(leaders) == 1 {
			index, _, err := c.Nodes[leaders[0]].(*Node).Propose(command)
			if err == nil {
				return index
			}
			var notLeader *NotLeaderError
			if !errors.As(err, &notLeader) {
				t.Fatalf("Propose: %v", err)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader accepted the proposal")
	return 0
}

func testEntries() []transport.LogEntry {
	return []transport.LogEntry{
		{Term: 1, Index: 1, Command: []byte("a")},
		{Term: 1, Index: 2, Command: []byte("b")},
		{Term: 2, Index: 3, Command: []byte("c")},
	}
}

func TestFileStorageLogRoundTripAndTruncate(t *testing.T) {
	dir := t.TempDir()

	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage: %v", err)
	}
	if err := storage.AppendLog(testEntries()...); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	if err := storage.TruncateLog(3); err != nil {
		t.Fatalf("TruncateLog: %v", err)
	}
	if err := storage.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	got, err := reopened.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("entries = %d, want 2", len(got))
	}
	if string(got[0].Command) != "a" || string(got[1].Command) != "b" {
		t.Fatalf("unexpected entries: %+v", got)
	}

	if err := reopened.AppendLog(transport.LogEntry{Term: 3, Index: 3, Command: []byte("c2")}); err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened: %v", err)
	}

	again, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen again: %v", err)
	}
	defer again.Close()
	got, err = again.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog again: %v", err)
	}
	if len(got) != 3 || string(got[2].Command) != "c2" {
		t.Fatalf("unexpected entries after second reopen: %+v", got)
	}
}

func TestFileStorageRejectsNonContiguousAppend(t *testing.T) {
	storage, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewFileStorage: %v", err)
	}
	defer storage.Close()

	if err := storage.AppendLog(transport.LogEntry{Term: 1, Index: 2}); err == nil {
		t.Fatal("expected error for index 2 on an empty log")
	}
}

func TestFileStorageTruncatesIncompleteTail(t *testing.T) {
	dir := t.TempDir()

	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage: %v", err)
	}
	if err := storage.AppendLog(testEntries()...); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	if err := storage.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	path := filepath.Join(dir, walFileName)
	good, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("OpenFile: %v", err)
	}
	// A plausible header followed by a truncated payload: simulates a crash
	// in the middle of a record write.
	if _, err := f.Write([]byte{0, 0, 0, 32, 1, 2, 3}); err != nil {
		t.Fatalf("Write partial record: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close partial: %v", err)
	}

	reopened, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	got, err := reopened.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	if len(got) != len(testEntries()) {
		t.Fatalf("entries = %d, want %d", len(got), len(testEntries()))
	}

	after, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat after recovery: %v", err)
	}
	if after.Size() != good.Size() {
		t.Fatalf("wal size = %d, want %d after truncating crash tail", after.Size(), good.Size())
	}
}

func TestFileStorageTruncatesCorruptCRCTail(t *testing.T) {
	dir := t.TempDir()

	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage: %v", err)
	}
	if err := storage.AppendLog(testEntries()[:2]...); err != nil {
		t.Fatalf("AppendLog: %v", err)
	}
	if err := storage.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	path := filepath.Join(dir, walFileName)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data[len(data)-1] ^= 0xff // break the last record's CRC
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	reopened, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	got, err := reopened.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	if len(got) != 1 || string(got[0].Command) != "a" {
		t.Fatalf("entries = %+v, want only entry 1", got)
	}
}

func TestRestartRecoversLogAndReapplies(t *testing.T) {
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
		RandSeed:           11,
		Logger:             testLogger(),
	}

	node, err := NewNode(opts)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	node.Start()
	waitForRole(t, node, "leader", 2*time.Second)

	for _, command := range []string{"a", "b"} {
		index, _, err := node.Propose([]byte(command))
		if err != nil {
			t.Fatalf("Propose(%s): %v", command, err)
		}
		waitForIndex(t, node, index, 2*time.Second)
	}
	node.Shutdown()

	reopened, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen storage: %v", err)
	}
	recovered, err := reopened.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	if len(recovered) != 3 {
		t.Fatalf("recovered entries = %d, want 3 (no-op + 2 commands)", len(recovered))
	}
	if string(recovered[1].Command) != "a" || string(recovered[2].Command) != "b" {
		t.Fatalf("unexpected recovered commands: %q, %q", recovered[1].Command, recovered[2].Command)
	}

	opts.Storage = reopened
	restarted, err := NewNode(opts)
	if err != nil {
		t.Fatalf("NewNode after restart: %v", err)
	}
	restarted.Start()
	defer restarted.Shutdown()
	waitForRole(t, restarted, "leader", 2*time.Second)

	// The new leader appends a no-op at index 4 and commits the whole log.
	entries := collectEntries(t, restarted, 4, 3*time.Second)
	if string(entries[2].Command) != "a" || string(entries[3].Command) != "b" {
		t.Fatalf("reapplied commands = %q, %q", entries[2].Command, entries[3].Command)
	}
}

func TestConflictTruncationIsPersisted(t *testing.T) {
	dir := t.TempDir()

	storage, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage: %v", err)
	}
	node, err := NewNode(Options{
		ID:                 "n1",
		Peers:              []string{"n1"},
		Transport:          transport.NewNetwork(1).Client("n1"),
		Storage:            storage,
		ElectionTimeoutMin: 20 * time.Millisecond,
		ElectionTimeoutMax: 40 * time.Millisecond,
		HeartbeatInterval:  5 * time.Millisecond,
		RandSeed:           12,
		Logger:             testLogger(),
	})
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}

	reply := node.AppendEntries(transport.AppendEntriesArgs{
		Term:         1,
		LeaderID:     "n2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []transport.LogEntry{{Term: 1, Index: 1, Command: []byte("old")}},
	})
	if !reply.Success {
		t.Fatal("initial append rejected")
	}

	reply = node.AppendEntries(transport.AppendEntriesArgs{
		Term:         2,
		LeaderID:     "n2",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []transport.LogEntry{{Term: 2, Index: 1, Command: []byte("new")}},
	})
	if !reply.Success {
		t.Fatal("conflicting append rejected")
	}
	node.Shutdown()

	reopened, err := NewFileStorage(dir)
	if err != nil {
		t.Fatalf("reopen storage: %v", err)
	}
	defer reopened.Close()
	got, err := reopened.LoadLog()
	if err != nil {
		t.Fatalf("LoadLog: %v", err)
	}
	if len(got) != 1 || got[0].Term != 2 || string(got[0].Command) != "new" {
		t.Fatalf("persisted log = %+v, want term 2 command new", got)
	}
}

func newFileNode(t *testing.T, id string, peers []string, net *transport.Network, dir string, seed int64) *Node {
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
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 600 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		RandSeed:           seed,
		Logger:             testLogger(),
	})
	if err != nil {
		t.Fatalf("NewNode(%s): %v", id, err)
	}
	return node
}

func newPersistentCluster(t *testing.T, n int) (*testcluster.Cluster, map[string]string, []string) {
	t.Helper()

	root := t.TempDir()
	dirs := make(map[string]string, n)
	var peers []string
	index := 0

	c := testcluster.Start(n, func(id string, ids []string, net *transport.Network) testcluster.Node {
		if peers == nil {
			peers = append([]string(nil), ids...)
		}
		index++
		dirs[id] = filepath.Join(root, id)
		node := newFileNode(t, id, ids, net, dirs[id], int64(index))
		node.Start()
		return node
	})
	return c, dirs, peers
}

func TestRestartedFollowerCatchesUp(t *testing.T) {
	c, dirs, peers := newPersistentCluster(t, 3)
	defer c.Shutdown()

	leader := waitForLeader(t, c)

	var lastCommitted int
	for _, command := range []string{"a", "b"} {
		lastCommitted = proposeOnLeader(t, c, []byte(command))
	}
	for _, node := range c.Nodes {
		collectEntries(t, node.(*Node), lastCommitted, 3*time.Second)
	}

	var followerID string
	for id := range c.Nodes {
		if id != leader {
			followerID = id
			break
		}
	}
	c.Kill(followerID)

	index := proposeOnLeader(t, c, []byte("c"))
	waitForCommit(t, c.Nodes[waitForLeader(t, c)].(*Node), index, 2*time.Second)

	restarted := newFileNode(t, followerID, peers, c.Net, dirs[followerID], 99)

	restarted.mu.Lock()
	recoveredLast := restarted.log.LastIndex()
	// Keep the restarted node from campaigning; this test is about catch-up.
	restarted.electionMin = 2 * time.Second
	restarted.electionMax = 3 * time.Second
	restarted.mu.Unlock()

	if recoveredLast < lastCommitted {
		t.Fatalf("recovered last index = %d, want >= %d", recoveredLast, lastCommitted)
	}

	c.Add(followerID, restarted)
	restarted.Start()

	waitForLastLog(t, restarted, index, 3*time.Second)
	entry := waitForIndex(t, restarted, index, 3*time.Second)
	if string(entry.Command) != "c" {
		t.Fatalf("restarted follower applied %q, want c", entry.Command)
	}
}
