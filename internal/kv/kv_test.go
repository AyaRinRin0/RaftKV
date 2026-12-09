package kv

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"raftkv/internal/raft"
	"raftkv/internal/testcluster"
	"raftkv/internal/transport"
)

func kvTestLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newKVCluster(t *testing.T, n int) (*testcluster.Cluster, map[string]*Server) {
	t.Helper()

	servers := make(map[string]*Server, n)
	index := 0
	c := testcluster.Start(n, func(id string, peers []string, net *transport.Network) testcluster.Node {
		index++
		server := NewServer()
		node, err := raft.NewNode(raft.Options{
			ID:                 id,
			Peers:              peers,
			Transport:          net.Client(id),
			Storage:            raft.NewMemoryStorage(),
			StateMachine:       server,
			SnapshotThreshold:  -1,
			ElectionTimeoutMin: 40 * time.Millisecond,
			ElectionTimeoutMax: 90 * time.Millisecond,
			HeartbeatInterval:  10 * time.Millisecond,
			RandSeed:           int64(index),
			Logger:             kvTestLogger(),
		})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		server.SetNode(node)
		node.Start()
		servers[id] = server
		return node
	})
	return c, servers
}

func waitLeader(t *testing.T, c *testcluster.Cluster) string {
	t.Helper()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		leaders := make([]string, 0, 1)
		for id, node := range c.Nodes {
			if node.(*raft.Node).Status().Role == "leader" {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		if len(leaders) > 1 {
			t.Fatalf("multiple leaders: %v", leaders)
		}
		time.Sleep(5 * time.Millisecond)
	}
	var b strings.Builder
	for id, node := range c.Nodes {
		fmt.Fprintf(&b, "%s=%+v; ", id, node.(*raft.Node).Status())
	}
	t.Fatalf("no leader elected in time (%s)", b.String())
	return ""
}

func waitNodeLeader(t *testing.T, node *raft.Node) {
	t.Helper()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if node.Status().Role == "leader" {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %s role = %s, want leader", node.Status().ID, node.Status().Role)
}

func testCtx(t *testing.T) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 3*time.Second)
}

func TestPutGetDeleteAndList(t *testing.T) {
	c, servers := newKVCluster(t, 3)
	defer c.Shutdown()

	leader := waitLeader(t, c)
	server := servers[leader]

	ctx, cancel := testCtx(t)
	defer cancel()

	put, err := server.Put(ctx, "course", "software engineering", "client-a", 1)
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if put.Index <= 0 {
		t.Fatalf("Put index = %d, want > 0", put.Index)
	}

	get, err := server.Get(ctx, "course", "client-a", 2)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !get.Found || get.Value != "software engineering" {
		t.Fatalf("Get = %+v, want found software engineering", get)
	}

	if _, err := server.Put(ctx, "course2", "distributed systems", "client-a", 3); err != nil {
		t.Fatalf("Put course2: %v", err)
	}
	if keys := server.List("course"); !reflect.DeepEqual(keys, []string{"course", "course2"}) {
		t.Fatalf("List(course) = %v, want [course course2]", keys)
	}

	if _, err := server.Delete(ctx, "course", "client-a", 4); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	get, err = server.Get(ctx, "course", "client-a", 5)
	if err != nil {
		t.Fatalf("Get after delete: %v", err)
	}
	if get.Found {
		t.Fatalf("Get after delete = %+v, want not found", get)
	}
}

func TestReadDoesNotAppendLog(t *testing.T) {
	c, servers := newKVCluster(t, 3)
	defer c.Shutdown()

	leader := waitLeader(t, c)
	server := servers[leader]

	ctx, cancel := testCtx(t)
	defer cancel()

	if _, err := server.Put(ctx, "read-key", "v", "read-client", 1); err != nil {
		t.Fatalf("Put: %v", err)
	}

	leaderNode := c.Nodes[leader].(*raft.Node)
	before := leaderNode.Status().LastLogIndex

	for i := 0; i < 20; i++ {
		result, err := server.Get(ctx, "read-key", "read-client", uint64(i+2))
		if err != nil {
			t.Fatalf("Get %d: %v", i, err)
		}
		if !result.Found || result.Value != "v" {
			t.Fatalf("Get %d = %+v", i, result)
		}
	}

	after := leaderNode.Status().LastLogIndex
	if after != before {
		t.Fatalf("reads appended log entries: before=%d after=%d", before, after)
	}
	if got := server.Metrics().Gets; got < 20 {
		t.Fatalf("get metric = %d, want >= 20", got)
	}
}

func TestFollowerReturnsLeaderHint(t *testing.T) {
	c, servers := newKVCluster(t, 3)
	defer c.Shutdown()

	leader := waitLeader(t, c)
	var followerID string
	for id := range c.Nodes {
		if id != leader {
			followerID = id
			break
		}
	}

	// Wait until the follower has heard from the leader.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if c.Nodes[followerID].(*raft.Node).Status().LeaderID == leader {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	ctx, cancel := testCtx(t)
	defer cancel()

	_, err := servers[followerID].Put(ctx, "x", "1", "client-b", 1)
	var notLeader *raft.NotLeaderError
	if !errors.As(err, &notLeader) {
		t.Fatalf("err = %v, want NotLeaderError", err)
	}
	if notLeader.LeaderID != leader {
		t.Fatalf("leader hint = %q, want %q", notLeader.LeaderID, leader)
	}
}

func TestRequestDeduplication(t *testing.T) {
	c, servers := newKVCluster(t, 3)
	defer c.Shutdown()

	leader := waitLeader(t, c)
	server := servers[leader]

	ctx, cancel := testCtx(t)
	defer cancel()

	first, err := server.Put(ctx, "k", "a", "client-d", 10)
	if err != nil {
		t.Fatalf("first Put: %v", err)
	}
	second, err := server.Put(ctx, "k", "b", "client-d", 10)
	if err != nil {
		t.Fatalf("duplicate Put: %v", err)
	}
	if second.Index != first.Index {
		t.Fatalf("duplicate index = %d, want cached %d", second.Index, first.Index)
	}

	get, err := server.Get(ctx, "k", "client-d", 11)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if get.Value != "a" {
		t.Fatalf("value = %q, want a (duplicate must not re-apply)", get.Value)
	}
}

func TestReadSurvivesLeaderFailover(t *testing.T) {
	c, servers := newKVCluster(t, 3)
	defer c.Shutdown()

	leader := waitLeader(t, c)
	ctx, cancel := testCtx(t)
	defer cancel()

	if _, err := servers[leader].Put(ctx, "config", "v1", "client-e", 1); err != nil {
		t.Fatalf("Put: %v", err)
	}

	c.Kill(leader)
	newLeader := waitLeader(t, c)
	if newLeader == leader {
		t.Fatalf("killed leader %s was re-elected", leader)
	}

	ctx2, cancel2 := testCtx(t)
	defer cancel2()
	get, err := servers[newLeader].Get(ctx2, "config", "client-f", 1)
	if err != nil {
		t.Fatalf("Get after failover: %v", err)
	}
	if !get.Found || get.Value != "v1" {
		t.Fatalf("Get after failover = %+v, want v1", get)
	}
}

func newFileKVNode(t *testing.T, id string, peers []string, net *transport.Network, dir string, threshold int, seed int64) (*raft.Node, *Server) {
	t.Helper()

	storage, err := raft.NewFileStorage(dir)
	if err != nil {
		t.Fatalf("NewFileStorage(%s): %v", id, err)
	}
	server := NewServer()
	node, err := raft.NewNode(raft.Options{
		ID:                 id,
		Peers:              peers,
		Transport:          net.Client(id),
		Storage:            storage,
		StateMachine:       server,
		SnapshotThreshold:  threshold,
		ElectionTimeoutMin: 300 * time.Millisecond,
		ElectionTimeoutMax: 600 * time.Millisecond,
		HeartbeatInterval:  50 * time.Millisecond,
		RandSeed:           seed,
		Logger:             kvTestLogger(),
	})
	if err != nil {
		t.Fatalf("NewNode(%s): %v", id, err)
	}
	server.SetNode(node)
	return node, server
}

func waitKVStatus(t *testing.T, node *raft.Node, desc string, timeout time.Duration, cond func(raft.Status) bool) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond(node.Status()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("node %s: timed out waiting for %s (status %+v)", node.Status().ID, desc, node.Status())
}

func newKVFileCluster(t *testing.T, n, threshold int) (*testcluster.Cluster, map[string]*Server, map[string]string, []string) {
	t.Helper()

	root := t.TempDir()
	servers := make(map[string]*Server, n)
	dirs := make(map[string]string, n)
	var peers []string
	index := 0

	c := testcluster.Start(n, func(id string, ids []string, net *transport.Network) testcluster.Node {
		if peers == nil {
			peers = append([]string(nil), ids...)
		}
		index++
		dirs[id] = filepath.Join(root, id)
		node, server := newFileKVNode(t, id, ids, net, dirs[id], threshold, int64(index))
		node.Start()
		servers[id] = server
		return node
	})
	return c, servers, dirs, peers
}

func TestInstallSnapshotRestoresKVOnFollower(t *testing.T) {
	c, servers, dirs, peers := newKVFileCluster(t, 3, 3)
	defer c.Shutdown()

	leader := waitLeader(t, c)
	leaderNode := c.Nodes[leader].(*raft.Node)
	leaderServer := servers[leader]

	ctx, cancel := testCtx(t)
	defer cancel()
	for i, command := range []struct{ key, value string }{{"a", "1"}, {"b", "2"}} {
		if _, err := leaderServer.Put(ctx, command.key, command.value, "client-i", uint64(i+1)); err != nil {
			t.Fatalf("Put(%s): %v", command.key, err)
		}
	}
	waitKVStatus(t, leaderNode, "leader applied index 3", 3*time.Second, func(st raft.Status) bool {
		return st.LastApplied >= 3
	})

	var followerID string
	for id := range c.Nodes {
		if id != leader {
			followerID = id
			break
		}
	}
	waitKVStatus(t, c.Nodes[followerID].(*raft.Node), "follower caught up", 3*time.Second, func(st raft.Status) bool {
		return st.LastApplied >= 3
	})
	c.Kill(followerID)

	for i, command := range []struct{ key, value string }{
		{"c", "3"}, {"d", "4"}, {"e", "5"}, {"f", "6"},
	} {
		if _, err := leaderServer.Put(ctx, command.key, command.value, "client-i", uint64(i+3)); err != nil {
			t.Fatalf("Put(%s): %v", command.key, err)
		}
	}
	waitKVStatus(t, leaderNode, "leader snapshot at index 6", 5*time.Second, func(st raft.Status) bool {
		return st.LastSnapshotIndex >= 6 && st.LastApplied >= 7
	})
	leaderLast := leaderNode.Status().LastLogIndex

	restartedNode, restartedServer := newFileKVNode(t, followerID, peers, c.Net, dirs[followerID], 3, 99)

	c.Add(followerID, restartedNode)
	restartedNode.Start()

	waitKVStatus(t, restartedNode, "snapshot and log caught up", 5*time.Second, func(st raft.Status) bool {
		return st.BaseIndex >= 6 && st.LastApplied >= leaderLast
	})

	keys := restartedServer.List("")
	want := []string{"a", "b", "c", "d", "e", "f"}
	if !reflect.DeepEqual(keys, want) {
		t.Fatalf("follower keys = %v, want %v", keys, want)
	}
}

func TestSnapshotRestoresKVAndSessions(t *testing.T) {
	dir := t.TempDir()
	peers := []string{"n1"}

	node, server := newFileKVNode(t, "n1", peers, transport.NewNetwork(1), dir, 3, 31)
	node.Start()
	waitNodeLeader(t, node)

	ctx, cancel := testCtx(t)
	defer cancel()

	if _, err := server.Put(ctx, "k1", "a", "client-s", 1); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	if _, err := server.Put(ctx, "k2", "b", "client-s", 2); err != nil {
		t.Fatalf("Put k2: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && node.Status().LastSnapshotIndex < 3 {
		time.Sleep(5 * time.Millisecond)
	}
	if node.Status().LastSnapshotIndex < 3 {
		t.Fatalf("snapshot index = %d, want >= 3", node.Status().LastSnapshotIndex)
	}
	node.Shutdown()

	restartedNode, restartedServer := newFileKVNode(t, "n1", peers, transport.NewNetwork(2), dir, 3, 32)
	restartedNode.Start()
	defer restartedNode.Shutdown()
	waitNodeLeader(t, restartedNode)

	ctx2, cancel2 := testCtx(t)
	defer cancel2()

	// client-s request 2 was the put of k2=b. Reusing it must return the
	// cached response and must not overwrite k1, even after restart.
	duplicate, err := restartedServer.Put(ctx2, "k1", "changed", "client-s", 2)
	if err != nil {
		t.Fatalf("duplicate Put after restart: %v", err)
	}
	if duplicate.Index != 3 {
		t.Fatalf("duplicate index = %d, want cached 3", duplicate.Index)
	}

	get, err := restartedServer.Get(ctx2, "k1", "client-s", 3)
	if err != nil {
		t.Fatalf("Get after restart: %v", err)
	}
	if !get.Found || get.Value != "a" {
		t.Fatalf("Get after restart = %+v, want a", get)
	}

	get, err = restartedServer.Get(ctx2, "k1", "client-s", 4)
	if err != nil {
		t.Fatalf("Get after duplicate: %v", err)
	}
	if get.Value != "a" {
		t.Fatalf("k1 = %q, want a (session must survive snapshot)", get.Value)
	}

	if _, err := restartedServer.Get(ctx2, "k2", "client-s", 5); err != nil {
		t.Fatalf("Get k2: %v", err)
	}
	if keys := restartedServer.List(""); len(keys) != 2 || keys[0] != "k1" || keys[1] != "k2" {
		t.Fatalf("keys after restart = %v, want [k1 k2] in %s", keys, filepath.Base(dir))
	}
}
