package test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"raftkv/internal/kv"
	"raftkv/internal/raft"
	"raftkv/internal/testcluster"
	"raftkv/internal/transport"
)

const (
	electionMin = 100 * time.Millisecond
	electionMax = 200 * time.Millisecond
	heartbeat   = 20 * time.Millisecond
)

type env struct {
	t          *testing.T
	c          *testcluster.Cluster
	servers    map[string]*kv.Server
	dirs       map[string]string
	peers      []string
	threshold  int
	fileBacked bool
}

func testLogger() *slog.Logger {
	if os.Getenv("RAFTKV_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newMemoryEnv(t *testing.T, n int) *env {
	t.Helper()
	return newEnv(t, n, false, -1)
}

func newFileEnv(t *testing.T, n, threshold int) *env {
	t.Helper()
	return newEnv(t, n, true, threshold)
}

func newEnv(t *testing.T, n int, fileBacked bool, threshold int) *env {
	t.Helper()

	e := &env{
		t:          t,
		servers:    make(map[string]*kv.Server, n),
		dirs:       make(map[string]string, n),
		threshold:  threshold,
		fileBacked: fileBacked,
	}

	root := ""
	if fileBacked {
		root = t.TempDir()
	}
	index := 0
	e.c = testcluster.Start(n, func(id string, peers []string, net *transport.Network) testcluster.Node {
		index++
		if e.peers == nil {
			e.peers = append([]string(nil), peers...)
		}

		var storage raft.Storage
		if fileBacked {
			dir := filepath.Join(root, id)
			e.dirs[id] = dir
			fileStorage, err := raft.NewFileStorage(dir)
			if err != nil {
				t.Fatalf("NewFileStorage(%s): %v", id, err)
			}
			storage = fileStorage
		} else {
			storage = raft.NewMemoryStorage()
		}

		server := kv.NewServer()
		node, err := raft.NewNode(raft.Options{
			ID:                 id,
			Peers:              peers,
			Transport:          net.Client(id),
			Storage:            storage,
			StateMachine:       server,
			SnapshotThreshold:  threshold,
			ElectionTimeoutMin: electionMin,
			ElectionTimeoutMax: electionMax,
			HeartbeatInterval:  heartbeat,
			RandSeed:           int64(index),
			Logger:             testLogger(),
		})
		if err != nil {
			t.Fatalf("NewNode(%s): %v", id, err)
		}
		server.SetNode(node)
		node.Start()
		e.servers[id] = server
		return node
	})
	return e
}

func (e *env) node(id string) *raft.Node {
	return e.c.Nodes[id].(*raft.Node)
}

func (e *env) waitLeader(timeout time.Duration) string {
	e.t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders := make([]string, 0, 1)
		for id, node := range e.c.Nodes {
			if node.(*raft.Node).Status().Role == "leader" {
				leaders = append(leaders, id)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		if len(leaders) > 1 {
			e.t.Fatalf("multiple leaders: %v", leaders)
		}
		time.Sleep(5 * time.Millisecond)
	}
	var b []byte
	for id, node := range e.c.Nodes {
		b = append(b, fmt.Sprintf("%s=%+v; ", id, node.(*raft.Node).Status())...)
	}
	e.t.Fatalf("no leader within %s (%s)", timeout, b)
	return ""
}

func (e *env) leaderServer(timeout time.Duration) (string, *kv.Server) {
	e.t.Helper()
	leader := e.waitLeader(timeout)
	return leader, e.servers[leader]
}

// currentLeader returns the leader without failing when there is temporarily
// none, for retry loops under faults.
func (e *env) currentLeader() (string, *kv.Server, bool) {
	leaders := make([]string, 0, 1)
	for id, node := range e.c.Nodes {
		if node.(*raft.Node).Status().Role == "leader" {
			leaders = append(leaders, id)
		}
	}
	if len(leaders) != 1 {
		return "", nil, false
	}
	return leaders[0], e.servers[leaders[0]], true
}

func (e *env) waitStatus(id, desc string, timeout time.Duration, cond func(raft.Status) bool) {
	e.t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond(e.node(id).Status()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.t.Fatalf("node %s: timed out waiting for %s (status %+v)", id, desc, e.node(id).Status())
}

func (e *env) waitNodeStatus(node *raft.Node, desc string, timeout time.Duration, cond func(raft.Status) bool) {
	e.t.Helper()

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond(node.Status()) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.t.Fatalf("node %s: timed out waiting for %s (status %+v)", node.Status().ID, desc, node.Status())
}

func (e *env) put(key, value, clientID string, requestID uint64, timeout time.Duration) kv.Response {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		_, server, ok := e.currentLeader()
		if !ok {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		response, err := server.Put(ctx, key, value, clientID, requestID)
		cancel()
		if err == nil {
			return response
		}
		lastErr = err
		if retryable(err) {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		e.t.Fatalf("Put(%s): %v", key, err)
	}
	e.t.Fatalf("Put(%s) did not succeed in %s: %v", key, timeout, lastErr)
	return kv.Response{}
}

func (e *env) get(key, clientID string, requestID uint64, timeout time.Duration) kv.Response {
	e.t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		_, server, ok := e.currentLeader()
		if !ok {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		response, err := server.Get(ctx, key, clientID, requestID)
		cancel()
		if err == nil {
			return response
		}
		lastErr = err
		if retryable(err) {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		e.t.Fatalf("Get(%s): %v", key, err)
	}
	e.t.Fatalf("Get(%s) did not succeed in %s: %v", key, timeout, lastErr)
	return kv.Response{}
}

func retryable(err error) bool {
	var notLeader *raft.NotLeaderError
	return errors.As(err, &notLeader) ||
		errors.Is(err, kv.ErrRetry) ||
		errors.Is(err, context.DeadlineExceeded)
}

func (e *env) restart(id string) *kv.Server {
	e.t.Helper()

	storage, err := raft.NewFileStorage(e.dirs[id])
	if err != nil {
		e.t.Fatalf("reopen storage for %s: %v", id, err)
	}
	server := kv.NewServer()
	node, err := raft.NewNode(raft.Options{
		ID:                 id,
		Peers:              e.peers,
		Transport:          e.c.Net.Client(id),
		Storage:            storage,
		StateMachine:       server,
		SnapshotThreshold:  e.threshold,
		ElectionTimeoutMin: electionMin,
		ElectionTimeoutMax: electionMax,
		HeartbeatInterval:  heartbeat,
		RandSeed:           time.Now().UnixNano(),
		Logger:             testLogger(),
	})
	if err != nil {
		e.t.Fatalf("restart NewNode(%s): %v", id, err)
	}
	server.SetNode(node)
	e.c.Add(id, node)
	node.Start()
	e.servers[id] = server
	return server
}

func (e *env) partition(groupA, groupB []string) {
	for _, a := range groupA {
		for _, b := range groupB {
			e.c.Net.BlockBoth(a, b)
		}
	}
}

func (e *env) heal(groupA, groupB []string) {
	for _, a := range groupA {
		for _, b := range groupB {
			e.c.Net.UnblockBoth(a, b)
		}
	}
}

func leaderCount(e *env) int {
	count := 0
	for _, node := range e.c.Nodes {
		if node.(*raft.Node).Status().Role == "leader" {
			count++
		}
	}
	return count
}
