package test

import (
	"context"
	"testing"
	"time"
)

func TestThreeNodeCluster(t *testing.T) {
	e := newMemoryEnv(t, 3)
	defer e.c.Shutdown()

	e.waitLeader(2 * time.Second)
	e.put("course", "software engineering", "cluster-1", 1, 5*time.Second)

	response := e.get("course", "cluster-1", 2, 5*time.Second)
	if !response.Found || response.Value != "software engineering" {
		t.Fatalf("Get = %+v, want software engineering", response)
	}
}

func TestFiveNodeCluster(t *testing.T) {
	e := newMemoryEnv(t, 5)
	defer e.c.Shutdown()

	leader := e.waitLeader(2 * time.Second)
	e.put("k", "v", "cluster-5", 1, 5*time.Second)

	// Kill two followers: 3 of 5 remain, which is still a majority.
	killed := 0
	for id := range e.c.Nodes {
		if id != leader && killed < 2 {
			e.c.Kill(id)
			killed++
		}
	}
	e.put("k2", "v2", "cluster-5", 2, 5*time.Second)
	if response := e.get("k", "cluster-5", 3, 5*time.Second); !response.Found || response.Value != "v" {
		t.Fatalf("Get after killing two followers = %+v, want v", response)
	}

	// Kill one more non-leader: only 2 of 5 remain, so writes cannot commit.
	currentLeader := e.waitLeader(2 * time.Second)
	var victim string
	for id := range e.c.Nodes {
		if id != currentLeader {
			victim = id
			break
		}
	}
	e.c.Kill(victim)

	_, server, ok := e.currentLeader()
	if !ok {
		t.Fatal("expected the old leader to remain visible")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	defer cancel()
	if _, err := server.Put(ctx, "no-quorum", "x", "cluster-5", 4); err == nil {
		t.Fatal("Put succeeded without a quorum")
	}
}

func TestLeaderFailoverUnderTwoSeconds(t *testing.T) {
	e := newMemoryEnv(t, 3)
	defer e.c.Shutdown()

	leader := e.waitLeader(2 * time.Second)
	e.put("config", "v1", "failover", 1, 5*time.Second)

	start := time.Now()
	e.c.Kill(leader)
	newLeader := e.waitLeader(3 * time.Second)
	elapsed := time.Since(start)
	if newLeader == leader {
		t.Fatalf("killed leader %s was re-elected", leader)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("failover took %s, want <= 2s", elapsed)
	}
	t.Logf("failover: leader %s -> %s in %s", leader, newLeader, elapsed)

	response := e.get("config", "failover", 2, 5*time.Second)
	if !response.Found || response.Value != "v1" {
		t.Fatalf("Get after failover = %+v, want v1", response)
	}
}
