package test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"raftkv/internal/raft"
)

func TestRandomLeaderKillsAndRestarts(t *testing.T) {
	e := newFileEnv(t, 3, 5)
	defer e.c.Shutdown()

	requestID := uint64(1)
	for i := 0; i < 3; i++ {
		leader := e.waitLeader(3 * time.Second)
		key := fmt.Sprintf("kill-%d", i)
		e.put(key, "survives", "chaos", requestID, 10*time.Second)
		requestID++

		e.c.Kill(leader)
		e.waitLeader(3 * time.Second)

		response := e.get(key, "chaos", requestID, 10*time.Second)
		requestID++
		if !response.Found || response.Value != "survives" {
			t.Fatalf("Get(%s) after killing %s = %+v", key, leader, response)
		}

		e.restart(leader)
		current := e.waitLeader(3 * time.Second)
		target := e.node(current).Status().LastLogIndex
		e.waitNodeStatus(e.node(leader), "restarted node catches up", 10*time.Second, func(st raft.Status) bool {
			return st.LastApplied >= target
		})
	}
}

func TestNetworkPartitionNoSplitBrainNoDataLoss(t *testing.T) {
	e := newMemoryEnv(t, 5)
	defer e.c.Shutdown()

	leader := e.waitLeader(3 * time.Second)
	ids := e.c.IDs()

	majority := []string{leader}
	minority := make([]string, 0, 2)
	for _, id := range ids {
		if id == leader {
			continue
		}
		if len(majority) < 3 {
			majority = append(majority, id)
		} else {
			minority = append(minority, id)
		}
	}

	e.partition(majority, minority)
	defer e.heal(majority, minority)

	e.put("partition-key", "survives", "chaos", 1, 10*time.Second)

	// The minority cannot commit, and must not produce a second leader.
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		if leaderCount(e) > 1 {
			t.Fatal("more than one leader during partition")
		}
		for _, id := range minority {
			if e.node(id).Status().Role == "leader" {
				t.Fatalf("minority node %s became leader", id)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := e.servers[minority[0]].Put(ctx, "minority-write", "x", "chaos", 2); err == nil {
		t.Fatal("minority successfully committed a write")
	}

	e.heal(majority, minority)
	e.waitLeader(5 * time.Second)

	response := e.get("partition-key", "chaos", 3, 10*time.Second)
	if !response.Found || response.Value != "survives" {
		t.Fatalf("Get after healing = %+v, want survives", response)
	}
}

func TestMessageDropAndDelay(t *testing.T) {
	e := newMemoryEnv(t, 3)
	defer e.c.Shutdown()

	e.c.Net.SetDropRate(0.1)
	e.c.Net.SetMaxDelay(3 * time.Millisecond)
	defer func() {
		e.c.Net.SetDropRate(0)
		e.c.Net.SetMaxDelay(0)
	}()

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("drop-%d", i)
		value := fmt.Sprintf("v%d", i)
		e.put(key, value, "chaos", uint64(i+1), 15*time.Second)
		if leaderCount(e) > 1 {
			t.Fatal("more than one leader under message loss")
		}
	}

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("drop-%d", i)
		want := fmt.Sprintf("v%d", i)
		response := e.get(key, "chaos", uint64(i+100), 10*time.Second)
		if !response.Found || response.Value != want {
			t.Fatalf("Get(%s) = %+v, want %s", key, response, want)
		}
	}
}

func TestFullClusterRestartPersistsData(t *testing.T) {
	e := newFileEnv(t, 3, 5)
	defer e.c.Shutdown()

	leader := e.waitLeader(3 * time.Second)
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("restart-%d", i)
		e.put(key, fmt.Sprintf("v%d", i), "restart", uint64(i+1), 10*time.Second)
	}

	last := e.node(leader).Status().LastApplied
	for _, id := range e.c.IDs() {
		e.waitStatus(id, "applied before full restart", 10*time.Second, func(st raft.Status) bool {
			return st.LastApplied >= last
		})
	}

	ids := e.c.IDs()
	for _, id := range ids {
		e.c.Kill(id)
	}
	for _, id := range ids {
		e.restart(id)
	}

	e.waitLeader(5 * time.Second)
	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("restart-%d", i)
		want := fmt.Sprintf("v%d", i)
		response := e.get(key, "restart-2", uint64(i+100), 10*time.Second)
		if !response.Found || response.Value != want {
			t.Fatalf("Get(%s) after full restart = %+v, want %s", key, response, want)
		}
	}
}
