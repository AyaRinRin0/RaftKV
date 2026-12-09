package testcluster

import (
	"errors"
	"strings"
	"testing"

	"raftkv/internal/transport"
)

type fakeNode struct {
	id    string
	peers []string
	votes int
}

func (f *fakeNode) RequestVote(args transport.RequestVoteArgs) transport.RequestVoteReply {
	f.votes++
	return transport.RequestVoteReply{Term: args.Term, VoteGranted: true}
}

func (f *fakeNode) AppendEntries(transport.AppendEntriesArgs) transport.AppendEntriesReply {
	return transport.AppendEntriesReply{Success: true}
}

func (f *fakeNode) InstallSnapshot(transport.InstallSnapshotArgs) transport.InstallSnapshotReply {
	return transport.InstallSnapshotReply{}
}

func (f *fakeNode) Shutdown() {}

func newFakeCluster(n int) *Cluster {
	return Start(n, func(id string, peers []string, _ *transport.Network) Node {
		return &fakeNode{id: id, peers: peers}
	})
}

func TestClusterRoutesRPC(t *testing.T) {
	c := newFakeCluster(3)
	defer c.Shutdown()

	reply, err := c.Net.Client("n1").RequestVote("n2", transport.RequestVoteArgs{
		Term:        1,
		CandidateID: "n1",
	})
	if err != nil {
		t.Fatalf("RequestVote: %v", err)
	}
	if !reply.VoteGranted {
		t.Fatal("expected vote to be granted")
	}
	if got := c.Nodes["n2"].(*fakeNode).votes; got != 1 {
		t.Fatalf("n2 votes = %d, want 1", got)
	}

	if got := strings.Join(c.IDs(), ","); got != "n1,n2,n3" {
		t.Fatalf("IDs = %q, want n1,n2,n3", got)
	}
}

func TestClusterDropsMessages(t *testing.T) {
	c := newFakeCluster(3)
	defer c.Shutdown()

	c.Net.SetDropRate(1)
	_, err := c.Net.Client("n1").RequestVote("n2", transport.RequestVoteArgs{Term: 1})
	if !errors.Is(err, transport.ErrMessageDropped) {
		t.Fatalf("err = %v, want ErrMessageDropped", err)
	}
}

func TestClusterUnknownPeer(t *testing.T) {
	c := newFakeCluster(1)
	defer c.Shutdown()

	_, err := c.Net.Client("n1").AppendEntries("n9", transport.AppendEntriesArgs{Term: 1})
	if !errors.Is(err, transport.ErrPeerNotFound) {
		t.Fatalf("err = %v, want ErrPeerNotFound", err)
	}
}
