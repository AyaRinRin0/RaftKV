package transport

import (
	"errors"
	"testing"
	"time"
)

type fakeHandler struct{}

func (h *fakeHandler) RequestVote(args RequestVoteArgs) RequestVoteReply {
	return RequestVoteReply{Term: args.Term, VoteGranted: true}
}

func (h *fakeHandler) AppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	return AppendEntriesReply{Term: args.Term, Success: true}
}

func (h *fakeHandler) InstallSnapshot(args InstallSnapshotArgs) InstallSnapshotReply {
	return InstallSnapshotReply{Term: args.Term}
}

func TestRPCServerAndTransport(t *testing.T) {
	server, err := NewRPCServer("127.0.0.1:0", &fakeHandler{})
	if err != nil {
		t.Fatalf("NewRPCServer: %v", err)
	}
	defer server.Close()

	tr := NewRPCTransport(map[string]string{"n2": server.Addr()}, time.Second)

	vote, err := tr.RequestVote("n2", RequestVoteArgs{Term: 3, CandidateID: "n1"})
	if err != nil {
		t.Fatalf("RequestVote: %v", err)
	}
	if !vote.VoteGranted || vote.Term != 3 {
		t.Fatalf("vote = %+v, want granted term 3", vote)
	}

	appendReply, err := tr.AppendEntries("n2", AppendEntriesArgs{Term: 4, LeaderID: "n1"})
	if err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if !appendReply.Success {
		t.Fatal("AppendEntries rejected")
	}

	snap, err := tr.InstallSnapshot("n2", InstallSnapshotArgs{Term: 5})
	if err != nil {
		t.Fatalf("InstallSnapshot: %v", err)
	}
	if snap.Term != 5 {
		t.Fatalf("snapshot term = %d, want 5", snap.Term)
	}
}

func TestRPCTransportUnknownPeer(t *testing.T) {
	tr := NewRPCTransport(map[string]string{}, time.Second)
	_, err := tr.AppendEntries("n9", AppendEntriesArgs{Term: 1})
	if !errors.Is(err, ErrPeerNotFound) {
		t.Fatalf("err = %v, want ErrPeerNotFound", err)
	}
}
