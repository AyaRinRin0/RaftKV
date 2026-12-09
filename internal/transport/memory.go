package transport

import (
	"fmt"
	"math/rand"
	"sync"
)

// Network is an in-memory, synchronous transport used by tests. It supports a
// configurable drop rate and a fixed seed so failures are reproducible.
type Network struct {
	mu       sync.RWMutex
	handlers map[string]Handler
	dropRate float64
	rng      *rand.Rand
}

// NewNetwork creates an in-memory network with the given random seed.
func NewNetwork(seed int64) *Network {
	return &Network{
		handlers: make(map[string]Handler),
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// Register adds a node handler under id. Re-registering replaces it.
func (n *Network) Register(id string, h Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// Unregister removes a node handler.
func (n *Network) Unregister(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// SetDropRate sets the probability in [0,1] that a message is dropped.
func (n *Network) SetDropRate(p float64) {
	if p < 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// Client returns a Transport that sends as the given node.
func (n *Network) Client(from string) Transport {
	return &client{net: n, from: from}
}

type client struct {
	net  *Network
	from string
}

func (c *client) handlerFor(peerID string) (Handler, error) {
	n := c.net
	n.mu.Lock()
	defer n.mu.Unlock()

	h, ok := n.handlers[peerID]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrPeerNotFound, peerID)
	}
	if n.dropRate > 0 && n.rng.Float64() < n.dropRate {
		return nil, fmt.Errorf("%w: %s -> %s", ErrMessageDropped, c.from, peerID)
	}
	return h, nil
}

func (c *client) RequestVote(peerID string, args RequestVoteArgs) (RequestVoteReply, error) {
	h, err := c.handlerFor(peerID)
	if err != nil {
		return RequestVoteReply{}, err
	}
	return h.RequestVote(args), nil
}

func (c *client) AppendEntries(peerID string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	h, err := c.handlerFor(peerID)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	return h.AppendEntries(args), nil
}

func (c *client) InstallSnapshot(peerID string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	h, err := c.handlerFor(peerID)
	if err != nil {
		return InstallSnapshotReply{}, err
	}
	return h.InstallSnapshot(args), nil
}
