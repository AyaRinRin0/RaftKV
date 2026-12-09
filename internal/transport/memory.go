package transport

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Network is an in-memory, synchronous transport used by tests. It supports a
// configurable drop rate, random delay, directional link blocking and a fixed
// seed so failures are reproducible. Random delay plus concurrent callers also
// produces message reordering.
type Network struct {
	mu       sync.RWMutex
	handlers map[string]Handler
	blocked  map[link]bool
	dropRate float64
	delayMax time.Duration
	rng      *rand.Rand
}

type link struct {
	from string
	to   string
}

// NewNetwork creates an in-memory network with the given random seed.
func NewNetwork(seed int64) *Network {
	return &Network{
		handlers: make(map[string]Handler),
		blocked:  make(map[link]bool),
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

// SetMaxDelay sets the upper bound of a random delay applied to each message.
// Zero disables delay.
func (n *Network) SetMaxDelay(d time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if d < 0 {
		d = 0
	}
	n.delayMax = d
}

// Block drops messages sent from one node to another, simulating a one-way
// partition. Block both directions for a full partition.
func (n *Network) Block(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.blocked[link{from: from, to: to}] = true
}

// Unblock restores a blocked link.
func (n *Network) Unblock(from, to string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.blocked, link{from: from, to: to})
}

// BlockBoth blocks traffic in both directions between a and b.
func (n *Network) BlockBoth(a, b string) {
	n.Block(a, b)
	n.Block(b, a)
}

// UnblockBoth restores both directions between a and b.
func (n *Network) UnblockBoth(a, b string) {
	n.Unblock(a, b)
	n.Unblock(b, a)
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
	if n.blocked[link{from: c.from, to: peerID}] {
		return nil, fmt.Errorf("%w: %s -> %s (link blocked)", ErrMessageDropped, c.from, peerID)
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
	c.delay()
	return h.RequestVote(args), nil
}

func (c *client) AppendEntries(peerID string, args AppendEntriesArgs) (AppendEntriesReply, error) {
	h, err := c.handlerFor(peerID)
	if err != nil {
		return AppendEntriesReply{}, err
	}
	c.delay()
	return h.AppendEntries(args), nil
}

func (c *client) InstallSnapshot(peerID string, args InstallSnapshotArgs) (InstallSnapshotReply, error) {
	h, err := c.handlerFor(peerID)
	if err != nil {
		return InstallSnapshotReply{}, err
	}
	c.delay()
	return h.InstallSnapshot(args), nil
}

func (c *client) delay() {
	c.net.mu.Lock()
	maxDelay := c.net.delayMax
	var d time.Duration
	if maxDelay > 0 {
		d = time.Duration(c.net.rng.Int63n(int64(maxDelay) + 1))
	}
	c.net.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
}
