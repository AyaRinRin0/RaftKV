// Package testcluster starts an N-node cluster on the in-memory transport so
// Raft tests can share one harness. A real Raft node implements Node; tests
// can also plug in a fake node for transport-level checks.
package testcluster

import (
	"fmt"

	"raftkv/internal/transport"
)

// Node is the test-facing view of a cluster member.
type Node interface {
	transport.Handler
	Shutdown()
}

// Factory builds a node with its ID, the ordered list of peer IDs (including
// itself) and the shared in-memory network for sending RPCs.
type Factory func(id string, peers []string, net *transport.Network) Node

// Cluster is a collection of nodes wired through an in-memory network.
type Cluster struct {
	Net   *transport.Network
	Nodes map[string]Node

	ids []string
}

// Start creates n nodes named n1..nN and registers them on the network.
func Start(n int, factory Factory) *Cluster {
	if n < 1 {
		panic("testcluster: need at least one node")
	}

	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i+1)
	}

	c := &Cluster{
		Net:   transport.NewNetwork(1),
		Nodes: make(map[string]Node, n),
		ids:   ids,
	}
	for _, id := range ids {
		node := factory(id, ids, c.Net)
		c.Nodes[id] = node
		c.Net.Register(id, node)
	}
	return c
}

// IDs returns the live node IDs in creation order.
func (c *Cluster) IDs() []string {
	return append([]string(nil), c.ids...)
}

// Kill stops a node and removes it from the network, simulating a crash.
func (c *Cluster) Kill(id string) {
	node, ok := c.Nodes[id]
	if !ok {
		return
	}
	node.Shutdown()
	c.Net.Unregister(id)
	delete(c.Nodes, id)
	for i, live := range c.ids {
		if live == id {
			c.ids = append(c.ids[:i], c.ids[i+1:]...)
			break
		}
	}
}

// Add registers a node under id, replacing an existing entry if present. Use
// it to bring a restarted node back into the cluster.
func (c *Cluster) Add(id string, node Node) {
	_, existed := c.Nodes[id]
	c.Nodes[id] = node
	c.Net.Register(id, node)
	if !existed {
		c.ids = append(c.ids, id)
	}
}

// Shutdown stops every remaining node and unregisters it from the network.
func (c *Cluster) Shutdown() {
	for _, id := range c.ids {
		if node, ok := c.Nodes[id]; ok {
			node.Shutdown()
			c.Net.Unregister(id)
		}
	}
}
