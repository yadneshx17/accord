package cluster

import (
	"fmt"
	"sync"

	"github.com/yadneshx17/accord"
	"github.com/yadneshx17/accord/internal/statemachine"
	"github.com/yadneshx17/accord/transport"
)

type ClusterNode struct {
	ID     accord.CandidateID
	Addr   string
	Node   *accord.Node
	Server *transport.Server
}

type Cluster struct {
	mu       sync.Mutex
	Nodes    map[accord.CandidateID]*ClusterNode
	Clients  map[accord.CandidateID]*transport.GRPClient
	stopped  map[accord.CandidateID]bool
	stopOnce sync.Once
}

func Start() (*Cluster, error) {
	return StartWithIDs([]accord.CandidateID{"node-01", "node-02", "node-03", "node-04", "node-05", "node-06"})
}

// StartWithIDs creates and starts a cluster with the provided node IDs.
// It reuses the same gRPC transport and dummy state machine wiring as Start.
func StartWithIDs(ids []accord.CandidateID) (*Cluster, error) {
	c := &Cluster{
		Nodes:   make(map[accord.CandidateID]*ClusterNode, len(ids)),
		Clients: make(map[accord.CandidateID]*transport.GRPClient, len(ids)),
		stopped: make(map[accord.CandidateID]bool, len(ids)),
	}

	// create nodes + start their gRPC servers so addresses are known
	for _, id := range ids {
		var peers []accord.CandidateID
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		node := accord.NewNode(id, peers, &statemachine.Dummy{})
		srv := transport.NewServer(node)
		addr, err := srv.Start()
		if err != nil {
			c.Stop()
			return nil, err
		}
		c.Nodes[id] = &ClusterNode{ID: id, Addr: addr, Node: node, Server: srv}
	}

	// dial each peer once (as target) and inject into every other node
	for _, id := range ids {
		gc, err := transport.NewGRPClient(c.Nodes[id].Addr)
		if err != nil {
			c.Stop()
			return nil, err
		}
		c.Clients[id] = gc
	}
	for id, cn := range c.Nodes {
		for peer := range c.Nodes {
			if peer != id {
				cn.Node.SetClient(peer, c.Clients[peer].Connect())
			}
		}
	}

	// start node timer loops
	for _, cn := range c.Nodes {
		cn.Node.Start()
	}

	return c, nil
}

// StopNode stops a single node and its RPC server. It is safe to call more than
// once. It does not remove the node from the cluster map so its in-memory state
// can still be inspected.
func (c *Cluster) StopNode(id accord.CandidateID) error {
	cn, ok := c.Nodes[id]
	if !ok {
		return fmt.Errorf("unknown node %q", id)
	}
	c.mu.Lock()
	if c.stopped[id] {
		c.mu.Unlock()
		return nil
	}
	c.stopped[id] = true
	c.mu.Unlock()

	cn.Node.Stop()
	cn.Server.Stop()
	return nil
}

func (c *Cluster) Stop() {
	c.stopOnce.Do(func() {
		c.mu.Lock()
		stopped := make(map[accord.CandidateID]bool, len(c.stopped))
		for id, v := range c.stopped {
			stopped[id] = v
		}
		c.mu.Unlock()

		// Stop only nodes/servers not already stopped individually.
		for id, cn := range c.Nodes {
			if stopped[id] {
				continue
			}
			cn.Node.Stop()
			cn.Server.Stop()
		}
		for _, gc := range c.Clients {
			_ = gc.Close()
		}
	})
}
