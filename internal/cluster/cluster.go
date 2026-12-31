package cluster

import (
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
	Nodes    map[accord.CandidateID]*ClusterNode
	Clients  map[accord.CandidateID]*transport.GRPClient
	stops    []func()
	stopOnce sync.Once
}

func Start() (*Cluster, error) {
	ids := []accord.CandidateID{"node-01", "node-02", "node-03", "node-04", "node-05", "node-06"}
	c := &Cluster{
		Nodes:   make(map[accord.CandidateID]*ClusterNode, len(ids)),
		Clients: make(map[accord.CandidateID]*transport.GRPClient, len(ids)),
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

	c.stops = append(c.stops,
		func() {
			for _, cn := range c.Nodes {
				cn.Node.Stop()
			}
		},
		func() {
			for _, cn := range c.Nodes {
				cn.Server.Stop()
			}
		},
		func() {
			for _, gc := range c.Clients {
				_ = gc.Close()
			}
		},
	)
	return c, nil
}

func (c *Cluster) Stop() {
	c.stopOnce.Do(func() {
		for i := len(c.stops) - 1; i >= 0; i-- {
			c.stops[i]()
		}
	})
}
