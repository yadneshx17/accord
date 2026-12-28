package cluster

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/yadneshx17/accord"
)

// safetyWatcher records every (term -> leaderID) it observes across all nodes
// and flags any term where two different nodes were seen as leader.
type safetyWatcher struct {
	mu        sync.Mutex
	byTerm    map[int]accord.CandidateID
	violation string
	stopCh    chan struct{}
	doneCh    chan struct{}
}

func startSafetyWatcher(c *Cluster) *safetyWatcher {
	w := &safetyWatcher{
		byTerm: make(map[int]accord.CandidateID),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go func() {
		defer close(w.doneCh)
		for {
			select {
			case <-w.stopCh:
				return
			default:
			}
			for id, cn := range c.Nodes {
				term, isLeader := cn.Node.LeaderTerm()
				if !isLeader {
					continue
				}
				w.mu.Lock()
				if prev, ok := w.byTerm[term]; ok && prev != id {
					w.violation = fmt.Sprintf("election safety violated in term %d: leaders %s and %s", term, prev, id)
				}
				w.byTerm[term] = id
				w.mu.Unlock()
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()
	return w
}

func (w *safetyWatcher) stop(t *testing.T) {
	t.Helper()
	close(w.stopCh)
	<-w.doneCh
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.violation != "" {
		t.Error(w.violation)
	}
}

func findLeader(c *Cluster, alive map[accord.CandidateID]bool) accord.CandidateID {
	var leader accord.CandidateID
	for id, cn := range c.Nodes {
		if _, ok := cn.Node.LeaderTerm(); alive[id] && ok {
			if leader != "" {
				return "" // more than one alive leader right now
			}
			leader = id
		}
	}
	return leader
}

func waitForLeader(c *Cluster, alive map[accord.CandidateID]bool, timeout time.Duration) accord.CandidateID {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if id := findLeader(c, alive); id != "" {
			return id
		}
		time.Sleep(10 * time.Millisecond)
	}
	return ""
}

func stopNode(c *Cluster, id accord.CandidateID) {
	c.Nodes[id].Node.Stop()
	c.Nodes[id].Server.Stop()
}

func allAlive(c *Cluster) map[accord.CandidateID]bool {
	alive := make(map[accord.CandidateID]bool, len(c.Nodes))
	for id := range c.Nodes {
		alive[id] = true
	}
	return alive
}

func TestElectionAndHeartbeatStability(t *testing.T) {
	c, err := Start()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	alive := allAlive(c)
	w := startSafetyWatcher(c)
	defer w.stop(t)

	leader := waitForLeader(c, alive, 2*time.Second)
	if leader == "" {
		t.Fatal("no leader elected within 2s")
	}
	term := c.Nodes[leader].Node.Term()

	// heartbeat interval is 50ms; election timeout is 150-300ms
	time.Sleep(500 * time.Millisecond)

	if got := findLeader(c, alive); got != leader {
		t.Fatalf("leader changed without failure: was %s, now %s", leader, got)
	}
	if gotTerm := c.Nodes[leader].Node.Term(); gotTerm != term {
		t.Fatalf("leader term changed unexpectedly: was %d, now %d", term, gotTerm)
	}
}

func TestReElectionAfterLeaderStops(t *testing.T) {
	c, err := Start()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	alive := allAlive(c)
	w := startSafetyWatcher(c)
	defer w.stop(t)

	leader1 := waitForLeader(c, alive, 2*time.Second)
	if leader1 == "" {
		t.Fatal("no initial leader")
	}
	term1 := c.Nodes[leader1].Node.Term()

	alive[leader1] = false
	stopNode(c, leader1)

	leader2 := waitForLeader(c, alive, 3*time.Second)
	if leader2 == "" {
		t.Fatal("no new leader after stopping the leader")
	}
	if leader2 == leader1 {
		t.Fatalf("stopped node %s still elected", leader1)
	}
	if term2 := c.Nodes[leader2].Node.Term(); term2 <= term1 {
		t.Fatalf("new leader term %d not higher than old term %d", term2, term1)
	}
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	c, err := Start()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	alive := allAlive(c)
	w := startSafetyWatcher(c)
	defer w.stop(t)

	leader := waitForLeader(c, alive, 2*time.Second)
	if leader == "" {
		t.Fatal("no initial leader")
	}
	term1 := c.Nodes[leader].Node.Term()

	// stop 3 of 6 nodes -> only 3 alive, majority of 6 is 4
	for _, id := range []accord.CandidateID{"node-01", "node-02", "node-03"} {
		alive[id] = false
		stopNode(c, id)
	}

	// No NEW leader may be elected in the 3-node minority.
	// If the old leader is among the 3 survivors it may keep heartbeating them
	// in term1, but neither it nor anyone else can win a new election.
	deadline := time.Now().Add(1 * time.Second)
	for time.Now().Before(deadline) {
		for id, cn := range c.Nodes {
			term, isLeader := cn.Node.LeaderTerm()
			if !alive[id] || !isLeader {
				continue
			}
			if id != leader || term != term1 {
				t.Fatalf("minority elected new leader %s in term %d (old leader %s term %d)", id, term, leader, term1)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}
