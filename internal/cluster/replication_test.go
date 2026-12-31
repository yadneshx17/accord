package cluster

import (
	"fmt"
	"testing"
	"time"

	"github.com/yadneshx17/accord"
	"github.com/yadneshx17/accord/internal/statemachine"
)

func appliedStrings(n *accord.Node) []string {
	sm := n.StateMachine().(*statemachine.Dummy).AppliedCommands()
	out := make([]string, len(sm))
	for i, b := range sm {
		out[i] = string(b)
	}
	return out
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func makeCommands(prefix string, n int) []string {
	cmds := make([]string, n)
	for i := 0; i < n; i++ {
		cmds[i] = fmt.Sprintf("%s-%d", prefix, i)
	}
	return cmds
}

func TestClusterLogReplicationAndApply(t *testing.T) {
	c, err := Start()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	alive := allAlive(c)
	w := startSafetyWatcher(c)
	defer w.stop(t)

	leaderID := waitForLeader(c, alive, 2*time.Second)
	if leaderID == "" {
		t.Fatal("no leader elected")
	}
	leader := c.Nodes[leaderID].Node

	want := makeCommands("cmd", 12)
	for _, cmd := range want {
		leader.Propose([]byte(cmd))
	}

	// Every one of the 6 nodes must eventually commit and apply all 12 commands
	// in order, each exactly once.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		allMatch := true
		for _, cn := range c.Nodes {
			if !equalStrings(appliedStrings(cn.Node), want) {
				allMatch = false
				break
			}
		}
		if allMatch {
			return // test passes (defer w.stop checks Election Safety)
		}
		time.Sleep(20 * time.Millisecond)
	}

	for id, cn := range c.Nodes {
		t.Errorf("node %s applied %v", id, appliedStrings(cn.Node))
	}
	t.Fatalf("logs/state machines did not converge to %v", want)
}

func TestClusterCommitsWithMajorityDespiteTwoDown(t *testing.T) {
	c, err := Start()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	alive := allAlive(c)
	w := startSafetyWatcher(c)
	defer w.stop(t)

	leaderID := waitForLeader(c, alive, 2*time.Second)
	if leaderID == "" {
		t.Fatal("no leader elected")
	}
	leader := c.Nodes[leaderID].Node

	// Stop 2 non-leader nodes -> 4 of 6 alive (still a majority of 6, which is 4).
	stopped := 0
	for id := range c.Nodes {
		if id != leaderID && stopped < 2 {
			alive[id] = false
			stopNode(c, id)
			stopped++
		}
	}

	want := makeCommands("maj", 5)
	for _, cmd := range want {
		leader.Propose([]byte(cmd))
	}

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		allMatch := true
		for id, cn := range c.Nodes {
			if alive[id] && !equalStrings(appliedStrings(cn.Node), want) {
				allMatch = false
				break
			}
		}
		if allMatch {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("majority of 4 alive nodes did not commit and apply commands with 2 followers down")
}

func TestClusterCannotCommitWithoutMajority(t *testing.T) {
	c, err := Start()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Stop()

	alive := allAlive(c)
	w := startSafetyWatcher(c)
	defer w.stop(t)

	leaderID := waitForLeader(c, alive, 2*time.Second)
	if leaderID == "" {
		t.Fatal("no leader elected")
	}
	leader := c.Nodes[leaderID].Node

	// Keep leader + exactly 1 other node alive -> 2 of 6 alive (< majority 4).
	keptOne := false
	for id := range c.Nodes {
		if id != leaderID {
			if !keptOne {
				keptOne = true // keep this one so leader still receives AppendEntries acks / stays leader
				continue
			}
			alive[id] = false
			stopNode(c, id)
		}
	}

	leader.Propose([]byte("cannot-commit"))
	time.Sleep(600 * time.Millisecond) // many heartbeat intervals

	// Old leader stays leader because its 1 surviving peer still answers heartbeats,
	// proving failure to apply is due to MAJORITY COMMIT, not losing leadership.
	if _, isLeader := leader.LeaderTerm(); !isLeader {
		t.Fatal("expected old leader to retain leadership with 1 follower alive")
	}
	if got := appliedStrings(leader); len(got) != 0 {
		t.Fatalf("leader applied uncommitted entries without a majority: %v", got)
	}
	for id, cn := range c.Nodes {
		if alive[id] {
			if got := appliedStrings(cn.Node); len(got) != 0 {
				t.Fatalf("minority node %s applied uncommitted entries: %v", id, got)
			}
		}
	}
}
