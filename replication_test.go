package accord

import (
	"context"
	"testing"

	"github.com/yadneshx17/accord/internal/statemachine"
	accordproto "github.com/yadneshx17/accord/proto"
	"google.golang.org/grpc"
)

type fakeClient struct {
	appendFn func(in *accordproto.AppendEntriesRequest) (*accordproto.AppendEntriesResponse, error)
}

func (f *fakeClient) RequestVote(ctx context.Context, in *accordproto.RequestVoteRequest, opts ...grpc.CallOption) (*accordproto.RequestVoteResponse, error) {
	return nil, nil
}

func (f *fakeClient) AppendEntries(ctx context.Context, in *accordproto.AppendEntriesRequest, opts ...grpc.CallOption) (*accordproto.AppendEntriesResponse, error) {
	return f.appendFn(in)
}

func seedLog(terms []int, cmds []string) []LogEntry {
	log := []LogEntry{{termNo: 0, logIndex: 0}}
	for i := range terms {
		log = append(log, LogEntry{termNo: terms[i], logIndex: i + 1, Command: []byte(cmds[i])})
	}
	return log
}

func TestHandleAppendEntriesLogRepairAndCommit(t *testing.T) {
	// Log terms:  0(dummy), 1, 1, 1, 2, 2   (indices 0..5)
	// Commands:  -,        a, b, c, d, e
	newFollower := func() (*Node, *statemachine.Dummy) {
		sm := &statemachine.Dummy{}
		n := NewNode("f", nil, sm)
		n.currentTerm = 2
		n.log = seedLog([]int{1, 1, 1, 2, 2}, []string{"a", "b", "c", "d", "e"})
		return n, sm
	}

	t.Run("stale term rejected", func(t *testing.T) {
		n, _ := newFollower()
		rep := n.HandleAppendEntries(&accordproto.AppendEntriesRequest{Term: 1, PrevLogIndex: 0})
		if rep.Success || rep.Term != 2 || n.lastLogIndex() != 5 {
			t.Fatalf("got success=%v term=%d lastLogIndex=%d", rep.Success, rep.Term, n.lastLogIndex())
		}
	})

	t.Run("prevLogIndex beyond log rejected without mutation", func(t *testing.T) {
		n, _ := newFollower()
		rep := n.HandleAppendEntries(&accordproto.AppendEntriesRequest{
			Term: 3, PrevLogIndex: 6, PrevLogTerm: 2,
			Entries: []*accordproto.LogEntry{{Term: 3, Command: []byte("x")}},
		})
		if rep.Success || n.lastLogIndex() != 5 || string(n.log[5].Command) != "e" {
			t.Fatalf("log mutated on prevLogIndex mismatch: success=%v lastIndex=%d", rep.Success, n.lastLogIndex())
		}
	})

	t.Run("prevLogTerm mismatch rejected without mutation", func(t *testing.T) {
		n, _ := newFollower()
		rep := n.HandleAppendEntries(&accordproto.AppendEntriesRequest{
			Term: 3, PrevLogIndex: 4, PrevLogTerm: 1, // index 4 has term 2, not 1
		})
		if rep.Success || n.lastLogIndex() != 5 || n.currentTerm != 3 {
			t.Fatalf("unexpected: success=%v lastIndex=%d term=%d", rep.Success, n.lastLogIndex(), n.currentTerm)
		}
	})

	t.Run("empty heartbeat never truncates uncommitted tail", func(t *testing.T) {
		n, _ := newFollower()
		rep := n.HandleAppendEntries(&accordproto.AppendEntriesRequest{Term: 3, PrevLogIndex: 2, PrevLogTerm: 1})
		if !rep.Success || n.lastLogIndex() != 5 {
			t.Fatalf("heartbeat truncated log: success=%v lastIndex=%d (want 5)", rep.Success, n.lastLogIndex())
		}
	})

	t.Run("overlapping matching entries do not truncate suffix", func(t *testing.T) {
		n, _ := newFollower()
		rep := n.HandleAppendEntries(&accordproto.AppendEntriesRequest{
			Term: 3, PrevLogIndex: 1, PrevLogTerm: 1,
			Entries: []*accordproto.LogEntry{
				{Term: 1, Command: []byte("b")},
				{Term: 1, Command: []byte("c")},
			},
		})
		if !rep.Success || n.lastLogIndex() != 5 || string(n.log[5].Command) != "e" {
			t.Fatalf("overlapping entries truncated tail: success=%v lastIndex=%d", rep.Success, n.lastLogIndex())
		}
	})

	t.Run("conflict truncates suffix and commits capped leaderCommit once", func(t *testing.T) {
		n, sm := newFollower()
		// Conflict at index 3 (leader term 4 vs follower term 1) replaces 3..end.
		rep := n.HandleAppendEntries(&accordproto.AppendEntriesRequest{
			Term: 4, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 99,
			Entries: []*accordproto.LogEntry{
				{Term: 4, Command: []byte("X")},
				{Term: 4, Command: []byte("Y")},
			},
		})
		if !rep.Success {
			t.Fatal("expected success on conflict repair")
		}
		if n.lastLogIndex() != 4 || n.log[3].termNo != 4 || n.log[3].logIndex != 3 || string(n.log[4].Command) != "Y" {
			t.Fatalf("unexpected repaired log: %+v", n.log)
		}
		// leaderCommit=99 must be capped at local last log index (4).
		if n.commitIndex != 4 || n.lastApplied != 4 {
			t.Fatalf("commitIndex=%d lastApplied=%d, want 4,4", n.commitIndex, n.lastApplied)
		}
		applied := sm.AppliedCommands()
		want := []string{"a", "b", "X", "Y"}
		if len(applied) != len(want) {
			t.Fatalf("applied %d commands, want %d", len(applied), len(want))
		}
		for i := range want {
			if string(applied[i]) != want[i] {
				t.Fatalf("applied[%d]=%s, want %s", i, applied[i], want[i])
			}
		}

		// Repeated heartbeats carrying same leaderCommit must not re-apply.
		n.HandleAppendEntries(&accordproto.AppendEntriesRequest{
			Term: 4, PrevLogIndex: 4, PrevLogTerm: 4, LeaderCommit: 99,
		})
		if got := len(sm.AppliedCommands()); got != 4 {
			t.Fatalf("commands re-applied: got %d applied, want 4", got)
		}
	})
}

func TestRequestVoteLogUpToDateCheck(t *testing.T) {
	sm := &statemachine.Dummy{}
	n := NewNode("voter", nil, sm)
	n.currentTerm = 3
	n.log = seedLog([]int{1, 1, 2}, []string{"a", "b", "c"}) // lastLogTerm=2, lastLogIndex=3

	cases := []struct {
		name         string
		candID       string
		term         int64
		lastLogTerm  int64
		lastLogIndex int64
		wantGrant    bool
	}{
		{"equal last term but shorter log denied", "c1", 3, 2, 2, false},
		{"lower last term despite longer log denied", "c2", 3, 1, 10, false},
		{"higher last term despite shorter log granted", "c3", 3, 3, 1, true},
		{"already voted for c3 so second candidate denied", "c4", 3, 2, 3, false},
	}

	for _, tc := range cases {
		rep := n.HandleRequestVote(&accordproto.RequestVoteRequest{
			Term: tc.term, CandidateId: tc.candID,
			LastLogTerm: tc.lastLogTerm, LastLogIndex: tc.lastLogIndex,
		})
		if rep.VoteGranted != tc.wantGrant {
			t.Errorf("%s: VoteGranted=%v, want %v", tc.name, rep.VoteGranted, tc.wantGrant)
		}
	}
}

// Proves the Figure 8 / §5.3 rule: an older-term entry cannot be committed by
// counting replicas, even if ALL servers store it; it commits once a current-term
// entry above it commits.
func TestCommitOnlyCurrentTermByCounting(t *testing.T) {
	sm := &statemachine.Dummy{}
	peers := []CandidateID{"p1", "p2", "p3", "p4"} // 5 servers total -> majority 3
	n := NewNode("L", peers, sm)
	n.role = leader
	n.currentTerm = 3
	n.log = seedLog([]int{1, 1, 2}, []string{"a", "b", "old-term"}) // index 3 is term 2
	n.nextIndex = map[CandidateID]int{"p1": 4, "p2": 4, "p3": 4, "p4": 4}
	n.matchIndex = map[CandidateID]int{"p1": 3, "p2": 3, "p3": 3, "p4": 3} // everyone has index 3

	n.advanceCommitIndex()
	if n.commitIndex != 0 || n.lastApplied != 0 || len(sm.AppliedCommands()) != 0 {
		t.Fatalf("committed old-term entry by counting: commitIndex=%d", n.commitIndex)
	}

	// Now append a current-term (term 3) entry at index 4 and replicate to majority (self + p1 + p2 = 3).
	n.log = append(n.log, LogEntry{termNo: 3, logIndex: 4, Command: []byte("new-term")})
	n.matchIndex["p1"] = 4
	n.matchIndex["p2"] = 4

	n.advanceCommitIndex()
	if n.commitIndex != 4 || n.lastApplied != 4 {
		t.Fatalf("commitIndex=%d lastApplied=%d, want 4,4", n.commitIndex, n.lastApplied)
	}
	if got := len(sm.AppliedCommands()); got != 4 {
		t.Fatalf("applied %d commands on leader, want 4 (including older entries below commitIndex)", got)
	}
}

// End-to-end deterministic replication over in-memory followers (real handlers,
// no sockets): backtracking nextIndex repairs short and conflicting follower logs.
func TestLeaderReplicationRepairsDivergentLogs(t *testing.T) {
	leaderSM := &statemachine.Dummy{}
	peers := []CandidateID{"p1", "p2", "p3", "p4"}
	lead := NewNode("L", peers, leaderSM)
	lead.role = leader
	lead.currentTerm = 3
	lead.log = seedLog([]int{1, 1, 2, 3}, []string{"a", "b", "c", "d"})

	followerLogs := map[CandidateID][]LogEntry{
		"p1": seedLog([]int{1}, []string{"a"}),                             // behind (1 entry)
		"p2": seedLog([]int{1, 1, 2, 2}, []string{"a", "b", "c", "old-x"}), // conflict at index 4 (term 2 vs 3)
		"p3": seedLog(nil, nil),                                            // completely empty (only dummy)
		"p4": seedLog([]int{1, 1, 2, 3}, []string{"a", "b", "c", "d"}),     // already up to date
	}

	followers := make(map[CandidateID]*Node, len(peers))
	lead.matchIndex = make(map[CandidateID]int, len(peers))
	lead.nextIndex = make(map[CandidateID]int, len(peers))
	for _, p := range peers {
		f := NewNode(p, nil, &statemachine.Dummy{})
		f.currentTerm = 3
		f.log = followerLogs[p]
		followers[p] = f

		// becomeLeader optimistic init: lastLogIndex + 1 = 5, matchIndex = 0
		lead.nextIndex[p] = lead.lastLogIndex() + 1
		lead.matchIndex[p] = 0

		fc := f
		lead.clients[p] = &fakeClient{appendFn: func(in *accordproto.AppendEntriesRequest) (*accordproto.AppendEntriesResponse, error) {
			return fc.HandleAppendEntries(in), nil
		}}
	}

	// Round 1 probes nextIndex=5 (prevLogIndex=4): only p4 matches immediately.
	for _, p := range peers {
		lead.replicateTo(p)
	}
	if lead.nextIndex["p1"] != 4 || lead.nextIndex["p3"] != 4 || lead.matchIndex["p4"] != 4 {
		t.Fatalf("round 1 nextIndex=%v matchIndex=%v", lead.nextIndex, lead.matchIndex)
	}

	// Subsequent rounds backtrack and converge all followers to the lead log.
	for round := 0; round < 10; round++ {
		for _, p := range peers {
			lead.replicateTo(p)
		}
	}

	if lead.commitIndex != 4 || lead.lastApplied != 4 {
		t.Fatalf("lead commitIndex=%d lastApplied=%d, want 4,4", lead.commitIndex, lead.lastApplied)
	}

	// One more round propagates leaderCommit=4 to followers.
	for _, p := range peers {
		lead.replicateTo(p)
	}

	for _, p := range peers {
		f := followers[p]
		if f.lastLogIndex() != 4 {
			t.Fatalf("follower %s lastLogIndex=%d, want 4", p, f.lastLogIndex())
		}
		for idx := 1; idx <= 4; idx++ {
			if f.log[idx].termNo != lead.log[idx].termNo || string(f.log[idx].Command) != string(lead.log[idx].Command) {
				t.Fatalf("follower %s diverges at index %d: %+v vs %+v", p, idx, f.log[idx], lead.log[idx])
			}
		}
		applied := f.stateMachine.(*statemachine.Dummy).AppliedCommands()
		if len(applied) != 4 || string(applied[3]) != "d" {
			t.Fatalf("follower %s applied unexpected commands: %q", p, applied)
		}
	}
}

func TestReplicateToReplyGuards(t *testing.T) {
	t.Run("higher term reply steps leader down", func(t *testing.T) {
		n := NewNode("L", []CandidateID{"p1"}, &statemachine.Dummy{})
		n.role = leader
		n.currentTerm = 2
		n.log = seedLog([]int{2}, []string{"a"})
		n.nextIndex = map[CandidateID]int{"p1": 2}
		n.matchIndex = map[CandidateID]int{"p1": 0}
		voted := CandidateID("L")
		n.votedFor = &voted

		n.clients["p1"] = &fakeClient{appendFn: func(in *accordproto.AppendEntriesRequest) (*accordproto.AppendEntriesResponse, error) {
			return &accordproto.AppendEntriesResponse{Term: 4, Success: false}, nil
		}}
		n.replicateTo("p1")
		if n.role != follower || n.currentTerm != 4 || n.votedFor != nil || n.senderStop != nil {
			t.Fatalf("did not step down cleanly: role=%v term=%d votedFor=%v", n.role, n.currentTerm, n.votedFor)
		}
	})

	t.Run("reply after step-down mid-RPC does not touch indices", func(t *testing.T) {
		n := NewNode("L", []CandidateID{"p1"}, &statemachine.Dummy{})
		n.role = leader
		n.currentTerm = 2
		n.log = seedLog([]int{2, 2}, []string{"a", "b"})
		n.nextIndex = map[CandidateID]int{"p1": 3}
		n.matchIndex = map[CandidateID]int{"p1": 0}

		n.clients["p1"] = &fakeClient{appendFn: func(in *accordproto.AppendEntriesRequest) (*accordproto.AppendEntriesResponse, error) {
			// Simulate stepping down while the RPC is in flight (mu is unlocked here).
			n.mu.Lock()
			n.role = follower
			n.currentTerm = 3
			n.mu.Unlock()
			return &accordproto.AppendEntriesResponse{Term: 2, Success: true}, nil
		}}
		n.replicateTo("p1")
		if n.matchIndex["p1"] != 0 || n.nextIndex["p1"] != 3 {
			t.Fatalf("stale success modified indices: next=%d match=%d", n.nextIndex["p1"], n.matchIndex["p1"])
		}
	})
}
