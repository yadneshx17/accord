package accord

import (
	"bytes"
	"context"
	"math/rand"
	"sync"
	"time"

	accordproto "github.com/yadneshx17/accord/proto"
)

type CandidateID string

// LogEntry is one command in the Raft log. log[0] is a dummy entry (term 0)
// so log index i always equals slice position n.log[i] (paper uses 1-based indices).
type LogEntry struct {
	termNo   int
	logIndex int // always equals the entry's index in n.log
	Command  []byte
}

// States
type Role int

const (
	follower  Role = iota // 0
	candidate             // 1
	leader                // 2
)

type Node struct {
	id      CandidateID
	peers   []CandidateID
	clients map[CandidateID]accordproto.AccordClient
	role    Role

	mu           sync.Mutex
	currentTerm  int
	votedFor     *CandidateID
	log          []LogEntry
	stateMachine StateMachine

	commitIndex int
	lastApplied int

	// Leader volatile state, initialised on election:
	// nextIndex[peer]  = index of the next log entry we will send to peer.
	// matchIndex[peer] = highest log index known to be replicated on peer.
	nextIndex  map[CandidateID]int
	matchIndex map[CandidateID]int

	resetTimer chan struct{}
	// pre-leadership cancellation channel :_)
	senderStop chan struct{}
	stopCh     chan struct{}
	stopOnce   sync.Once
}

// five indepent nodes ruinning locally, electing a leader maintaing leadership through heartbeats and electing another leader when the existing one stop.

func NewNode(id CandidateID, peers []CandidateID, sm StateMachine) *Node {
	return &Node{
		id:           id,
		peers:        peers,
		clients:      make(map[CandidateID]accordproto.AccordClient, len(peers)),
		log:          []LogEntry{{termNo: 0, logIndex: 0}}, // INDEX 0
		stateMachine: sm,
		resetTimer:   make(chan struct{}, 1), // heartbeat handler can reqeust a reset without waiting for the timer goroutine to be ready to receive.
		stopCh:       make(chan struct{}),
	}
}

func (n *Node) SetClient(peer CandidateID, client accordproto.AccordClient) {
	n.clients[peer] = client
}

func (n *Node) ID() CandidateID {
	return n.id
}

func (n *Node) Term() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm
}

// LeaderTerm returns (currentTerm, true) if the node is currently leader.
func (n *Node) LeaderTerm() (int, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.currentTerm, n.role == leader
}

// NodeStatus is a read-only snapshot of a node's observable Raft state.
type NodeStatus struct {
	ID           CandidateID
	Role         string
	Term         int
	LastLogIndex int
	CommitIndex  int
	LastApplied  int
}

func (r Role) String() string {
	switch r {
	case follower:
		return "follower"
	case candidate:
		return "candidate"
	case leader:
		return "leader"
	default:
		return "unknown"
	}
}

// Status returns a thread-safe snapshot for inspection/CLI display.
func (n *Node) Status() NodeStatus {
	n.mu.Lock()
	defer n.mu.Unlock()
	return NodeStatus{
		ID:           n.id,
		Role:         n.role.String(),
		Term:         n.currentTerm,
		LastLogIndex: n.lastLogIndex(),
		CommitIndex:  n.commitIndex,
		LastApplied:  n.lastApplied,
	}
}

// LogEntryInfo is a copy of a log entry for inspection (no shared backing arrays).
type LogEntryInfo struct {
	Index   int
	Term    int
	Command []byte
}

// LogSnapshot returns a copy of log entries excluding the dummy entry at index 0.
func (n *Node) LogSnapshot() []LogEntryInfo {
	n.mu.Lock()
	defer n.mu.Unlock()
	out := make([]LogEntryInfo, 0, len(n.log))
	for i := 1; i < len(n.log); i++ {
		e := n.log[i]
		out = append(out, LogEntryInfo{
			Index:   e.logIndex,
			Term:    e.termNo,
			Command: bytes.Clone(e.Command),
		})
	}
	return out
}

func (n *Node) Start() {
	go n.timerLoop()
}

// single role-dependent time.Timer (50ms heartbeat / 150–300ms randomized election)
func (n *Node) timerLoop() {
	n.mu.Lock()
	role := n.role
	n.mu.Unlock()
	timer := time.NewTimer(n.timerDuration(role))
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()

			switch role {
			case leader:
				// heartbeats are sent by the long-lived per-peer sender goroutines
			default:
				// if election timeout elapses: start a new election
				n.startElection()
			}

			resetTimer(timer, n.timerDuration(role))
		case <-n.resetTimer:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()
			resetTimer(timer, n.timerDuration(role))
		case <-n.stopCh:
			return
		}
	}
}

func (n *Node) timerDuration(role Role) time.Duration {
	switch role {
	case leader:
		return heartbeatInterval
	default:
		return randomElectionTimeout()
	}
}

func resetTimer(timer *time.Timer, d time.Duration) {
	// drain to avoid stale fires
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(d)
}

func (n *Node) resetElectionTimeout() {
	select {
	case n.resetTimer <- struct{}{}:
	default:
	}
}

func (n *Node) Stop() {
	n.stopOnce.Do(func() {
		n.mu.Lock()
		if n.senderStop != nil {
			close(n.senderStop)
			n.senderStop = nil
		}
		n.mu.Unlock()
		close(n.stopCh)
	})
}

func (n *Node) startElection() {
	n.mu.Lock()
	// follower -> candidate
	n.role = candidate
	// increment currentTerm
	n.currentTerm++
	term := n.currentTerm
	// Vote for self
	v := n.id
	// points to the ID that was voted for in that term, not to n.id, which would silently change if the node's field ever changed.
	n.votedFor = &v
	// With dummy log[0], last log index is len(log)-1 (0 when log has only the dummy).
	lastLogIndex := n.lastLogIndex()
	lastLogTerm := n.lastLogTerm()

	req := &accordproto.RequestVoteRequest{
		Term:         int64(term),
		CandidateId:  string(n.id),
		LastLogIndex: int64(lastLogIndex),
		LastLogTerm:  int64(lastLogTerm),
	}
	peers := append([]CandidateID(nil), n.peers...)
	n.mu.Unlock()
	// reset election timer (role is now candidate -> 150-300ms)
	n.resetElectionTimeout()

	totalServers := len(peers) + 1 // 1 = self
	majority := totalServers/2 + 1 // more than half
	votes := 1                     // self vote

	// send RequestVote RPC to all other servers, one goroutine per peer
	for _, peer := range peers {
		go func(peer CandidateID) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()

			rep, err := n.sendRequestVote(ctx, peer, req)
			if err != nil {
				return
			}
			n.mu.Lock()
			// higher term in reply -> step down
			if int(rep.Term) > n.currentTerm {
				n.currentTerm = int(rep.Term)
				n.votedFor = nil
				n.stepDown()
				n.mu.Unlock()
				return
			}

			// ignore stale votes: only accept while still candidate in same term
			if n.role != candidate || n.currentTerm != term {
				n.mu.Unlock()
				return
			}

			// if votes received from majority servers become leader
			if rep.VoteGranted {
				votes++
				if votes >= majority {
					n.mu.Unlock()
					n.becomeLeader() // takes n.mu itself, so unlocked here
					return
				}
			}
			n.mu.Unlock()
		}(peer)
	}
}

func randomElectionTimeout() time.Duration {
	// 150-300ms
	return time.Duration(150+rand.Intn(151)) * time.Millisecond
}

func (n *Node) becomeLeader() {
	n.mu.Lock()
	if n.role != candidate {
		n.mu.Unlock()
		return
	}
	n.role = leader

	// cancel the previous leadership term's heartbeat senders before launching new ones.
	// Stops old leader's heartbeat goroutines immediately on step-down/re-election.
	if n.senderStop != nil {
		close(n.senderStop)
	}
	senderStop := make(chan struct{})
	n.senderStop = senderStop

	// Optimistic start (5.3): assume each peer is up to date with us, i.e.
	// nextIndex = lastLogIndex + 1. If a peer is behind, AppendEntries will be
	// rejected and replicateTo decrements nextIndex until logs line up.
	lastLogIndex := n.lastLogIndex()
	n.nextIndex = make(map[CandidateID]int, len(n.peers))
	n.matchIndex = make(map[CandidateID]int, len(n.peers))
	for _, peer := range n.peers {
		n.nextIndex[peer] = lastLogIndex + 1
		n.matchIndex[peer] = 0
	}

	term := n.currentTerm
	leaderID := n.id
	n.mu.Unlock()

	n.resetElectionTimeout() // switch timer to heartbeat interval
	_ = term
	_ = leaderID

	// dedicated long-lived sender goroutine per peer
	for _, peer := range n.peers {
		go n.appendSender(peer, senderStop)
	}
}

// appendSender is the dedicated long-lived goroutine for one peer.
// In Raft a heartbeat is just an AppendEntries with an empty Entries slice,
// so replicateTo handles both heartbeats and log replication.
func (n *Node) appendSender(peer CandidateID, stop <-chan struct{}) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	// immediate AppendEntries on becoming leader (establishes leadership / no-op log push)
	n.replicateTo(peer)

	for {
		select {
		case <-stop:
			return
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.replicateTo(peer)
		}
	}
}

// Propose submits a client command to be appended to the leader's log (§5.3).
// It returns (logIndex, term, true) when the leader accepted the command into
// its local log; otherwise ok is false (node is not leader / leadership changed).
// Acceptance means appended locally, not committed — commitment requires majority.
// The per-peer senders replicate the new entry within one heartbeat interval.
func (n *Node) Propose(command []byte) (index int, term int, ok bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != leader {
		return 0, n.currentTerm, false
	}
	n.appendLocal(command)
	last := n.log[n.lastLogIndex()]
	return last.logIndex, n.currentTerm, true
}

// StateMachine exposes the node's state machine (used by tests/inspection).
func (n *Node) StateMachine() StateMachine {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stateMachine
}

// stepDown converts the node to follower and stops heartbeat senders.
// caller must hold n.mu.
func (n *Node) stepDown() {
	n.role = follower
	if n.senderStop != nil {
		close(n.senderStop)
		n.senderStop = nil
	}
}

// Client Methods
func (n *Node) sendRequestVote(ctx context.Context, peer CandidateID,
	req *accordproto.RequestVoteRequest) (*accordproto.RequestVoteResponse, error) {
	return n.clients[peer].RequestVote(ctx, req)
}

func (n *Node) sendAppendEntries(ctx context.Context, peer CandidateID,
	req *accordproto.AppendEntriesRequest) (*accordproto.AppendEntriesResponse, error) {
	return n.clients[peer].AppendEntries(ctx, req)
}

// IN-coming RPC Handlers
func (n *Node) HandleRequestVote(req *accordproto.RequestVoteRequest) *accordproto.RequestVoteResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < int64(n.currentTerm) {
		return &accordproto.RequestVoteResponse{
			Term:        int64(n.currentTerm),
			VoteGranted: false,
		}
	}

	if req.Term > int64(n.currentTerm) {
		n.currentTerm = int(req.Term)
		n.votedFor = nil
		n.stepDown()
	}

	// Election restriction (5.4): grant vote only if we haven't voted for someone
	// else this term AND the candidate's log is at least as up-to-date as ours.
	if (n.votedFor == nil || *n.votedFor == CandidateID(req.CandidateId)) &&
		n.isUpToDate(int(req.LastLogTerm), int(req.LastLogIndex)) {
		v := CandidateID(req.CandidateId)
		n.votedFor = &v
		n.resetElectionTimeout() // election timer resets on granted votes

		return &accordproto.RequestVoteResponse{
			Term:        int64(n.currentTerm),
			VoteGranted: true,
		}
	}

	return &accordproto.RequestVoteResponse{
		Term:        int64(n.currentTerm),
		VoteGranted: false,
	}
}

func (n *Node) HandleAppendEntries(req *accordproto.AppendEntriesRequest) *accordproto.AppendEntriesResponse {
	n.mu.Lock()
	defer n.mu.Unlock()

	if req.Term < int64(n.currentTerm) {
		return &accordproto.AppendEntriesResponse{
			Term:    int64(n.currentTerm),
			Success: false,
		}
	}

	if req.Term > int64(n.currentTerm) {
		n.currentTerm = int(req.Term)
		n.votedFor = nil
		n.stepDown()
	} else if n.role == candidate {
		// AppendEntries RPC received from new leader (same term) -> convert to follower
		n.stepDown()
	}

	// Reset election timeout for any AppendEntries from a legitimate current-term
	// leader, EVEN if the log consistency check below fails. Otherwise log-repair
	// rejections would let followers time out and start elections against a live leader.
	n.resetElectionTimeout()

	return &accordproto.AppendEntriesResponse{
		Term:    int64(n.currentTerm),
		Success: n.appendFromLeader(req),
	}
}
