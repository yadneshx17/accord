package accord

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	accordproto "github.com/yadneshx17/accord/proto"
)

type CandidateID string

type LogEntry struct {
	termNo   int
	logIndex int // derivable from slice position; matchIndex/nextIndex.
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

	mu          sync.Mutex
	currentTerm int
	votedFor    *CandidateID
	log         []LogEntry

	commitIndex int
	lastApplied int

	// initalised after election
	nextIndex  map[CandidateID]int
	matchIndex map[CandidateID]int

	resetTimer chan struct{}
	// pre-leadership cancellation channel :_)
	senderStop chan struct{}
	stopCh     chan struct{}
	stopOnce   sync.Once
}

// five indepent nodes ruinning locally, electing a leader maintaing leadership through heartbeats and electing another leader when the existing one stop.

func NewNode(id CandidateID, peers []CandidateID) *Node {
	return &Node{
		id:         id,
		peers:      peers,
		clients:    make(map[CandidateID]accordproto.AccordClient, len(peers)),
		resetTimer: make(chan struct{}, 1), // heartbeat handler can reqeust a reset without waiting for the timer goroutine to be ready to receive.
		stopCh:     make(chan struct{}),
	}
}

func (n *Node) SetClient(peer CandidateID, client accordproto.AccordClient) {
	n.clients[peer] = client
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
				// if election timeout elapse: start new startElection
				fmt.Printf("Election Timeout NodeID: %s\n", n.id)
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
	// fmt.Printf("NodeID: %s, Term: %d.\n", n.id, n.currentTerm)
	lastLogIndex := len(n.log)
	var lastLogTerm int64
	if len(n.log) > 0 {
		lastLogTerm = int64(n.log[len(n.log)-1].termNo)
	}

	req := &accordproto.RequestVoteRequest{
		Term:         int64(term),
		CandidateId:  string(n.id),
		LastLogIndex: int64(lastLogIndex),
		LastLogTerm:  lastLogTerm,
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

	lastLogIndex := len(n.log)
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
	fmt.Printf("Leader NodeID: %s, Term: %d.\n", leaderID, term)

	// dedicated long-lived sender goroutine per peer
	for _, peer := range n.peers {
		go n.appendSender(peer, senderStop)
	}
}

func (n *Node) appendSender(peer CandidateID, stop <-chan struct{}) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	// initial empty AppendEntries immediately on becoming leader
	n.sendHeartbeat(peer)

	for {
		select {
		case <-stop:
			return
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.sendHeartbeat(peer)
		}
	}
}

func (n *Node) sendHeartbeat(peer CandidateID) {
	n.mu.Lock()
	if n.role != leader {
		n.mu.Unlock()
		return
	}
	req := &accordproto.AppendEntriesRequest{
		Term:         int64(n.currentTerm),
		LeaderId:     string(n.id),
		LeaderCommit: int64(n.commitIndex),
	}
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	rep, err := n.sendAppendEntries(ctx, peer, req)
	if err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if int(rep.Term) > n.currentTerm {
		n.currentTerm = int(rep.Term)
		n.votedFor = nil
		n.stepDown()
	}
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

	if n.votedFor == nil || *n.votedFor == CandidateID(req.CandidateId) {
		v := CandidateID(req.CandidateId)
		n.votedFor = &v
		n.resetElectionTimeout()

		// To Do
		// log consistency/freshness check
		// candidate’s log is at least as up-to-date as receiver’s log
		// before granting vote.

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

		// To Do
		// prevLogIndex/prevLogTerm match,
		// conflict delete,
		// append entries,
		// advance commitIndex from leaderCommit.
	} else if n.role == candidate {
		// AppendEntries RPC received from new leader (same term) -> convert to follower
		n.stepDown()
	}

	n.resetElectionTimeout()

	return &accordproto.AppendEntriesResponse{
		Term:    int64(n.currentTerm),
		Success: true,
	}
}
