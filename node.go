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

func (n *Node) Start() {
	go n.timerLoop()
}

// single role-dependent time.Timer (50ms heartbeat / 150–300ms randomized election)
func (n *Node) timerLoop() {
	timer := time.NewTimer(n.timerDuration(n.role))
	defer timer.Stop()

	for {
		select {
		case <-timer.C:
			n.mu.Lock()
			role := n.role
			n.mu.Unlock()

			switch role {
			case leader:
				fmt.Printf("Heartbeat NodeID: %s\n", n.id)
				// to do send heartbeats
				//  long-lived sender goroutine per peer sending empty AppendEntries every 50ms; handle replies (higher-term step-down).
			default:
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
	n.stopOnce.Do(func() { close(n.stopCh) })
}

func (n *Node) startElection() {
	n.mu.Lock()
	n.role = candidate
	n.currentTerm++

	v := n.id
	// points to the ID that was voted for in that term, not to n.id, which would silently change if the node's field ever changed.
	n.votedFor = &v
	fmt.Printf("NodeID: %s, Term: %d.\n", n.id, n.currentTerm)
	n.mu.Unlock()
}

func randomElectionTimeout() time.Duration {
	// 150-300ms
	return time.Duration(150+rand.Intn(151)) * time.Millisecond
}

func (n *Node) becomeLeader() {
	n.mu.Lock()
	n.role = leader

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

	// TODO: send initial empty AppendEntries to each peer.
	// Requires peer clients (transport/cluster wiring) and long-lived sender goroutines per peer.
	// n.broadcastAppendEntries()
}

func (n *Node) becomeFollowr() {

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
		n.role = follower
		n.votedFor = nil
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

	if req.Term >= int64(n.currentTerm) {
		n.currentTerm = int(req.Term)
		// step down.
		n.role = follower
		n.votedFor = nil

		// To Do
		// prevLogIndex/prevLogTerm match,
		// conflict delete,
		// append entries,
		// advance commitIndex from leaderCommit.
	}

	n.resetElectionTimeout()

	return &accordproto.AppendEntriesResponse{
		Term:    int64(n.currentTerm),
		Success: true,
	}
}
