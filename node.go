package accord

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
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
	id    CandidateID
	peers []CandidateID
	role  Role

	mu          sync.Mutex
	currentTerm int
	votedFor    *CandidateID
	log         []LogEntry

	commitIndex int
	lastApplied int

	// reinitalised after election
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
		resetTimer: make(chan struct{}, 1), // heartbeat handler can reqeust a reset without waiting for the timer goroutine to be ready to receive.
		stopCh:     make(chan struct{}),
	}
}

func (n *Node) Start() {
	go n.timerLoop()
}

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
	if !timer.Stop() {
		select {
		// drain to avoid stale fires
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
	return time.Duration(150+rand.Intn(151)) * time.Millisecond
}
