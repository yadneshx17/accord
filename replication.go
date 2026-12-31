package accord

import (
	"context"
	"time"

	accordproto "github.com/yadneshx17/accord/proto"
)

// Replication & Commitment

// replicateTo sends an AppendEntries RPC to one peer carrying everything the
// follower needs from nextIndex[peer] onward. Empty entries == heartbeat.
// Called sequentially by that peer's single appendSender goroutine.
func (n *Node) replicateTo(peer CandidateID) {
	n.mu.Lock()
	if n.role != leader {
		n.mu.Unlock()
		return
	}

	next := n.nextIndex[peer] // invariant: 1 <= next <= len(n.log)
	prevIndex := next - 1
	prevTerm := n.log[prevIndex].termNo
	entries := n.entriesForReplication(next)

	req := &accordproto.AppendEntriesRequest{
		Term:         int64(n.currentTerm),
		LeaderId:     string(n.id),
		PrevLogIndex: int64(prevIndex),
		PrevLogTerm:  int64(prevTerm),
		Entries:      entries,
		LeaderCommit: int64(n.commitIndex),
	}
	sentTerm := n.currentTerm
	n.mu.Unlock() // never hold n.mu across network I/O

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	rep, err := n.sendAppendEntries(ctx, peer, req)
	if err != nil {
		return // unreachable/timed-out follower: retry on next 50ms tick
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Follower knows a higher term -> immediately give up leadership.
	if int(rep.Term) > n.currentTerm {
		n.currentTerm = int(rep.Term)
		n.votedFor = nil
		n.stepDown()
		return
	}

	// Stale responses.
	// Ignore replies from an old leadership term or after we stepped down.
	if n.role != leader || n.currentTerm != sentTerm {
		return
	}

	if !rep.Success {
		// Follower rejected prevLogIndex/prevLogTerm (consistency check failed).
		// Back up nextIndex by 1 so the next RPC probes an earlier prefix.
		// Floor at 1 so prevLogIndex never goes below 0 (the dummy entry).
		if n.nextIndex[peer] > 1 {
			n.nextIndex[peer]--
		}
		return
	}

	// Success: follower now stores our log up to prevIndex + len(entries).
	// Update monotonically so an older reply could never move matchIndex backwards.
	matched := prevIndex + len(entries)
	if matched > n.matchIndex[peer] {
		n.matchIndex[peer] = matched
		if matched+1 > n.nextIndex[peer] {
			n.nextIndex[peer] = matched + 1
		}
		n.advanceCommitIndex()
	}
}

// appendFromLeader runs Figure 2 rules 2-5 on a follower after term checks have
// already passed. Caller must hold n.mu. Returns false if consistency check fails.
func (n *Node) appendFromLeader(req *accordproto.AppendEntriesRequest) bool {
	prevIndex, prevTerm := int(req.PrevLogIndex), int(req.PrevLogTerm)

	// Rule 2: reject if our log doesn't contain an entry matching prevLogIndex/prevLogTerm.
	if !n.matchPrevLog(prevIndex, prevTerm) {
		return false
	}

	// Rules 3 & 4: delete conflicting suffix entries (if any) and append new ones.
	n.appendEntriesFrom(prevIndex, req.Entries)

	// Rule 5: commit index propagation. Followers only learn commitIndex from the
	// leader, capped at our own last log index (we can't commit entries we don't have).
	if leaderCommit := int(req.LeaderCommit); leaderCommit > n.commitIndex {
		if leaderCommit > n.lastLogIndex() {
			n.commitIndex = n.lastLogIndex()
		} else {
			n.commitIndex = leaderCommit
		}
		n.applyCommitted()
	}

	return true
}

// advanceCommitIndex advances the leader's commitIndex once a majority of servers
// store an entry in the leader's CURRENT term (5.3 / Figure 8).
// Caller must hold n.mu.
func (n *Node) advanceCommitIndex() {
	totalServers := len(n.peers) + 1 // peers + self
	majority := totalServers/2 + 1

	// Find the highest qualifying index N > commitIndex. Scanning downward means
	// the first match is the highest; entries below N become committed too because
	// a log is a contiguous prefix (this also pulls in committed-by-indirection
	// entries from older terms below N).
	for idx := n.lastLogIndex(); idx > n.commitIndex; idx-- {
		// Figure 8 rule: never commit entries from previous terms by counting
		// replicas. Only current-term entries can be committed this way.
		if n.log[idx].termNo != n.currentTerm {
			continue
		}

		replicas := 1 // self (n.matchIndex only tracks peers; leader has all its own entries)
		for _, peer := range n.peers {
			if n.matchIndex[peer] >= idx {
				replicas++
			}
		}

		if replicas >= majority {
			n.commitIndex = idx
			n.applyCommitted()
			return
		}
	}
}
