package accord

import (
	"bytes"

	accordproto "github.com/yadneshx17/accord/proto"
)

// Local log helpers. All of these assume caller holds n.mu.

// lastLogIndex returns the index of the last entry in n.log.
// With the dummy entry at n.log[0], an otherwise empty log has last index 0.
func (n *Node) lastLogIndex() int {
	return len(n.log) - 1
}

// lastLogTerm returns the term of the last entry in n.log (0 if only dummy exists).
func (n *Node) lastLogTerm() int {
	return n.log[n.lastLogIndex()].termNo
}

// matchPrevLog checks Raft's log consistency check (5.3 / Figure 2 step 2):
// follower must contain an entry at prevIndex whose term equals prevTerm.
// prevIndex == 0 matches the dummy entry (term 0) without touching real data.
func (n *Node) matchPrevLog(prevIndex, prevTerm int) bool {
	if prevIndex < 0 || prevIndex > n.lastLogIndex() {
		return false // follower log is too short for prevIndex
	}
	return n.log[prevIndex].termNo == prevTerm
}

// isUpToDate implements the 5.4 election restriction:
// compare logs by (lastLogTerm, lastLogIndex) — term of last entry first,
// and only break ties (equal last term) by log length (last index).
func (n *Node) isUpToDate(candidateLastTerm, candidateLastIndex int) bool {
	lastTerm, lastIndex := n.lastLogTerm(), n.lastLogIndex()
	if candidateLastTerm != lastTerm {
		return candidateLastTerm > lastTerm
	}
	return candidateLastIndex >= lastIndex
}

// appendLocal appends a brand-new command to the leader's own log in the current term.
func (n *Node) appendLocal(command []byte) {
	n.log = append(n.log, LogEntry{
		termNo:   n.currentTerm,
		logIndex: n.lastLogIndex() + 1,
		Command:  bytes.Clone(command),
	})
}

// appendEntriesFrom applies Figure 2 rules 3 & 4 after matchPrevLog succeeded.
// Entries at or before prevIndex are already known to match the leader and are
// NEVER touched. Only positions after prevIndex are inspected/appended.
func (n *Node) appendEntriesFrom(prevIndex int, entries []*accordproto.LogEntry) {
	for i, entry := range entries {
		idx := prevIndex + 1 + i
		term := int(entry.Term)

		if idx < len(n.log) {
			if n.log[idx].termNo == term {
				// Already have this exact entry — skip it and leave the rest of
				// our log alone (do NOT truncate just because entries overlap).
				continue
			}
			// Rule 3 (conflict): same index but different term -> delete this
			// entry and ALL entries that follow it, then append the new ones.
			n.log = n.log[:idx]
		}

		// Append at the end of the log (either past the old end, or right after
		// a conflict truncation brought len(n.log) down to idx).
		n.log = append(n.log, LogEntry{
			termNo:   term,
			logIndex: idx,
			Command:  bytes.Clone(entry.Command),
		})
	}
}

// entriesForReplication returns fresh proto messages for n.log[nextIndex:] so the
// RPC can be marshalled AFTER releasing n.mu without racing on log slices or
// sharing Command byte arrays with our internal log.
func (n *Node) entriesForReplication(nextIndex int) []*accordproto.LogEntry {
	out := make([]*accordproto.LogEntry, 0, len(n.log)-nextIndex)
	for i := nextIndex; i < len(n.log); i++ {
		e := n.log[i]
		out = append(out, &accordproto.LogEntry{
			Term:    int64(e.termNo),
			Index:   int64(i),
			Command: bytes.Clone(e.Command),
		})
	}
	return out
}
