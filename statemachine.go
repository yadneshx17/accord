package accord

// StateMachine applies committed commands. Raft knows nothing about what a
// command means — commands are opaque bytes to Raft.
//
// Contract for implementations:
//   - Apply is called sequentially, in log order, for each committed entry once.
//   - Apply runs while Node.mu is held: keep it fast and NEVER call back into
//     methods on Node (that would self-deadlock on Node.mu).
//   - Copy command if you need to retain it beyond the call (Dummy does bytes.Clone).
type StateMachine interface {
	Apply(command []byte)
}

// applyCommitted delivers newly committed entries to the state machine in order.
// Invariant maintained by Raft: lastApplied <= commitIndex <= lastLogIndex().
// Caller must hold n.mu.
func (n *Node) applyCommitted() {
	for n.lastApplied < n.commitIndex {
		next := n.lastApplied + 1
		if n.stateMachine != nil {
			n.stateMachine.Apply(n.log[next].Command)
		}
		n.lastApplied = next
	}
}
