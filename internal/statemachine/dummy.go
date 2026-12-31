package statemachine

import (
	"bytes"
	"sync"
)

// Dummy is an application-specific test state machine that only records the
// commands applied to it, in execution order (excluding uncommitted log entries).
type Dummy struct {
	mu      sync.Mutex
	Applied [][]byte
}

func (d *Dummy) Apply(command []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.Applied = append(d.Applied, bytes.Clone(command))
}

// AppliedCommands returns a deep copy of the applied commands so tests can
// inspect state safely while Raft goroutines are still calling Apply.
// Lock order is always Node.mu -> Dummy.mu (this method never takes Node.mu),
// so the two mutexes can never deadlock.
func (d *Dummy) AppliedCommands() [][]byte {
	d.mu.Lock()
	defer d.mu.Unlock()

	out := make([][]byte, len(d.Applied))
	for i, cmd := range d.Applied {
		out[i] = bytes.Clone(cmd)
	}
	return out
}
