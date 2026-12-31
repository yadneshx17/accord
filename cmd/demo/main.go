package main

import (
	"bufio"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/yadneshx17/accord"
	"github.com/yadneshx17/accord/internal/cluster"
	"github.com/yadneshx17/accord/internal/statemachine"
)

func main() {
	ids := []accord.CandidateID{"node-01", "node-02", "node-03", "node-04", "node-05"}
	c, err := cluster.StartWithIDs(ids)
	if err != nil {
		fmt.Fprintf(os.Stderr, "start cluster: %v\n", err)
		os.Exit(1)
	}

	stopped := map[accord.CandidateID]bool{}
	shutdown := func() {
		for _, id := range ids {
			if !stopped[id] {
				_ = c.StopNode(id)
				stopped[id] = true
			}
		}
		c.Stop()
	}

	// Graceful shutdown on Ctrl+C.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt)
	go func() {
		<-sigCh
		fmt.Println("\ninterrupt received, shutting down...")
		shutdown()
		os.Exit(0)
	}()

	fmt.Println("Accord demo cluster started (5 nodes, local gRPC).")
	fmt.Println("Type 'help' for commands. Waiting for leader election...")
	fmt.Println()

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 1024), 1024*1024)
	for {
		fmt.Print("accord> ")
		if !scanner.Scan() {
			fmt.Println()
			break
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		cmd := strings.ToLower(fields[0])

		switch cmd {
		case "help":
			printHelp()
		case "status":
			printStatus(c, ids, stopped)
		case "propose":
			arg := strings.TrimSpace(line[len(fields[0]):])
			if arg == "" {
				fmt.Println("usage: propose <command>")
				continue
			}
			handlePropose(c, ids, stopped, arg)
		case "logs":
			if len(fields) != 2 {
				fmt.Println("usage: logs <nodeID>")
				continue
			}
			printLogs(c, accord.CandidateID(fields[1]), stopped)
		case "state":
			if len(fields) != 2 {
				fmt.Println("usage: state <nodeID>")
				continue
			}
			printState(c, accord.CandidateID(fields[1]))
		case "stop":
			if len(fields) != 2 {
				fmt.Println("usage: stop <nodeID>")
				continue
			}
			id := accord.CandidateID(fields[1])
			if _, ok := c.Nodes[id]; !ok {
				fmt.Printf("unknown node %q\n", id)
				continue
			}
			if stopped[id] {
				fmt.Printf("%s is already stopped\n", id)
				continue
			}
			if err := c.StopNode(id); err != nil {
				fmt.Printf("stop %s: %v\n", id, err)
				continue
			}
			stopped[id] = true
			fmt.Printf("%s stopped (node process + RPC server). It will not restart (no persistence/recovery).\n", id)
		case "exit", "quit":
			shutdown()
			fmt.Println("cluster stopped.")
			return
		default:
			fmt.Printf("unknown command %q (type 'help')\n", cmd)
		}
	}
	if err := scanner.Err(); err != nil {
		fmt.Fprintf(os.Stderr, "input error: %v\n", err)
	}
	shutdown()
	fmt.Println("cluster stopped.")
}

func printHelp() {
	fmt.Println("Commands:")
	fmt.Println("  status                 Show node role/term/log/commit/apply state")
	fmt.Println("  propose <command>      Submit command to current leader (supports spaces)")
	fmt.Println("  logs <nodeID>          Show log entries (excluding dummy index 0)")
	fmt.Println("  state <nodeID>         Show applied commands from dummy state machine")
	fmt.Println("  stop <nodeID>          Stop a node + RPC server (no restart)")
	fmt.Println("  help                   Show this help")
	fmt.Println("  exit                   Gracefully stop cluster and exit")
	fmt.Println()
	fmt.Println("Notes:")
	fmt.Println("  - Proposal acceptance != commitment. Commitment needs majority replication.")
	fmt.Println("  - isolate/heal are not implemented: clean heal needs restartable/fixed-address")
	fmt.Println("    transport wiring (out of scope for this demo).")
}

func printStatus(c *cluster.Cluster, ids []accord.CandidateID, stopped map[accord.CandidateID]bool) {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tROLE\tTERM\tLAST_LOG\tCOMMIT\tAPPLIED")
	for _, id := range sortedIDs(ids) {
		cn := c.Nodes[id]
		st := cn.Node.Status()
		role := st.Role
		if stopped[id] {
			role = "stopped"
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\t%d\n", st.ID, role, st.Term, st.LastLogIndex, st.CommitIndex, st.LastApplied)
	}
	_ = w.Flush()
}

func handlePropose(c *cluster.Cluster, ids []accord.CandidateID, stopped map[accord.CandidateID]bool, command string) {
	var leaders []accord.CandidateID
	for _, id := range sortedIDs(ids) {
		if stopped[id] {
			continue
		}
		st := c.Nodes[id].Node.Status()
		if st.Role == "leader" {
			leaders = append(leaders, id)
		}
	}

	switch len(leaders) {
	case 0:
		fmt.Println("no leader available (election in progress or quorum lost)")
		return
	case 1:
		// ok
	default:
		fmt.Printf("leadership ambiguous (transient): %v\n", leaders)
		return
	}

	leaderID := leaders[0]
	index, term, ok := c.Nodes[leaderID].Node.Propose([]byte(command))
	if !ok {
		fmt.Printf("proposal rejected by %s (leadership changed before append)\n", leaderID)
		return
	}
	fmt.Printf("accepted by %s (term=%d index=%d)\n", leaderID, term, index)

	// Acceptance != commitment: wait briefly for the leader to commit this index.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st := c.Nodes[leaderID].Node.Status()
		if st.CommitIndex >= index {
			fmt.Printf("committed (leader commitIndex=%d)\n", st.CommitIndex)
			return
		}
		if stopped[leaderID] || st.Role != "leader" || st.Term != term {
			fmt.Println("accepted but not committed yet (leader changed/stopped before commit)")
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	st := c.Nodes[leaderID].Node.Status()
	fmt.Printf("accepted but not committed yet (leader commitIndex=%d, likely no quorum)\n", st.CommitIndex)
}

func printLogs(c *cluster.Cluster, id accord.CandidateID, stopped map[accord.CandidateID]bool) {
	cn, ok := c.Nodes[id]
	if !ok {
		fmt.Printf("unknown node %q\n", id)
		return
	}
	st := cn.Node.Status()
	entries := cn.Node.LogSnapshot()

	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	state := "running"
	if stopped[id] {
		state = "stopped"
	}
	fmt.Fprintf(os.Stdout, "node=%s role=%s term=%d commitIndex=%d (%s)\n", id, st.Role, st.Term, st.CommitIndex, state)
	fmt.Fprintln(w, "INDEX\tTERM\tCOMMAND\tCOMMITTED")
	for _, e := range entries {
		committed := e.Index <= st.CommitIndex
		fmt.Fprintf(w, "%d\t%d\t%s\t%t\n", e.Index, e.Term, string(e.Command), committed)
	}
	_ = w.Flush()
	if len(entries) == 0 {
		fmt.Println("(no log entries)")
	}
}

func printState(c *cluster.Cluster, id accord.CandidateID) {
	cn, ok := c.Nodes[id]
	if !ok {
		fmt.Printf("unknown node %q\n", id)
		return
	}
	dummy, ok := cn.Node.StateMachine().(*statemachine.Dummy)
	if !ok {
		fmt.Println("state machine is not the demo dummy implementation")
		return
	}
	applied := dummy.AppliedCommands()
	if len(applied) == 0 {
		fmt.Println("(no applied commands)")
		return
	}
	for i, cmd := range applied {
		fmt.Printf("%d\t%s\n", i+1, string(cmd))
	}
}

func sortedIDs(ids []accord.CandidateID) []accord.CandidateID {
	out := make([]accord.CandidateID, len(ids))
	copy(out, ids)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}
