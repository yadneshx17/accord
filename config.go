package accord

import "time"

// Paper §5.6: broadcastTime ≪ electionTimeout ≪ MTBF.
// MTBF is an external reliability measure (average time between server
// failures), not a Raft timer; it is not configured by a node.
// Only heartbeat (50ms) and randomized election timeout (150–300ms) are timers.
const heartbeatInterval = 50 * time.Millisecond
