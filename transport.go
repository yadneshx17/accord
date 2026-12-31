package accord

import (
	"context"

	accordproto "github.com/yadneshx17/accord/proto"
)

// Transport is the per-peer RPC surface a Raft node uses to talk to one peer.
// It abstracts network delivery so the consensus core is not coupled to gRPC.
type Transport interface {
	RequestVote(ctx context.Context, req *accordproto.RequestVoteRequest) (*accordproto.RequestVoteResponse, error)
	AppendEntries(ctx context.Context, req *accordproto.AppendEntriesRequest) (*accordproto.AppendEntriesResponse, error)
}
