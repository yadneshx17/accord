package transport

import (
	"context"
	"net"

	"github.com/yadneshx17/accord"
	accordproto "github.com/yadneshx17/accord/proto"
	"google.golang.org/grpc"
)

type Server struct {
	accordproto.UnimplementedAccordServer
	node   *accord.Node
	server *grpc.Server
	addr   string
}

func NewServer(n *accord.Node) *Server {
	s := &Server{
		node:   n,
		server: grpc.NewServer(),
	}
	// register our server as the implementation of AccordServer
	// without this incoming requests have no handler
	accordproto.RegisterAccordServer(s.server, s)
	return s
}

func (s *Server) Start() (string, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	s.addr = lis.Addr().String()
	// blocks forever
	go s.server.Serve(lis)
	return s.addr, nil
}

func (s *Server) Addr() string { return s.addr }

func (s *Server) Stop() { s.server.Stop() }

// forwarding
func (s *Server) RequestVote(ctx context.Context, req *accordproto.RequestVoteRequest) (*accordproto.RequestVoteResponse, error) {
	return s.node.HandleRequestVote(req), nil
}

func (s *Server) AppendEntries(ctx context.Context, req *accordproto.AppendEntriesRequest) (*accordproto.AppendEntriesResponse, error) {
	return s.node.HandleAppendEntries(req), nil
}
