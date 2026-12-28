package transport

import (
	accordproto "github.com/yadneshx17/accord/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type GRPClient struct {
	Conn   *grpc.ClientConn
	Client accordproto.AccordClient
}

func NewGRPClient(addr string) (*GRPClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &GRPClient{
		Conn:   conn,
		Client: accordproto.NewAccordClient(conn),
	}, nil
}

func (c *GRPClient) Connect() accordproto.AccordClient {
	return c.Client
}

func (c *GRPClient) Close() error {
	return c.Conn.Close()
}

// Reconnect clears gRPC's backoff after a node is restarted on the same address.
func (c *GRPClient) Reconnect() {
	c.Conn.ResetConnectBackoff()
}
