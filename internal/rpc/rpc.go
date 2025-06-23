// TODO: address edge case in rpc.go
package rpc

import (
	"context"
	"encoding/json"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

const ServiceName = "router.v1.StreamRouter"

type JSONCodec struct{}

func (JSONCodec) Name() string                           { return "json" }
func (JSONCodec) Marshal(value any) ([]byte, error)      { return json.Marshal(value) }
func (JSONCodec) Unmarshal(data []byte, value any) error { return json.Unmarshal(data, value) }
func RegisterCodec()                                     { encoding.RegisterCodec(JSONCodec{}) }

type ClientFrame struct {
	Kind          string          `json:"kind"`
	ClientID      string          `json:"client_id,omitempty"`
	Topic         string          `json:"topic,omitempty"`
	AfterSequence uint64          `json:"after_sequence,omitempty"`
	AckSequence   uint64          `json:"ack_sequence,omitempty"`
	Data          json.RawMessage `json:"data,omitempty"`
}

type Event struct {
	Topic       string          `json:"topic"`
	Sequence    uint64          `json:"sequence"`
	Publisher   string          `json:"publisher"`
	PublishedAt string          `json:"published_at"`
	Data        json.RawMessage `json:"data"`
}

type ServerFrame struct {
	Kind         string `json:"kind"`
	RetainedFrom uint64 `json:"retained_from,omitempty"`
	Event        *Event `json:"event,omitempty"`
}

type StreamRouterServer interface {
	Connect(StreamRouterConnectServer) error
}
type StreamRouterConnectServer interface {
	Send(*ServerFrame) error
	Receive() (*ClientFrame, error)
	grpc.ServerStream
}

func RegisterStreamRouterServer(server *grpc.Server, implementation StreamRouterServer) {
	server.RegisterService(&ServiceDesc, implementation)
}

var ServiceDesc = grpc.ServiceDesc{ServiceName: ServiceName, HandlerType: (*StreamRouterServer)(nil), Streams: []grpc.StreamDesc{{StreamName: "Connect", Handler: connectHandler, ServerStreams: true, ClientStreams: true}}}

type connectServer struct{ grpc.ServerStream }

func (s *connectServer) Send(frame *ServerFrame) error { return s.ServerStream.SendMsg(frame) }
func (s *connectServer) Receive() (*ClientFrame, error) {
	frame := new(ClientFrame)
	if err := s.ServerStream.RecvMsg(frame); err != nil {
		return nil, err
	}
	return frame, nil
}
func connectHandler(srv any, stream grpc.ServerStream) error {
	return srv.(StreamRouterServer).Connect(&connectServer{ServerStream: stream})
}

type StreamRouterClient struct{ connection grpc.ClientConnInterface }

func NewStreamRouterClient(connection grpc.ClientConnInterface) *StreamRouterClient {
	return &StreamRouterClient{connection: connection}
}
func (c *StreamRouterClient) Connect(ctx context.Context, options ...grpc.CallOption) (*ConnectClient, error) {
	stream, err := c.connection.NewStream(ctx, &ServiceDesc.Streams[0], "/"+ServiceName+"/Connect", options...)
	if err != nil {
		return nil, err
	}
	return &ConnectClient{ClientStream: stream}, nil
}

type ConnectClient struct{ grpc.ClientStream }

func (c *ConnectClient) Send(frame *ClientFrame) error { return c.ClientStream.SendMsg(frame) }
func (c *ConnectClient) Receive() (*ServerFrame, error) {
	frame := new(ServerFrame)
	if err := c.ClientStream.RecvMsg(frame); err != nil {
		return nil, err
	}
	return frame, nil
}
