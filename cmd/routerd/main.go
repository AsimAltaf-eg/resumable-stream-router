package main

import (
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"os"
	"sync/atomic"

	"github.com/AsimAltaf-eg/resumable-stream-router/internal/router"
	"github.com/AsimAltaf-eg/resumable-stream-router/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type service struct{ hub *router.Hub }

func (s *service) Connect(stream rpc.StreamRouterConnectServer) error {
	first, err := stream.Receive()
	if err != nil {
		return err
	}
	if first.Kind != "hello" || first.ClientID == "" {
		return status.Error(codes.InvalidArgument, "first frame must be hello with client_id and topic")
	}
	history, live, retainedFrom, cancel, err := s.hub.Subscribe(first.Topic, first.AfterSequence)
	if errors.Is(err, router.ErrResumeExpired) {
		return status.Errorf(codes.FailedPrecondition, "%v; retained_from=%d", err, retainedFrom)
	}
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	defer cancel()
	if err := stream.Send(&rpc.ServerFrame{Kind: "ready", RetainedFrom: retainedFrom}); err != nil {
		return err
	}
	for i := range history {
		event := history[i]
		if err := stream.Send(&rpc.ServerFrame{Kind: "event", Event: &event}); err != nil {
			return err
		}
	}
	receiveErrors := make(chan error, 1)
	var lastAck atomic.Uint64
	go func() {
		for {
			frame, err := stream.Receive()
			if err != nil {
				receiveErrors <- err
				return
			}
			switch frame.Kind {
			case "publish":
				if frame.Topic != "" && frame.Topic != first.Topic {
					receiveErrors <- status.Error(codes.InvalidArgument, "connection is bound to one topic")
					return
				}
				if _, err := s.hub.Publish(first.Topic, first.ClientID, frame.Data); err != nil {
					receiveErrors <- status.Error(codes.InvalidArgument, err.Error())
					return
				}
			case "ack":
				lastAck.Store(frame.AckSequence)
			default:
				receiveErrors <- status.Error(codes.InvalidArgument, "frame kind must be publish or ack")
				return
			}
		}
	}()
	for {
		select {
		case event, open := <-live:
			if !open {
				return status.Errorf(codes.ResourceExhausted, "slow subscriber disconnected after ack %d", lastAck.Load())
			}
			if err := stream.Send(&rpc.ServerFrame{Kind: "event", Event: &event}); err != nil {
				return err
			}
		case err := <-receiveErrors:
			if errors.Is(err, io.EOF) {
				receiveErrors = nil
				continue
			}
			return err
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}
}

func main() {
	addr := flag.String("addr", ":9090", "gRPC listen address")
	retention := flag.Int("retention", 256, "events retained per topic")
	flag.Parse()
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		slog.Error("listen", "error", err)
		os.Exit(1)
	}
	rpc.RegisterCodec()
	server := grpc.NewServer(grpc.ForceServerCodec(rpc.JSONCodec{}))
	rpc.RegisterStreamRouterServer(server, &service{hub: router.NewHub(*retention)})
	slog.Info("stream router ready", "address", *addr, "retention", *retention)
	if err := server.Serve(listener); err != nil {
		slog.Error("serve", "error", err)
		os.Exit(1)
	}
}
