package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/AsimAltaf-eg/resumable-stream-router/internal/rpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "router address")
	topic := flag.String("topic", "alerts", "topic")
	clientID := flag.String("client", "routectl", "client ID")
	after := flag.Uint64("after", 0, "resume after sequence")
	publish := flag.String("publish", "", "JSON value to publish; empty subscribes")
	flag.Parse()
	rpc.RegisterCodec()
	connection, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.ForceCodec(rpc.JSONCodec{})))
	if err != nil {
		fail(err)
	}
	defer connection.Close()
	ctx := context.Background()
	if *publish != "" {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
	}
	stream, err := rpc.NewStreamRouterClient(connection).Connect(ctx)
	if err != nil {
		fail(err)
	}
	if err := stream.Send(&rpc.ClientFrame{Kind: "hello", ClientID: *clientID, Topic: *topic, AfterSequence: *after}); err != nil {
		fail(err)
	}
	if *publish != "" {
		data := json.RawMessage(*publish)
		if !json.Valid(data) {
			fail(fmt.Errorf("publish value must be JSON"))
		}
		if _, err := stream.Receive(); err != nil {
			fail(err)
		}
		if err := stream.Send(&rpc.ClientFrame{Kind: "publish", Data: data}); err != nil {
			fail(err)
		}
	}
	for {
		frame, err := stream.Receive()
		if err != nil {
			fail(err)
		}
		if frame.Event == nil {
			continue
		}
		encoded, _ := json.MarshalIndent(frame.Event, "", "  ")
		fmt.Println(string(encoded))
		_ = stream.Send(&rpc.ClientFrame{Kind: "ack", AckSequence: frame.Event.Sequence})
		if *publish != "" && frame.Event.Publisher == *clientID {
			return
		}
	}
}

func fail(err error) { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
