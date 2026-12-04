package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"lab4/internal/broker"
	"lab4/internal/grpcclient"

	"google.golang.org/grpc/status"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	address := flag.String("broker", "localhost:50051", "broker gRPC address")
	topic := flag.String("topic", "", "topic")
	afterFlag := flag.Int64("after", -1, "replay messages after this ID (0 = all); default: new only")
	reconnect := flag.Bool("reconnect", true, "reconnect after interruption using last received ID")
	flag.Parse()
	if flag.NArg() != 0 || !broker.ValidTopic(*topic) || *afterFlag < -1 {
		return fmt.Errorf("usage: grpc-subscriber -broker HOST:PORT -topic TOPIC [-after ID] [-reconnect=false]")
	}
	client, err := grpcclient.New(*address)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var after *int64
	if *afterFlag >= 0 {
		value := *afterFlag
		after = &value
	}
	for {
		stream, cursor, streamErr := client.Subscribe(ctx, *topic, after)
		if streamErr == nil {
			if after == nil {
				after = &cursor
			}
			fmt.Fprintf(os.Stderr, "subscribed to %s\n", *topic)
			for {
				message, receiveErr := stream.Recv()
				if receiveErr != nil {
					streamErr = receiveErr
					break
				}
				if message.GetTopic() != *topic || message.GetId() <= 0 || (after != nil && message.GetId() <= *after) || message.GetTime() == nil || !message.GetTime().IsValid() {
					streamErr = fmt.Errorf("invalid or out-of-order message")
					break
				}
				fmt.Printf("[%s] %s: %s\n", message.GetTopic(), message.GetSender(), message.GetBody())
				id := message.GetId()
				after = &id
			}
		}
		if ctx.Err() != nil {
			return nil
		}
		if !*reconnect {
			if streamErr == io.EOF {
				return nil
			}
			return streamErr
		}
		fmt.Fprintln(os.Stderr, "stream interrupted; retrying in 1s:", status.Convert(streamErr).Message())
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
}
