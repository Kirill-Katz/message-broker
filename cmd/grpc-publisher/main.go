package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"lab4/internal/broker"
	"lab4/internal/grpcclient"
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
	sender := flag.String("sender", "", "publisher name")
	token := flag.String("token", os.Getenv("BROKER_TOKEN"), "bearer token (defaults to BROKER_TOKEN)")
	flag.Parse()
	if flag.NArg() != 0 || !broker.ValidTopic(*topic) || strings.TrimSpace(*sender) == "" || *token == "" {
		return fmt.Errorf("usage: grpc-publisher -broker HOST:PORT -topic TOPIC -sender NAME [-token TOKEN]; token may come from BROKER_TOKEN")
	}
	client, err := grpcclient.New(*address)
	if err != nil {
		return err
	}
	defer client.Close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() { <-ctx.Done(); _ = os.Stdin.Close() }()
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	failed := false
	for scanner.Scan() {
		requestContext, cancel := context.WithTimeout(ctx, 15*time.Second)
		message, publishErr := client.Publish(requestContext, *topic, *sender, scanner.Text(), *token)
		cancel()
		if publishErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Do not retry an uncertain publish: the server may have committed it.
			fmt.Fprintln(os.Stderr, "publish failed:", publishErr)
			failed = true
			continue
		}
		fmt.Printf("accepted [%s] id=%d time=%s\n", message.GetTopic(), message.GetId(), message.GetTime().AsTime().Format(time.RFC3339Nano))
	}
	if ctx.Err() != nil {
		return nil
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if failed {
		return fmt.Errorf("one or more lines could not be confirmed; see errors above")
	}
	return nil
}
