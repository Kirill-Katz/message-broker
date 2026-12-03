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
	"lab4/internal/client"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	address := flag.String("broker", "http://localhost:8080", "broker HTTP address")
	topic := flag.String("topic", "", "topic")
	sender := flag.String("sender", "", "publisher name")
	token := flag.String("token", os.Getenv("BROKER_TOKEN"), "bearer token (defaults to BROKER_TOKEN)")
	flag.Parse()
	if flag.NArg() != 0 || !broker.ValidTopic(*topic) || strings.TrimSpace(*sender) == "" || *token == "" {
		return fmt.Errorf("usage: publisher -broker URL -topic TOPIC -sender NAME [-token TOKEN]; token may come from BROKER_TOKEN")
	}
	c, err := client.New(*address)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Unblock a terminal/stdin read when interrupted.
	go func() { <-ctx.Done(); _ = os.Stdin.Close() }()
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	failed := false
	for scanner.Scan() {
		request, cancel := context.WithTimeout(ctx, 15*time.Second)
		message, err := c.Publish(request, *topic, *sender, scanner.Text(), *token)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			// Do not silently retry: a lost response may already have been committed.
			fmt.Fprintln(os.Stderr, "publish failed:", err)
			failed = true
			continue
		}
		fmt.Printf("accepted [%s] id=%d time=%s\n", message.Topic, message.ID, message.Time.Format(time.RFC3339Nano))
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
