package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"

	"lab4/internal/broker"
	"lab4/internal/client"
)

// receive owns one connection. Returning the cursor lets the caller reconnect
// without repeating messages already displayed during this process's lifetime.
func receive(ctx context.Context, c *client.Client, topic string, after *int64) (*int64, error) {
	response, err := c.Subscribe(ctx, topic, after)
	if err != nil {
		return after, err
	}
	defer response.Body.Close()

	if after == nil {
		// Remember the starting boundary even if this connection ends before its
		// first message. Other brokers may omit this optional header.
		cursor, err := strconv.ParseInt(response.Header.Get("X-Subscription-Cursor"), 10, 64)
		if err == nil && cursor >= 0 {
			after = &cursor
		}
	}
	fmt.Fprintf(os.Stderr, "subscribed to %s\n", topic)
	return printMessages(response.Body, os.Stdout, topic, after)
}

// printMessages validates ordering and advances the cursor only after output.
// Keeping I/O as reader/writer parameters makes stream behavior easy to test.
func printMessages(input io.Reader, output io.Writer, topic string, after *int64) (*int64, error) {
	decoder := json.NewDecoder(input)
	for {
		var message broker.Message
		if err := decoder.Decode(&message); err != nil {
			return after, err
		}
		if message.Topic != topic || message.ID <= 0 || (after != nil && message.ID <= *after) {
			return after, fmt.Errorf("invalid or out-of-order message")
		}
		if _, err := fmt.Fprintf(output, "[%s] %s: %s\n", message.Topic, message.Sender, message.Body); err != nil {
			return after, err
		}
		id := message.ID
		after = &id
	}
}
