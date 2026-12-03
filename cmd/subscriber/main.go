package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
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
	afterFlag := flag.Int64("after", -1, "replay messages after this ID (0 = all); default: new only")
	reconnect := flag.Bool("reconnect", true, "reconnect after interruption using last received ID")
	flag.Parse()
	if flag.NArg() != 0 || !broker.ValidTopic(*topic) || *afterFlag < -1 {
		return fmt.Errorf("usage: subscriber -broker URL -topic TOPIC [-after ID] [-reconnect=false]")
	}
	c, err := client.New(*address)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var after *int64
	if *afterFlag >= 0 {
		n := *afterFlag
		after = &n
	}
	for {
		res, err := c.Subscribe(ctx, *topic, after)
		if err == nil {
			if after == nil {
				// This optional broker extension closes the reconnect gap even when the
				// first connection ends before receiving its first message.
				if cursor, parseErr := strconv.ParseInt(res.Header.Get("X-Subscription-Cursor"), 10, 64); parseErr == nil && cursor >= 0 {
					after = &cursor
				}
			}
			fmt.Fprintf(os.Stderr, "subscribed to %s\n", *topic)
			decoder := json.NewDecoder(res.Body)
			for {
				var m broker.Message
				if err = decoder.Decode(&m); err != nil {
					break
				}
				if m.Topic != *topic || m.ID <= 0 || (after != nil && m.ID <= *after) {
					err = fmt.Errorf("invalid or out-of-order message")
					break
				}
				// stdout has exactly the format required by the lab; status is on stderr.
				fmt.Printf("[%s] %s: %s\n", m.Topic, m.Sender, m.Body)
				id := m.ID
				after = &id
			}
			res.Body.Close()
		}
		if ctx.Err() != nil {
			return nil
		}
		if !*reconnect {
			if err == io.EOF {
				return nil
			}
			return err
		}
		fmt.Fprintln(os.Stderr, "stream interrupted; retrying in 1s:", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
}
