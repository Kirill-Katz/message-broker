package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	brokerv1 "lab4/gen/broker/v1"
	"lab4/internal/auth"
	"lab4/internal/broker"
	"lab4/internal/grpcapi"

	"google.golang.org/grpc"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	listenAddress := flag.String("listen", ":50051", "gRPC listen address")
	dataPath := flag.String("data", "data-grpc", "persistent data directory (one broker per directory)")
	tokensPath := flag.String("tokens", "tokens.json", "publisher token JSON file")
	logPath := flag.String("log", "grpc-broker.log", "JSON log file (also logged to stderr)")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected arguments")
	}
	logFile, err := os.OpenFile(*logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer logFile.Close()
	logger := slog.New(slog.NewJSONHandler(io.MultiWriter(os.Stderr, logFile), nil))
	tokens, err := auth.LoadTokens(*tokensPath)
	if err != nil {
		return fmt.Errorf("load tokens: %w", err)
	}
	b, err := broker.Open(*dataPath)
	if err != nil {
		return fmt.Errorf("open broker: %w", err)
	}
	defer b.Close()
	listener, err := net.Listen("tcp", *listenAddress)
	if err != nil {
		return err
	}
	defer listener.Close()
	server := grpc.NewServer()
	brokerv1.RegisterBrokerServer(server, &grpcapi.Server{Broker: b, Tokens: tokens, Logger: logger})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(listener) }()
	logger.Info("listening", "address", listener.Addr().String(), "data", *dataPath)
	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return err
		}
	case <-ctx.Done():
		// Closing the core wakes idle subscription handlers before graceful stop.
		if err := b.Close(); err != nil {
			logger.Error("close store", "error", err)
		}
		stopped := make(chan struct{})
		go func() { server.GracefulStop(); close(stopped) }()
		select {
		case <-stopped:
		case <-time.After(10 * time.Second):
			server.Stop()
		}
	}
	return nil
}
