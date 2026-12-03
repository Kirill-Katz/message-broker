package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"lab4/internal/broker"
	"lab4/internal/httpapi"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	listen := flag.String("listen", ":8080", "HTTP listen address")
	data := flag.String("data", "data", "persistent data directory (one broker per directory)")
	tokensPath := flag.String("tokens", "tokens.json", "publisher token JSON file")
	logPath := flag.String("log", "broker.log", "JSON log file (also logged to stderr)")
	writeTimeout := flag.Duration("write-timeout", 5*time.Second, "maximum duration of a subscriber network write")
	flag.Parse()
	if flag.NArg() != 0 || *writeTimeout <= 0 {
		return fmt.Errorf("unexpected arguments or invalid write-timeout")
	}
	logFile, err := os.OpenFile(*logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer logFile.Close()
	logger := slog.New(slog.NewJSONHandler(io.MultiWriter(os.Stderr, logFile), nil))
	tokens, err := httpapi.LoadTokens(*tokensPath)
	if err != nil {
		return fmt.Errorf("load tokens: %w", err)
	}
	b, err := broker.Open(*data)
	if err != nil {
		return fmt.Errorf("open broker: %w", err)
	}
	defer b.Close()
	api := &httpapi.API{Broker: b, Tokens: tokens, Logger: logger, WriteTimeout: *writeTimeout}
	server := &http.Server{Addr: *listen, Handler: api, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	// No global WriteTimeout: subscription responses can live indefinitely.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.ListenAndServe() }()
	logger.Info("listening", "address", *listen, "data", *data)
	select {
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
		// Closing the broker wakes idle streams before waiting for HTTP shutdown.
		if err := b.Close(); err != nil {
			logger.Error("close store", "error", err)
		}
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			_ = server.Close()
			return err
		}
	}
	return nil
}
