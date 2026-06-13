package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

const (
	defaultPort    = 9999
	testDuration   = 15 * time.Second
	chunkSize      = 32 * 1024
	handshakeMagic = "BWTEST1\n"
	resultMarker   = "BWTEST_RESULT:"
)

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	arg := os.Args[1]

	if arg == "serve" {
		runServer(ctx, logger)
	} else if strings.Contains(arg, ":") {
		runClient(ctx, arg, logger)
	} else {
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  bwtest serve              - Start server mode")
	fmt.Println("  bwtest <host>:<port>      - Connect to server and run bandwidth test")
	fmt.Println()
	fmt.Println("Environment variables:")
	fmt.Println("  BWTEST_PORT   - Port to listen on (default: 9999)")
	fmt.Println("  BWTEST_IFACE  - Interface to bind (default: 0.0.0.0)")
}
