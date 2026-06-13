package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

func runClient(ctx context.Context, addr string, logger *slog.Logger) {
	logger.Info("Connecting", slog.String("addr", addr))

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		logger.Error("Failed to connect", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer conn.Close()

	logger.Info("Connected, performing handshake")

	if err := clientHandshake(ctx, conn); err != nil {
		logger.Error("Handshake failed", slog.String("error", err.Error()))
		os.Exit(1)
	}

	logger.Info("Handshake successful, starting bandwidth test", slog.Duration("duration", testDuration))

	// Phase 1: Receive data from server with live graph
	recvGraph := newLiveGraph("Server -> Client (Download)", 60, 10, testDuration)
	var clientRecvBps float64
	var recvBytes int
	var recvTime time.Duration

	recvCb := func(bytes int, elapsed time.Duration, remaining time.Duration, bps float64) {
		recvGraph.addSample(bandwidthSample{time: elapsed, bps: bps, bytes: bytes}, bytes, elapsed, remaining)
		renderLive(recvGraph, nil)
	}

	recvBytes, recvTime, err = recvWithProgress(ctx, conn, testDuration, 100*time.Millisecond, recvCb)
	if err != nil {
		logger.Error("Receive failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	clientRecvBps = float64(recvBytes) * 8 / recvTime.Seconds()

	// Phase 2: Send data to server with live graph
	sendGraph := newLiveGraph("Client -> Server (Upload)", 60, 10, testDuration)
	var clientSendBps float64
	var sentBytes int
	var sendTime time.Duration

	sendCb := func(bytes int, elapsed time.Duration, remaining time.Duration, bps float64) {
		sendGraph.addSample(bandwidthSample{time: elapsed, bps: bps, bytes: bytes}, bytes, elapsed, remaining)
		renderLive(nil, sendGraph)
	}

	sentBytes, sendTime, err = sendWithProgress(ctx, conn, testDuration, 100*time.Millisecond, sendCb)
	if err != nil {
		logger.Error("Send failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	clientSendBps = float64(sentBytes) * 8 / sendTime.Seconds()

	// Read server results
	conn.SetReadDeadline(time.Time{})
	serverSendBps, serverRecvBps, err := readServerResult(ctx, conn)
	if err != nil {
		logger.Error("Failed to read server results", slog.String("error", err.Error()))
	}

	// Display final results
	displayFinalResults(clientSendBps, clientRecvBps, serverSendBps, serverRecvBps, sentBytes, recvBytes, sendTime, recvTime, sendGraph, recvGraph)
}

func renderLive(recvGraph, sendGraph *liveGraph) {
	fmt.Print("\033[2J\033[H")

	if recvGraph != nil {
		fmt.Println(recvGraph.render())
	}
	if sendGraph != nil {
		fmt.Println(sendGraph.render())
	}
}

func clientHandshake(ctx context.Context, conn net.Conn) error {
	conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := conn.Write([]byte(handshakeMagic))
	if err != nil {
		return err
	}

	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	buf := make([]byte, 3)
	n, err := conn.Read(buf)
	if err != nil {
		return err
	}
	if string(buf[:n]) != "OK\n" {
		return fmt.Errorf("invalid handshake response")
	}
	return nil
}

func readServerResult(ctx context.Context, conn net.Conn) (float64, float64, error) {
	buf := make([]byte, 4096)
	totalRead := 0
	data := make([]byte, 0, 8192)

	for {
		select {
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		default:
		}

		conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		n, err := conn.Read(buf)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to read result: %v", err)
		}
		totalRead += n
		data = append(data, buf[:n]...)

		idx := strings.Index(string(data), resultMarker)
		if idx >= 0 {
			resultData := string(data[idx+len(resultMarker):])
			parts := strings.Fields(resultData)
			if len(parts) < 2 {
				return 0, 0, fmt.Errorf("invalid result format: %q", resultData)
			}

			serverSendBps, _ := strconv.ParseFloat(parts[0], 64)
			serverRecvBps, _ := strconv.ParseFloat(parts[1], 64)

			return serverSendBps, serverRecvBps, nil
		}

		if totalRead > 1024*1024 {
			return 0, 0, fmt.Errorf("result marker not found after reading %d bytes", totalRead)
		}
	}
}

func formatBps(bps float64) string {
	if bps >= 1e9 {
		return fmt.Sprintf("%.2f Gbps", bps/1e9)
	} else if bps >= 1e6 {
		return fmt.Sprintf("%.2f Mbps", bps/1e6)
	} else if bps >= 1e3 {
		return fmt.Sprintf("%.2f Kbps", bps/1e3)
	}
	return fmt.Sprintf("%.2f bps", bps)
}

func formatBytes(bytes int) string {
	if bytes >= 1024*1024 {
		return fmt.Sprintf("%.2f MB", float64(bytes)/(1024*1024))
	} else if bytes >= 1024 {
		return fmt.Sprintf("%.2f KB", float64(bytes)/1024)
	}
	return fmt.Sprintf("%d B", bytes)
}

func displayFinalResults(clientSendBps, clientRecvBps, serverSendBps, serverRecvBps float64, sentBytes, recvBytes int, sendTime, recvTime time.Duration, sendGraph, recvGraph *liveGraph) {
	fmt.Print("\033[2J\033[H")

	width := 70
	fmt.Println(strings.Repeat("=", width))
	fmt.Println("                    BANDWIDTH TEST RESULTS")
	fmt.Println(strings.Repeat("=", width))
	fmt.Println()

	if recvGraph != nil {
		fmt.Println(recvGraph.render())
	}
	if sendGraph != nil {
		fmt.Println(sendGraph.render())
	}

	fmt.Println(strings.Repeat("-", width))
	fmt.Printf("  Client -> Server (Upload):   %s (%s in %s)\n", formatBps(clientSendBps), formatBytes(sentBytes), formatDuration(sendTime))
	fmt.Printf("  Server -> Client (Download): %s (%s in %s)\n", formatBps(clientRecvBps), formatBytes(recvBytes), formatDuration(recvTime))

	if serverSendBps > 0 || serverRecvBps > 0 {
		fmt.Println()
		fmt.Println("  Server perspective:")
		fmt.Printf("    Server send:    %s\n", formatBps(serverSendBps))
		fmt.Printf("    Server receive: %s\n", formatBps(serverRecvBps))
	}

	fmt.Println()
	fmt.Println(strings.Repeat("=", width))
}
