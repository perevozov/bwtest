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

	tea "charm.land/bubbletea/v2"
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

	model := newTUIModel(60, 10, testDuration)
	p := tea.NewProgram(model)

	var clientRecvBps, clientSendBps float64
	var recvBytes, sentBytes int
	var recvTime, sendTime time.Duration

	recvCh := make(chan ProgressSample, 32)
	go func() {
		for sample := range recvCh {
			p.Send(progressMsg(sample))
		}
	}()

	sendCh := make(chan ProgressSample, 32)
	go func() {
		for sample := range sendCh {
			p.Send(progressMsg(sample))
		}
	}()

	go func() {
		if _, err := p.Run(); err != nil {
			logger.Error("TUI error", slog.String("error", err.Error()))
		}
	}()

	recvBytes, recvTime, err = recvWithProgress(ctx, conn, testDuration, 100*time.Millisecond, recvCh)
	close(recvCh)
	if err != nil {
		p.Send(abortMsg{})
		logger.Error("Receive failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	clientRecvBps = float64(recvBytes) * 8 / recvTime.Seconds()

	conn.SetReadDeadline(time.Time{})
	conn.SetWriteDeadline(time.Time{})

	p.Send(phaseCompleteMsg{
		bytes:    recvBytes,
		elapsed:  recvTime,
		avgBps:   clientRecvBps,
		isUpload: false,
	})

	sentBytes, sendTime, err = sendWithProgress(ctx, conn, testDuration, 100*time.Millisecond, sendCh)
	close(sendCh)
	if err != nil {
		p.Send(abortMsg{})
		logger.Error("Send failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	clientSendBps = float64(sentBytes) * 8 / sendTime.Seconds()

	p.Send(phaseCompleteMsg{
		bytes:    sentBytes,
		elapsed:  sendTime,
		avgBps:   clientSendBps,
		isUpload: true,
	})

	conn.SetReadDeadline(time.Time{})
	conn.SetWriteDeadline(time.Time{})

	serverSendBps, serverRecvBps, err := readServerResult(ctx, conn)
	if err != nil {
		logger.Error("Failed to read server results", slog.String("error", err.Error()))
	}

	p.Send(testCompleteMsg{
		serverSendBps: serverSendBps,
		serverRecvBps: serverRecvBps,
	})

	displayFinalResults(clientSendBps, clientRecvBps, serverSendBps, serverRecvBps,
		sentBytes, recvBytes, sendTime, recvTime)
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

		if totalRead > 64*1024*1024 {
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

func displayFinalResults(clientSendBps, clientRecvBps, serverSendBps, serverRecvBps float64,
	sentBytes, recvBytes int, sendTime, recvTime time.Duration) {
	width := 70
	fmt.Println(strings.Repeat("=", width))
	fmt.Println("                    BANDWIDTH TEST RESULTS")
	fmt.Println(strings.Repeat("=", width))
	fmt.Println()

	fmt.Printf("  Client -> Server (Upload):   %s (%s in %s)\n",
		formatBps(clientSendBps), formatBytes(sentBytes), formatDuration(sendTime))
	fmt.Printf("  Server -> Client (Download): %s (%s in %s)\n",
		formatBps(clientRecvBps), formatBytes(recvBytes), formatDuration(recvTime))

	if serverSendBps > 0 || serverRecvBps > 0 {
		fmt.Println()
		fmt.Println("  Server perspective:")
		fmt.Printf("    Server send:    %s\n", formatBps(serverSendBps))
		fmt.Printf("    Server receive: %s\n", formatBps(serverRecvBps))
	}

	fmt.Println()
	fmt.Println(strings.Repeat("=", width))
}
