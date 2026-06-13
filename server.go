package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"time"
)

func getServerAddr() string {
	iface := os.Getenv("BWTEST_IFACE")
	if iface == "" {
		iface = "0.0.0.0"
	}

	portStr := os.Getenv("BWTEST_PORT")
	if portStr == "" {
		portStr = strconv.Itoa(defaultPort)
	}

	return fmt.Sprintf("%s:%s", iface, portStr)
}

func runServer(ctx context.Context, logger *slog.Logger) {
	addr := getServerAddr()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("Failed to listen", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer ln.Close()

	logger.Info("Listening", slog.String("addr", addr))

	go func() {
		<-ctx.Done()
		logger.Info("Shutting down server")
		ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Error("Accept error", slog.String("error", err.Error()))
			continue
		}

		go handleConnection(conn, logger)
	}
}

func handleConnection(conn net.Conn, logger *slog.Logger) {
	defer conn.Close()
	remoteAddr := conn.RemoteAddr().String()
	logger.Info("Connection received", slog.String("remote", remoteAddr))

	ctx, cancel := context.WithTimeout(context.Background(), testDuration*3)
	defer cancel()

	if err := serverHandshake(ctx, conn); err != nil {
		logger.Error("Handshake failed", slog.String("remote", remoteAddr), slog.String("error", err.Error()))
		return
	}

	logger.Info("Sending data", slog.String("remote", remoteAddr), slog.Duration("duration", testDuration))
	sentBytes, serverSendTime, err := sendForDuration(ctx, conn, testDuration)
	if err != nil {
		logger.Error("Send failed", slog.String("error", err.Error()))
		return
	}
	serverSendBps := float64(sentBytes) * 8 / serverSendTime.Seconds()

	logger.Info("Receiving data", slog.String("remote", remoteAddr), slog.Duration("duration", testDuration))
	recvBytes, serverRecvTime, err := recvForDuration(ctx, conn, testDuration+2*time.Second)
	if err != nil {
		logger.Error("Receive failed", slog.String("error", err.Error()))
		return
	}
	serverRecvBps := float64(recvBytes) * 8 / serverRecvTime.Seconds()

	conn.SetReadDeadline(time.Time{})

	result := fmt.Sprintf("%.2f %.2f %d %d\n", serverSendBps, serverRecvBps, sentBytes, recvBytes)
	conn.Write([]byte(resultMarker))
	conn.Write([]byte(result))

	logger.Info("Test complete", slog.String("remote", remoteAddr))
}

func serverHandshake(ctx context.Context, conn net.Conn) error {
	conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	buf := make([]byte, len(handshakeMagic))
	n, err := conn.Read(buf)
	if err != nil {
		return err
	}
	if string(buf[:n]) != handshakeMagic {
		return fmt.Errorf("invalid handshake")
	}
	_, err = conn.Write([]byte("OK\n"))
	return err
}
