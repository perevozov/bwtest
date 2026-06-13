package main

import (
	"context"
	"crypto/rand"
	"io"
	"net"
	"time"
)

func sendData(ctx context.Context, conn io.Writer, size int) (int, time.Duration, error) {
	data := make([]byte, chunkSize)
	_, err := rand.Read(data)
	if err != nil {
		return 0, 0, err
	}

	start := time.Now()
	sent := 0

	for sent < size {
		select {
		case <-ctx.Done():
			return sent, time.Since(start), ctx.Err()
		default:
		}

		toSend := chunkSize
		if sent+toSend > size {
			toSend = size - sent
		}

		n, err := conn.Write(data[:toSend])
		if err != nil {
			return sent, time.Since(start), err
		}
		sent += n
	}

	return sent, time.Since(start), nil
}

func recvData(ctx context.Context, conn io.Reader, size int) (int, time.Duration, error) {
	buf := make([]byte, chunkSize)
	start := time.Now()
	recv := 0

	for recv < size {
		select {
		case <-ctx.Done():
			return recv, time.Since(start), ctx.Err()
		default:
		}

		toRead := chunkSize
		if recv+toRead > size {
			toRead = size - recv
		}

		n, err := conn.Read(buf[:toRead])
		if err != nil && err != io.EOF {
			return recv, time.Since(start), err
		}
		if n == 0 {
			break
		}
		recv += n
	}

	return recv, time.Since(start), nil
}

func sendForDuration(ctx context.Context, conn io.Writer, duration time.Duration) (int, time.Duration, error) {
	data := make([]byte, chunkSize)
	_, err := rand.Read(data)
	if err != nil {
		return 0, 0, err
	}

	start := time.Now()
	deadline := start.Add(duration)
	sent := 0

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return sent, time.Since(start), ctx.Err()
		default:
		}

		n, err := conn.Write(data)
		if err != nil {
			return sent, time.Since(start), err
		}
		sent += n
	}

	return sent, time.Since(start), nil
}

func recvForDuration(ctx context.Context, conn net.Conn, duration time.Duration) (int, time.Duration, error) {
	buf := make([]byte, chunkSize)
	start := time.Now()
	deadline := start.Add(duration)
	recv := 0

	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return recv, time.Since(start), ctx.Err()
		default:
		}

		conn.SetReadDeadline(deadline)
		n, err := conn.Read(buf)
		if err != nil {
			if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
				break
			}
			if n == 0 {
				break
			}
		}
		recv += n
	}

	return recv, time.Since(start), nil
}
