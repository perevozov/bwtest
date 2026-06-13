package main

import (
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPort    = 9999
	testDuration   = 15 * time.Second
	chunkSize      = 32 * 1024 // 32 KB chunks
	handshakeMagic = "BWTEST1\n"
	resultMarker   = "BWTEST_RESULT:"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	arg := os.Args[1]

	if arg == "serve" {
		runServer()
	} else if strings.Contains(arg, ":") {
		runClient(arg)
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

func runServer() {
	addr := getServerAddr()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	defer ln.Close()

	fmt.Printf("Listening on %s...\n", addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			log.Printf("Accept error: %v", err)
			continue
		}

		go handleConnection(conn)
	}
}

func handleConnection(conn net.Conn) {
	defer conn.Close()
	remoteAddr := conn.RemoteAddr().String()
	fmt.Printf("Connection from %s\n", remoteAddr)

	// Handshake
	if err := serverHandshake(conn); err != nil {
		log.Printf("Handshake failed with %s: %v", remoteAddr, err)
		return
	}

	// Server sends data to client for testDuration
	fmt.Printf("Sending data to %s for %v...\n", remoteAddr, testDuration)
	sentBytes, serverSendTime, err := sendForDuration(conn, testDuration)
	if err != nil {
		log.Printf("Send failed: %v", err)
		return
	}
	serverSendBps := float64(sentBytes) * 8 / serverSendTime.Seconds()

	// Server receives data from client for testDuration
	fmt.Printf("Receiving data from %s for %v...\n", remoteAddr, testDuration)
	recvBytes, serverRecvTime, err := recvForDuration(conn, testDuration)
	if err != nil {
		log.Printf("Receive failed: %v", err)
		return
	}
	serverRecvBps := float64(recvBytes) * 8 / serverRecvTime.Seconds()

	// Send results back to client
	result := fmt.Sprintf("%.2f %.2f %d %d\n", serverSendBps, serverRecvBps, sentBytes, recvBytes)
	conn.Write([]byte(resultMarker))
	conn.Write([]byte(result))

	fmt.Printf("Test complete with %s\n", remoteAddr)
}

func serverHandshake(conn net.Conn) error {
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
