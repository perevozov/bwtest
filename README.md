# bwtest

A simple bandwidth measurement tool between two nodes.

## Usage

```bash
# Start server
bwtest serve

# Run client test
bwtest <host>:<port>
```

## Environment Variables

- `BWTEST_PORT` - Port to listen on (default: `9999`)
- `BWTEST_IFACE` - Interface to bind (default: `0.0.0.0`)

## How it works

1. Client connects to server and performs handshake
2. Server sends random data for 15 seconds → client measures download speed with live graph
3. Client sends random data for 15 seconds → server measures upload speed with live graph
4. Server sends its measurements back to client
5. Client displays final results with bandwidth graphs for both directions

## Build

```bash
go build -o bwtest .
```
