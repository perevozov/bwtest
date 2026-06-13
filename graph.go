package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"time"
)

type ProgressSample struct {
	Bytes     int
	Elapsed   time.Duration
	Remaining time.Duration
	Bps       float64
}

type writerWithWrite interface {
	Write([]byte) (int, error)
}

type readerWithRead interface {
	Read([]byte) (int, error)
	SetReadDeadline(t time.Time) error
}

func randRead(data []byte) (int, error) {
	return rand.Read(data)
}

func ioEOF() error {
	return io.EOF
}

func sendWithProgress(ctx context.Context, conn writerWithWrite, duration time.Duration, interval time.Duration, ch chan<- ProgressSample) (int, time.Duration, error) {
	data := make([]byte, chunkSize)
	_, err := randRead(data)
	if err != nil {
		return 0, 0, err
	}

	start := time.Now()
	deadline := start.Add(duration)
	sent := 0
	lastReport := start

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

		now := time.Now()
		if now.Sub(lastReport) >= interval && ch != nil {
			elapsed := now.Sub(start)
			remaining := max(deadline.Sub(now), 0)
			bps := float64(sent) * 8 / elapsed.Seconds()
			ch <- ProgressSample{Bytes: sent, Elapsed: elapsed, Remaining: remaining, Bps: bps}
			lastReport = now
		}
	}

	if ch != nil {
		elapsed := time.Since(start)
		ch <- ProgressSample{Bytes: sent, Elapsed: elapsed, Remaining: 0, Bps: float64(sent) * 8 / elapsed.Seconds()}
	}

	return sent, time.Since(start), nil
}

func recvWithProgress(ctx context.Context, conn readerWithRead, duration time.Duration, interval time.Duration, ch chan<- ProgressSample) (int, time.Duration, error) {
	buf := make([]byte, chunkSize)
	start := time.Now()
	deadline := start.Add(duration)
	recv := 0
	lastReport := start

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

		now := time.Now()
		if now.Sub(lastReport) >= interval && ch != nil {
			elapsed := now.Sub(start)
			remaining := max(deadline.Sub(now), 0)
			bps := float64(recv) * 8 / elapsed.Seconds()
			ch <- ProgressSample{Bytes: recv, Elapsed: elapsed, Remaining: remaining, Bps: bps}
			lastReport = now
		}
	}

	if ch != nil {
		elapsed := time.Since(start)
		ch <- ProgressSample{Bytes: recv, Elapsed: elapsed, Remaining: 0, Bps: float64(recv) * 8 / elapsed.Seconds()}
	}

	return recv, time.Since(start), nil
}

type bandwidthSample struct {
	time  time.Duration
	bps   float64
	bytes int
}

type liveGraph struct {
	mu        sync.RWMutex
	samples   []bandwidthSample
	maxBps    float64
	width     int
	height    int
	title     string
	bytes     int
	elapsed   time.Duration
	remaining time.Duration
	duration  time.Duration
}

func newLiveGraph(ctx context.Context, title string, width, height int, duration time.Duration, ch <-chan ProgressSample) *liveGraph {
	g := &liveGraph{
		width:    width,
		height:   height,
		title:    title,
		duration: duration,
	}
	go g.processSamples(ctx, ch)
	return g
}

func (g *liveGraph) processSamples(ctx context.Context, ch <-chan ProgressSample) {
	for {
		select {
		case <-ctx.Done():
			return
		case sample, ok := <-ch:
			if !ok {
				return
			}
			g.mu.Lock()
			g.samples = append(g.samples, bandwidthSample{time: sample.Elapsed, bps: sample.Bps, bytes: sample.Bytes})
			g.bytes = sample.Bytes
			g.elapsed = sample.Elapsed
			g.remaining = sample.Remaining
			if sample.Bps > g.maxBps {
				g.maxBps = sample.Bps
			}
			g.mu.Unlock()
			fmt.Print("\033[2J\033[H")
			fmt.Print(g.render())
		}
	}
}

func (g *liveGraph) render() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var sb strings.Builder

	fmt.Fprintf(&sb, "  %s\n", g.title)

	if len(g.samples) == 0 {
		sb.WriteString("  Waiting for data...\n")
		return sb.String()
	}

	// Progress bar based on time
	progress := 0.0
	if g.duration > 0 {
		progress = float64(g.elapsed) / float64(g.duration)
		if progress > 1.0 {
			progress = 1.0
		}
	}
	barWidth := g.width
	filled := min(int(progress*float64(barWidth)), barWidth)
	progressBar := strings.Repeat("█", filled) + strings.Repeat("░", barWidth-filled)
	remainingStr := formatDuration(g.remaining)
	fmt.Fprintf(&sb, "  [%s] %s left\n", progressBar, remainingStr)
	sb.WriteString("\n")

	maxBps := g.maxBps
	if maxBps == 0 {
		maxBps = 1
	}

	graphWidth := min(len(g.samples), g.width)

	startIdx := max(len(g.samples)-graphWidth, 0)

	for row := g.height - 1; row >= 0; row-- {
		threshold := float64(row+1) / float64(g.height) * maxBps

		sb.WriteString("  ")
		for col := range graphWidth {
			sample := g.samples[startIdx+col]
			if sample.bps >= threshold {
				sb.WriteString("█")
			} else {
				sb.WriteString(" ")
			}
		}
		sb.WriteString("\n")
	}

	sb.WriteString("  ")
	sb.WriteString(strings.Repeat("-", graphWidth))
	sb.WriteString("\n")

	lastSample := g.samples[len(g.samples)-1]
	fmt.Fprintf(&sb, "  %s | %s transferred | %s elapsed\n", formatBps(lastSample.bps), formatBytes(lastSample.bytes), formatDuration(g.elapsed))

	return sb.String()
}

func movingAverage(samples []bandwidthSample, window int) float64 {
	if len(samples) == 0 {
		return 0
	}

	start := max(len(samples)-window, 0)

	var sum float64
	var count int
	for i := start; i < len(samples); i++ {
		sum += samples[i].bps
		count++
	}

	if count == 0 {
		return 0
	}
	return sum / float64(count)
}

func smoothBps(samples []bandwidthSample) float64 {
	if len(samples) == 0 {
		return 0
	}
	return movingAverage(samples, 5)
}

func formatDuration(d time.Duration) string {
	if d < time.Second {
		return fmt.Sprintf("%.0fms", float64(d.Milliseconds()))
	}
	return fmt.Sprintf("%.1fs", d.Seconds())
}

func clamp(val, min, max float64) float64 {
	if val < min {
		return min
	}
	if val > max {
		return max
	}
	return val
}

func roundBps(bps float64) float64 {
	if bps >= 1e9 {
		return math.Round(bps/1e8) * 1e8
	}
	if bps >= 1e6 {
		return math.Round(bps/1e5) * 1e5
	}
	if bps >= 1e3 {
		return math.Round(bps/1e2) * 1e2
	}
	return math.Round(bps)
}
