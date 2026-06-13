package main

import (
	"crypto/rand"
	"fmt"
	"io"
	"math"
	"strings"
	"time"
)

type ProgressCallback func(bytes int, elapsed time.Duration, remaining time.Duration, bps float64)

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

func sendWithProgress(conn writerWithWrite, duration time.Duration, interval time.Duration, cb ProgressCallback) (int, time.Duration, error) {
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
		n, err := conn.Write(data)
		if err != nil {
			return sent, time.Since(start), err
		}
		sent += n

		now := time.Now()
		if now.Sub(lastReport) >= interval && cb != nil {
			elapsed := now.Sub(start)
			remaining := deadline.Sub(now)
			if remaining < 0 {
				remaining = 0
			}
			bps := float64(sent) * 8 / elapsed.Seconds()
			cb(sent, elapsed, remaining, bps)
			lastReport = now
		}
	}

	if cb != nil {
		elapsed := time.Since(start)
		cb(sent, elapsed, 0, float64(sent)*8/elapsed.Seconds())
	}

	return sent, time.Since(start), nil
}

func recvWithProgress(conn readerWithRead, duration time.Duration, interval time.Duration, cb ProgressCallback) (int, time.Duration, error) {
	buf := make([]byte, chunkSize)
	start := time.Now()
	deadline := start.Add(duration)
	recv := 0
	lastReport := start

	for time.Now().Before(deadline) {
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
		if now.Sub(lastReport) >= interval && cb != nil {
			elapsed := now.Sub(start)
			remaining := deadline.Sub(now)
			if remaining < 0 {
				remaining = 0
			}
			bps := float64(recv) * 8 / elapsed.Seconds()
			cb(recv, elapsed, remaining, bps)
			lastReport = now
		}
	}

	if cb != nil {
		elapsed := time.Since(start)
		cb(recv, elapsed, 0, float64(recv)*8/elapsed.Seconds())
	}

	return recv, time.Since(start), nil
}

type bandwidthSample struct {
	time  time.Duration
	bps   float64
	bytes int
}

type liveGraph struct {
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

func newLiveGraph(title string, width, height int, duration time.Duration) *liveGraph {
	return &liveGraph{
		width:    width,
		height:   height,
		title:    title,
		duration: duration,
	}
}

func (g *liveGraph) addSample(s bandwidthSample, bytes int, elapsed, remaining time.Duration) {
	g.samples = append(g.samples, s)
	g.bytes = bytes
	g.elapsed = elapsed
	g.remaining = remaining
	if s.bps > g.maxBps {
		g.maxBps = s.bps
	}
}

func (g *liveGraph) render() string {
	var sb strings.Builder

	sb.WriteString(fmt.Sprintf("  %s\n", g.title))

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
	filled := int(progress * float64(barWidth))
	if filled > barWidth {
		filled = barWidth
	}
	progressBar := strings.Repeat("█", filled) + strings.Repeat("░", barWidth-filled)
	remainingStr := formatDuration(g.remaining)
	sb.WriteString(fmt.Sprintf("  [%s] %s left\n", progressBar, remainingStr))
	sb.WriteString("\n")

	maxBps := g.maxBps
	if maxBps == 0 {
		maxBps = 1
	}

	graphWidth := g.width
	if len(g.samples) < graphWidth {
		graphWidth = len(g.samples)
	}

	startIdx := len(g.samples) - graphWidth
	if startIdx < 0 {
		startIdx = 0
	}

	for row := g.height - 1; row >= 0; row-- {
		threshold := float64(row+1) / float64(g.height) * maxBps

		sb.WriteString("  ")
		for col := 0; col < graphWidth; col++ {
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
	sb.WriteString(fmt.Sprintf("  %s | %s transferred | %s elapsed\n", formatBps(lastSample.bps), formatBytes(lastSample.bytes), formatDuration(g.elapsed)))

	return sb.String()
}

func movingAverage(samples []bandwidthSample, window int) float64 {
	if len(samples) == 0 {
		return 0
	}

	start := len(samples) - window
	if start < 0 {
		start = 0
	}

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
