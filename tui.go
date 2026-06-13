package main

import (
	"fmt"
	"strings"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/charmbracelet/lipgloss"
)

type phase int

const (
	phaseDownload phase = iota
	phaseUpload
	phaseComplete
)

type tuiModel struct {
	phase    phase
	title    string
	samples  []bandwidthSample
	maxBps   float64
	bytes    int
	elapsed  time.Duration
	remaining time.Duration
	duration time.Duration
	width    int
	height   int
	quitting bool
	aborted  bool

	clientSendBps float64
	clientRecvBps float64
	serverSendBps float64
	serverRecvBps float64
	sentBytes     int
	recvBytes     int
	sendTime      time.Duration
	recvTime      time.Duration
}

type progressMsg ProgressSample
type phaseCompleteMsg struct {
	bytes     int
	elapsed   time.Duration
	avgBps    float64
	isUpload  bool
}
type testCompleteMsg struct {
	serverSendBps float64
	serverRecvBps float64
}
type abortMsg struct{}

func newTUIModel(width int, height int, duration time.Duration) tuiModel {
	return tuiModel{
		phase:    phaseDownload,
		title:    "Server -> Client (Download)",
		width:    width,
		height:   height,
		duration: duration,
	}
}

func (m tuiModel) Init() tea.Cmd {
	return nil
}

func (m tuiModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyPressMsg:
		switch msg.String() {
		case "q", "ctrl+c":
			m.quitting = true
			m.aborted = true
			return m, tea.Quit
		}

	case progressMsg:
		m.samples = append(m.samples, bandwidthSample{
			time:  msg.Elapsed,
			bps:   msg.Bps,
			bytes: msg.Bytes,
		})
		m.bytes = msg.Bytes
		m.elapsed = msg.Elapsed
		m.remaining = msg.Remaining
		if msg.Bps > m.maxBps {
			m.maxBps = msg.Bps
		}
		return m, nil

	case phaseCompleteMsg:
		if msg.isUpload {
			m.clientSendBps = msg.avgBps
			m.sentBytes = msg.bytes
			m.sendTime = msg.elapsed
		} else {
			m.clientRecvBps = msg.avgBps
			m.recvBytes = msg.bytes
			m.recvTime = msg.elapsed
		}

		if !msg.isUpload {
			m.phase = phaseUpload
			m.title = "Client -> Server (Upload)"
			m.samples = nil
			m.maxBps = 0
			m.bytes = 0
			m.elapsed = 0
			m.remaining = m.duration
		} else {
			m.phase = phaseComplete
		}
		return m, nil

	case testCompleteMsg:
		m.serverSendBps = msg.serverSendBps
		m.serverRecvBps = msg.serverRecvBps
		m.phase = phaseComplete
		m.quitting = true
		return m, tea.Quit

	case abortMsg:
		m.quitting = true
		m.aborted = true
		return m, tea.Quit
	}

	return m, nil
}

func (m tuiModel) View() tea.View {
	if m.quitting {
		return tea.NewView("")
	}

	var sb strings.Builder

	titleStyle := lipgloss.NewStyle().Bold(true)
	sb.WriteString(titleStyle.Render(fmt.Sprintf("  %s", m.title)))
	sb.WriteString("\n\n")

	if len(m.samples) == 0 {
		sb.WriteString("  Waiting for data... (press q to abort)\n")
		return tea.NewView(sb.String())
	}

	progress := 0.0
	if m.duration > 0 {
		progress = float64(m.elapsed) / float64(m.duration)
		if progress > 1.0 {
			progress = 1.0
		}
	}

	barWidth := m.width
	filled := int(progress * float64(barWidth))
	if filled > barWidth {
		filled = barWidth
	}

	progressBar := strings.Repeat("█", filled) + strings.Repeat("░", barWidth-filled)
	sb.WriteString(fmt.Sprintf("  [%s] %s left\n\n", progressBar, formatDuration(m.remaining)))

	sb.WriteString(renderSparkline(m.samples, m.width, m.height, m.maxBps))

	if len(m.samples) > 0 {
		lastSample := m.samples[len(m.samples)-1]
		sb.WriteString("\n")
		sb.WriteString(fmt.Sprintf("  %s | %s transferred | %s elapsed",
			formatBps(lastSample.bps), formatBytes(lastSample.bytes), formatDuration(m.elapsed)))
	}

	sb.WriteString("\n\n  Press q to abort")

	return tea.NewView(sb.String())
}

func renderSparkline(samples []bandwidthSample, width, height int, maxBps float64) string {
	if len(samples) == 0 {
		return ""
	}

	graphWidth := min(len(samples), width)
	startIdx := max(len(samples)-graphWidth, 0)

	if maxBps == 0 {
		maxBps = 1
	}

	var sb strings.Builder
	for row := height - 1; row >= 0; row-- {
		threshold := float64(row+1) / float64(height) * maxBps
		sb.WriteString("  ")
		for col := range graphWidth {
			sample := samples[startIdx+col]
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
	return sb.String()
}
