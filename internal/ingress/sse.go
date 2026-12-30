package ingress

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
)

// StreamStats holds timing and token-count observations from a single SSE stream.
type StreamStats struct {
	TTFT         time.Duration
	TPOT         time.Duration
	TotalLatency time.Duration
	OutputTokens int
	SawDone      bool
	Drafted      int
	Accepted     int
}

type sseChunk struct {
	Choices []struct {
		Delta struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
		} `json:"delta"`
	} `json:"choices"`
	Timings struct {
		DraftN         int `json:"draft_n"`
		DraftNAccepted int `json:"draft_n_accepted"`
	} `json:"timings"`
}

// StreamSSE forwards an upstream SSE response body to w line-by-line without buffering,
// flushing each line immediately and recording TTFT/TPOT on non-empty token deltas.
func StreamSSE(w http.ResponseWriter, body io.Reader, tStart time.Time) (StreamStats, error) {
	var stats StreamStats
	reader := bufio.NewReaderSize(body, 32*1024)
	flusher, canFlush := w.(http.Flusher)

	var tFirst time.Time
	var tLast time.Time
	hasFirst := false

	for {
		line, err := reader.ReadBytes('\n')
		if len(line) > 0 {
			now := time.Now()
			if _, werr := w.Write(line); werr != nil {
				stats.TotalLatency = now.Sub(tStart)
				finalizeTimings(&stats, tStart, tFirst, tLast, hasFirst)
				return stats, werr
			}
			if canFlush {
				flusher.Flush()
			}

			trimmed := bytes.TrimSpace(line)
			if bytes.HasPrefix(trimmed, []byte("data:")) {
				payload := strings.TrimSpace(string(trimmed[len("data:"):]))
				if payload == "[DONE]" {
					stats.SawDone = true
				} else {
					hasTok, drafted, accepted := parseSSEPayload(payload)
					if drafted > 0 {
						stats.Drafted = drafted
						stats.Accepted = accepted
					}
					if hasTok {
						stats.OutputTokens++
						if !hasFirst {
							tFirst = now
							hasFirst = true
						}
						tLast = now
					}
				}
			}
		}

		if err != nil {
			now := time.Now()
			stats.TotalLatency = now.Sub(tStart)
			finalizeTimings(&stats, tStart, tFirst, tLast, hasFirst)
			if errors.Is(err, io.EOF) {
				return stats, nil
			}
			return stats, err
		}
	}
}

func finalizeTimings(stats *StreamStats, tStart, tFirst, tLast time.Time, hasFirst bool) {
	if !hasFirst {
		return
	}
	stats.TTFT = tFirst.Sub(tStart)
	if stats.OutputTokens > 1 {
		stats.TPOT = tLast.Sub(tFirst) / time.Duration(stats.OutputTokens-1)
	} else {
		stats.TPOT = tLast.Sub(tFirst)
	}
}

func parseSSEPayload(payload string) (hasToken bool, drafted, accepted int) {
	if payload == "" || !strings.HasPrefix(payload, "{") {
		return false, 0, 0
	}
	var chunk sseChunk
	if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
		return false, 0, 0
	}
	for _, ch := range chunk.Choices {
		if ch.Delta.Content != "" || ch.Delta.ReasoningContent != "" {
			hasToken = true
			break
		}
	}
	return hasToken, chunk.Timings.DraftN, chunk.Timings.DraftNAccepted
}
