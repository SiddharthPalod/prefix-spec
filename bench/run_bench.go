package main

import (
	"bufio"
	"bytes"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type traceTurn struct {
	Turn      int       `json:"turn"`
	MaxTokens int       `json:"max_tokens"`
	Messages  []message `json:"messages"`
}

type traceSession struct {
	SessionID string      `json:"session_id"`
	Workload  string      `json:"workload"`
	Turns     []traceTurn `json:"turns"`
}

type turnResult struct {
	SessionID    string
	Workload     string
	Turn         int
	TTFTMs       float64
	TPOTMs       float64
	TotalMs      float64
	OutputTokens int
	Status       string
}

type ssePayload struct {
	Choices []struct {
		Delta struct {
			Content          string `json:"content"`
			ReasoningContent string `json:"reasoning_content"`
		} `json:"delta"`
	} `json:"choices"`
}

func main() {
	proxyURL := flag.String("proxy", "http://127.0.0.1:8000", "Base URL of prefix-spec proxy")
	tracesPath := flag.String("traces", "bench/out/traces.jsonl", "Path to JSONL traces file")
	mode := flag.String("mode", "l1", "Mode label for summary output")
	model := flag.String("model", "local", "Model name passed in OpenAI payload")
	concurrency := flag.Int("concurrency", 20, "Max concurrent agent sessions")
	outCSV := flag.String("out-csv", "bench/out/results_l1.csv", "Path to write per-turn CSV results")
	outMD := flag.String("out-md", "", "Optional path to write Markdown summary table")
	timeout := flag.Duration("timeout", 120*time.Second, "Per-request HTTP timeout")
	flag.Parse()

	sessions, err := loadTraces(*tracesPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load traces from %s: %v\n", *tracesPath, err)
		os.Exit(1)
	}
	if len(sessions) == 0 {
		fmt.Fprintln(os.Stderr, "no sessions found in trace file")
		os.Exit(1)
	}

	client := &http.Client{Timeout: *timeout}
	baseURL := strings.TrimRight(*proxyURL, "/")

	sem := make(chan struct{}, max(1, *concurrency))
	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]turnResult, 0, len(sessions)*5)

	benchStart := time.Now()
	for _, sess := range sessions {
		wg.Add(1)
		go func(s traceSession) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			for _, turn := range s.Turns {
				res := executeTurn(client, baseURL, *model, s.SessionID, s.Workload, turn)
				mu.Lock()
				results = append(results, res)
				mu.Unlock()
			}
		}(sess)
	}
	wg.Wait()
	wallTime := time.Since(benchStart)

	if err := writeCSV(*outCSV, results); err != nil {
		fmt.Fprintf(os.Stderr, "failed to write CSV: %v\n", err)
		os.Exit(1)
	}

	summary := formatSummary(*mode, results, wallTime)
	fmt.Println(summary)
	if *outMD != "" {
		if err := os.MkdirAll(filepath.Dir(*outMD), 0o755); err == nil {
			_ = os.WriteFile(*outMD, []byte(summary+"\n"), 0o644)
		}
	}
}

func loadTraces(path string) ([]traceSession, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var sessions []traceSession
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 64*1024), 16*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var s traceSession
		if err := json.Unmarshal([]byte(line), &s); err != nil {
			return nil, err
		}
		sessions = append(sessions, s)
	}
	return sessions, scanner.Err()
}

func executeTurn(client *http.Client, baseURL, model, sessionID, workload string, turn traceTurn) turnResult {
	res := turnResult{
		SessionID: sessionID,
		Workload:  workload,
		Turn:      turn.Turn,
		Status:    "ok",
	}

	bodyBytes, err := json.Marshal(map[string]any{
		"model":      model,
		"stream":     true,
		"max_tokens": turn.MaxTokens,
		"session_id": sessionID,
		"messages":   turn.Messages,
	})
	if err != nil {
		res.Status = "marshal_error"
		return res
	}

	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/chat/completions", bytes.NewReader(bodyBytes))
	if err != nil {
		res.Status = "request_error"
		return res
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Session-ID", sessionID)

	tStart := time.Now()
	resp, err := client.Do(req)
	if err != nil {
		res.Status = "http_error"
		res.TotalMs = float64(time.Since(tStart).Milliseconds())
		return res
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		res.Status = fmt.Sprintf("http_%d", resp.StatusCode)
		res.TotalMs = float64(time.Since(tStart).Milliseconds())
		return res
	}

	reader := bufio.NewReaderSize(resp.Body, 32*1024)
	var tFirst, tLast time.Time
	hasFirst := false

	for {
		line, rerr := reader.ReadBytes('\n')
		if len(line) > 0 {
			now := time.Now()
			trimmed := bytes.TrimSpace(line)
			if bytes.HasPrefix(trimmed, []byte("data:")) {
				payload := strings.TrimSpace(string(trimmed[len("data:"):]))
				if payload != "[DONE]" && hasDelta(payload) {
					res.OutputTokens++
					if !hasFirst {
						tFirst = now
						hasFirst = true
					}
					tLast = now
				}
			}
		}
		if rerr != nil {
			if rerr != io.EOF {
				res.Status = "stream_error"
			}
			break
		}
	}

	res.TotalMs = float64(time.Since(tStart).Microseconds()) / 1000.0
	if hasFirst {
		res.TTFTMs = float64(tFirst.Sub(tStart).Microseconds()) / 1000.0
		if res.OutputTokens > 1 {
			res.TPOTMs = float64(tLast.Sub(tFirst).Microseconds()) / 1000.0 / float64(res.OutputTokens-1)
		}
	}
	return res
}

func hasDelta(payload string) bool {
	if !strings.HasPrefix(payload, "{") {
		return false
	}
	var p ssePayload
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		return false
	}
	for _, c := range p.Choices {
		if c.Delta.Content != "" || c.Delta.ReasoningContent != "" {
			return true
		}
	}
	return false
}

func writeCSV(path string, results []turnResult) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	w := csv.NewWriter(f)
	defer w.Flush()

	_ = w.Write([]string{"session_id", "turn", "ttft_ms", "tpot_ms", "total_ms", "output_tokens", "status", "workload"})
	for _, r := range results {
		_ = w.Write([]string{
			r.SessionID,
			strconv.Itoa(r.Turn),
			fmt.Sprintf("%.2f", r.TTFTMs),
			fmt.Sprintf("%.2f", r.TPOTMs),
			fmt.Sprintf("%.2f", r.TotalMs),
			strconv.Itoa(r.OutputTokens),
			r.Status,
			r.Workload,
		})
	}
	return w.Error()
}

func formatSummary(mode string, results []turnResult, wall time.Duration) string {
	var sb strings.Builder
	sb.WriteString("| Mode | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p99 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | p99 TPOT (ms) | Throughput (tok/s) | Wall (s) |\n")
	sb.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
	sb.WriteString(formatSummaryRow(mode, results, wall))

	byWorkload := make(map[string][]turnResult)
	var workloadNames []string
	for _, r := range results {
		if r.Workload == "" {
			continue
		}
		if _, ok := byWorkload[r.Workload]; !ok {
			workloadNames = append(workloadNames, r.Workload)
		}
		byWorkload[r.Workload] = append(byWorkload[r.Workload], r)
	}
	if len(workloadNames) > 1 {
		sort.Strings(workloadNames)
		sb.WriteString("\n\n| Workload | Requests (OK/Err) | p50 TTFT (ms) | p95 TTFT (ms) | p99 TTFT (ms) | p50 TPOT (ms) | p95 TPOT (ms) | p99 TPOT (ms) | Throughput (tok/s) | Wall (s) |\n")
		sb.WriteString("| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n")
		for _, wl := range workloadNames {
			sb.WriteString(formatSummaryRow(mode+"/"+wl, byWorkload[wl], wall))
			sb.WriteByte('\n')
		}
	}
	return strings.TrimRight(sb.String(), "\n")
}

func formatSummaryRow(label string, results []turnResult, wall time.Duration) string {
	var ttfts, tpots []float64
	var okCount, errCount, totalTokens int

	for _, r := range results {
		if r.Status == "ok" {
			okCount++
			if r.TTFTMs > 0 {
				ttfts = append(ttfts, r.TTFTMs)
			}
			if r.TPOTMs > 0 {
				tpots = append(tpots, r.TPOTMs)
			}
			totalTokens += r.OutputTokens
		} else {
			errCount++
		}
	}

	tokPerSec := 0.0
	if wall.Seconds() > 0 {
		tokPerSec = float64(totalTokens) / wall.Seconds()
	}

	return fmt.Sprintf(
		"| %s | %d / %d | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f |",
		label, okCount, errCount,
		percentile(ttfts, 50), percentile(ttfts, 95), percentile(ttfts, 99),
		percentile(tpots, 50), percentile(tpots, 95), percentile(tpots, 99),
		tokPerSec, wall.Seconds(),
	)
}

func percentile(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	rank := (p / 100.0) * float64(len(cp)-1)
	lo := int(math.Floor(rank))
	hi := int(math.Ceil(rank))
	if lo == hi {
		return cp[lo]
	}
	frac := rank - float64(lo)
	return cp[lo]*(1-frac) + cp[hi]*frac
}
