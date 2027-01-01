package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/SiddharthPalod/prefix-spec/internal/pd"
	"github.com/SiddharthPalod/prefix-spec/internal/router"
	"github.com/SiddharthPalod/prefix-spec/internal/worker"
)

// Handler serves OpenAI-compatible chat completion and health endpoints.
type Handler struct {
	router  router.Router
	pool    *worker.Pool
	metrics *metrics.Collector
	client  *http.Client
	pdCoord *pd.Coordinator
}

// SetPDCoordinator enables two-hop disaggregated prefill/decode execution for L4 routes.
func (h *Handler) SetPDCoordinator(coord *pd.Coordinator) {
	h.pdCoord = coord
}

// NewHandler constructs an ingress Handler with injected router, worker pool, and metrics collector.
func NewHandler(r router.Router, pool *worker.Pool, m *metrics.Collector, requestTimeout time.Duration) *Handler {
	return &Handler{
		router:  r,
		pool:    pool,
		metrics: m,
		client: &http.Client{
			Timeout: requestTimeout,
		},
	}
}

type chatRequestMeta struct {
	Stream    bool            `json:"stream"`
	SessionID string          `json:"session_id"`
	User      string          `json:"user"`
	Tools     json.RawMessage `json:"tools"`
	Messages  []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	} `json:"messages"`
}

// RegisterRoutes attaches proxy HTTP endpoints to mux.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/v1/chat/completions", h.handleChatCompletions)
	mux.HandleFunc("/healthz", h.handleHealthz)
}

func (h *Handler) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	healthy := h.pool.HealthyWorkers()
	status := http.StatusOK
	if len(healthy) == 0 {
		status = http.StatusServiceUnavailable
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"status":          map[bool]string{true: "ok", false: "degraded"}[len(healthy) > 0],
		"healthy_workers": len(healthy),
		"workers":         h.pool.Snapshot(),
	})
}

func (h *Handler) handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, 16<<20))
	if err != nil {
		http.Error(w, "failed to read request body", http.StatusBadRequest)
		return
	}

	var meta chatRequestMeta
	_ = json.Unmarshal(rawBody, &meta)

	sessionID := strings.TrimSpace(r.Header.Get("X-Session-ID"))
	if sessionID == "" {
		sessionID = strings.TrimSpace(meta.SessionID)
	}
	if sessionID == "" {
		sessionID = strings.TrimSpace(meta.User)
	}

	promptText := buildPromptPreview(meta)
	decision, err := h.router.Select(r.Context(), sessionID, promptText)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}

	workerURL := decision.TargetWorker
	isDisagg := decision.DecodeWorker != "" && h.pdCoord != nil
	if isDisagg {
		workerURL = decision.DecodeWorker
	}
	h.metrics.IncInflight(workerURL)
	defer h.metrics.DecInflight(workerURL)

	var ttftMs, tpotMs float64
	defer func() {
		h.router.ReportOutcome(sessionID, workerURL, ttftMs, tpotMs, decision.MatchedTokens)
	}()

	forwardBody := rawBody
	if sr, ok := h.router.(router.SpecReporter); ok {
		_ = sr
		forwardBody = injectDraftK(rawBody, decision.DraftK)
	}

	tStart := time.Now()
	var resp *http.Response
	var cleanup func()
	if isDisagg {
		var onPrefillDone func()
		if pr, ok := h.router.(router.PrefillReporter); ok {
			prefillWorker := decision.TargetWorker
			onPrefillDone = func() { pr.ReportPrefillDone(prefillWorker) }
		}
		resp, cleanup, err = h.pdCoord.Execute(
			r.Context(),
			decision.TargetWorker,
			decision.DecodeWorker,
			forwardBody,
			r.Header.Get("Authorization"),
			onPrefillDone,
		)
		defer cleanup()
	} else {
		var upstreamReq *http.Request
		upstreamReq, err = http.NewRequestWithContext(
			r.Context(),
			http.MethodPost,
			workerURL+"/v1/chat/completions",
			bytes.NewReader(forwardBody),
		)
		if err != nil {
			h.metrics.ObserveStream(workerURL, "error", 0, 0, 0)
			http.Error(w, "failed to build upstream request", http.StatusInternalServerError)
			return
		}
		upstreamReq.Header.Set("Content-Type", "application/json")
		if auth := r.Header.Get("Authorization"); auth != "" {
			upstreamReq.Header.Set("Authorization", auth)
		}
		resp, err = h.client.Do(upstreamReq)
	}
	if err != nil {
		status := classifyError(r.Context(), err)
		h.metrics.ObserveStream(workerURL, status, 0, 0, 0)
		http.Error(w, "upstream worker error: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	copyResponseHeaders(w.Header(), resp.Header)

	if resp.StatusCode != http.StatusOK {
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
		h.metrics.ObserveStream(workerURL, "upstream_error", 0, 0, 0)
		return
	}

	isSSE := meta.Stream || strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream")
	if !isSSE {
		w.WriteHeader(resp.StatusCode)
		_, err = io.Copy(w, resp.Body)
		status := "ok"
		if err != nil {
			status = classifyError(r.Context(), err)
		}
		h.metrics.ObserveStream(workerURL, status, time.Since(tStart).Seconds(), 0, 0)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)

	stats, streamErr := StreamSSE(w, resp.Body, tStart)
	status := "ok"
	if streamErr != nil {
		status = classifyError(r.Context(), streamErr)
	}

	ttftSec := stats.TTFT.Seconds()
	tpotSec := stats.TPOT.Seconds()
	ttftMs = ttftSec * 1000
	tpotMs = tpotSec * 1000
	h.metrics.ObserveStream(workerURL, status, ttftSec, tpotSec, stats.OutputTokens)
	if stats.Drafted > 0 {
		if sr, ok := h.router.(router.SpecReporter); ok {
			sr.RecordSpecOutcome(sessionID, stats.Accepted, stats.Drafted)
		}
	}
}

func injectDraftK(rawBody []byte, draftK int) []byte {
	var obj map[string]any
	if err := json.Unmarshal(rawBody, &obj); err != nil || obj == nil {
		return rawBody
	}
	obj["n_draft"] = draftK
	out, err := json.Marshal(obj)
	if err != nil {
		return rawBody
	}
	return out
}

func buildPromptPreview(meta chatRequestMeta) string {
	if len(meta.Messages) == 0 && len(meta.Tools) == 0 {
		return ""
	}
	var sb strings.Builder
	if len(meta.Tools) > 0 {
		sb.WriteString("tools: ")
		sb.Write(bytes.TrimSpace(meta.Tools))
	}
	for _, m := range meta.Messages {
		if sb.Len() > 0 {
			sb.WriteByte('\n')
		}
		sb.WriteString(m.Role)
		sb.WriteString(": ")
		var text string
		if err := json.Unmarshal(m.Content, &text); err == nil {
			sb.WriteString(text)
		} else {
			sb.Write(bytes.TrimSpace(m.Content))
		}
	}
	return sb.String()
}

func copyResponseHeaders(dst, src http.Header) {
	for k, vals := range src {
		switch http.CanonicalHeaderKey(k) {
		case "Connection", "Keep-Alive", "Transfer-Encoding", "Content-Length":
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func classifyError(ctx context.Context, err error) string {
	if ctx.Err() != nil {
		return "cancelled"
	}
	if err != nil {
		return "error"
	}
	return "ok"
}
