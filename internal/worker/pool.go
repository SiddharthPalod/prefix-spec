package worker

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"time"
)

// State represents the current health and slot utilization of a single backend worker.
type State struct {
	URL         string    `json:"url"`
	Healthy     bool      `json:"healthy"`
	LastChecked time.Time `json:"last_checked,omitempty"`
	ActiveSlots int       `json:"active_slots"`
	TotalSlots  int       `json:"total_slots"`
}

// Pool tracks backend worker URLs and periodically probes their health endpoints.
type Pool struct {
	mu         sync.RWMutex
	order      []string
	states     map[string]*State
	healthPath string
	client     *http.Client
}

// NewPool initializes a Pool with all configured worker URLs marked healthy until probed.
func NewPool(urls []string, healthTimeout time.Duration) *Pool {
	if healthTimeout <= 0 {
		healthTimeout = 2 * time.Second
	}
	order := make([]string, 0, len(urls))
	states := make(map[string]*State, len(urls))
	for _, u := range urls {
		if _, exists := states[u]; exists {
			continue
		}
		order = append(order, u)
		states[u] = &State{
			URL:     u,
			Healthy: true,
		}
	}
	return &Pool{
		order:      order,
		states:     states,
		healthPath: "/health",
		client:     &http.Client{Timeout: healthTimeout},
	}
}

// SetHealthPath overrides the path probed on each worker (e.g. "/health" for llama-server, "/" for Ollama).
func (p *Pool) SetHealthPath(path string) {
	if path == "" {
		path = "/health"
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	p.mu.Lock()
	p.healthPath = path
	p.mu.Unlock()
}

// HealthyWorkers returns a snapshot of healthy worker URLs in deterministic order.
func (p *Pool) HealthyWorkers() []string {
	p.mu.RLock()
	defer p.mu.RUnlock()

	out := make([]string, 0, len(p.order))
	for _, u := range p.order {
		if p.states[u].Healthy {
			out = append(out, u)
		}
	}
	return out
}

// Snapshot returns a copy of all worker states.
func (p *Pool) Snapshot() []State {
	p.mu.RLock()
	defer p.mu.RUnlock()

	out := make([]State, 0, len(p.order))
	for _, u := range p.order {
		out = append(out, *p.states[u])
	}
	return out
}

// SetSlotStats updates observed slot counts for a worker.
func (p *Pool) SetSlotStats(url string, active, total int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if st, ok := p.states[url]; ok {
		st.ActiveSlots = active
		st.TotalSlots = total
	}
}

// CheckOnce probes /health on every worker concurrently.
func (p *Pool) CheckOnce(ctx context.Context) {
	p.mu.RLock()
	urls := make([]string, len(p.order))
	copy(urls, p.order)
	p.mu.RUnlock()

	var wg sync.WaitGroup
	for _, u := range urls {
		wg.Add(1)
		go func(workerURL string) {
			defer wg.Done()
			healthy := p.probeHealth(ctx, workerURL)
			p.mu.Lock()
			if st, ok := p.states[workerURL]; ok {
				st.Healthy = healthy
				st.LastChecked = time.Now()
			}
			p.mu.Unlock()
		}(u)
	}
	wg.Wait()
}

// StartHealthLoop runs CheckOnce immediately and then on every interval tick until ctx is cancelled.
func (p *Pool) StartHealthLoop(ctx context.Context, interval time.Duration) {
	p.CheckOnce(ctx)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			p.CheckOnce(ctx)
		}
	}
}

func (p *Pool) probeHealth(ctx context.Context, workerURL string) bool {
	p.mu.RLock()
	path := p.healthPath
	p.mu.RUnlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, workerURL+path, nil)
	if err != nil {
		return false
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}
