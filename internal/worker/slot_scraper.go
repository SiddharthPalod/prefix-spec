package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"
)

type slotInfo struct {
	ID           int  `json:"id"`
	IsProcessing bool `json:"is_processing"`
	State        int  `json:"state"`
}

// SlotScraper periodically polls /slots on each worker to track active decode slots.
type SlotScraper struct {
	pool   *Pool
	client *http.Client
}

// NewSlotScraper creates a SlotScraper updating pool.
func NewSlotScraper(pool *Pool, timeout time.Duration) *SlotScraper {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &SlotScraper{
		pool:   pool,
		client: &http.Client{Timeout: timeout},
	}
}

// ScrapeOnce queries /slots on all workers concurrently and updates pool slot counts.
func (s *SlotScraper) ScrapeOnce(ctx context.Context) {
	snapshot := s.pool.Snapshot()
	var wg sync.WaitGroup
	for _, st := range snapshot {
		if !st.Healthy {
			continue
		}
		wg.Add(1)
		go func(workerURL string) {
			defer wg.Done()
			active, total, ok := s.fetchSlots(ctx, workerURL)
			if ok {
				s.pool.SetSlotStats(workerURL, active, total)
			}
		}(st.URL)
	}
	wg.Wait()
}

// StartLoop periodically scrapes /slots until ctx is cancelled.
func (s *SlotScraper) StartLoop(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.ScrapeOnce(ctx)
		}
	}
}

func (s *SlotScraper) fetchSlots(ctx context.Context, workerURL string) (active, total int, ok bool) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, workerURL+"/slots", nil)
	if err != nil {
		return 0, 0, false
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, 0, false
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, 0, false
	}

	var slots []slotInfo
	if err := json.NewDecoder(resp.Body).Decode(&slots); err != nil {
		return 0, 0, false
	}

	for _, sl := range slots {
		if sl.IsProcessing || sl.State != 0 {
			active++
		}
	}
	return active, len(slots), true
}
