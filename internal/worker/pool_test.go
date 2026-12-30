package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestPoolCheckOnceAndSlotScraper(t *testing.T) {
	healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"ok"}`))
		case "/slots":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[{"id":0,"is_processing":true,"state":1},{"id":1,"is_processing":false,"state":0}]`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer healthySrv.Close()

	unhealthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer unhealthySrv.Close()

	pool := NewPool([]string{healthySrv.URL, unhealthySrv.URL}, time.Second)
	pool.CheckOnce(context.Background())

	healthy := pool.HealthyWorkers()
	if len(healthy) != 1 || healthy[0] != healthySrv.URL {
		t.Fatalf("got healthy=%v, want [%s]", healthy, healthySrv.URL)
	}

	scraper := NewSlotScraper(pool, time.Second)
	scraper.ScrapeOnce(context.Background())

	snap := pool.Snapshot()
	if snap[0].ActiveSlots != 1 || snap[0].TotalSlots != 2 {
		t.Fatalf("got slot stats active=%d total=%d, want active=1 total=2", snap[0].ActiveSlots, snap[0].TotalSlots)
	}
}
