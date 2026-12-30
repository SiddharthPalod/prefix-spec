package kvpool

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIndexLookupLeaseAndDemote(t *testing.T) {
	idx := NewIndex(2, time.Minute)
	idx.Upsert(100, TierHotGPU, "w1", "kv_64.bin", 1024, time.Minute) // pinned
	idx.Upsert(200, TierHotGPU, "w2", "kv_c8.bin", 1024, 0)           // unpinned
	idx.Upsert(300, TierCPU, "", "kv_12c.bin", 2048, 0)               // triggers eviction of unpinned 200

	if idx.Len() != 2 {
		t.Fatalf("expected Len=2, got %d", idx.Len())
	}
	if e, depth := idx.Lookup([]uint64{100}); e.Tier != TierHotGPU || depth != 1 {
		t.Fatalf("expected pinned entry 100 to survive, got %+v depth=%d", e, depth)
	}
	if e, _ := idx.Lookup([]uint64{200}); e.Tier != TierMiss {
		t.Fatalf("expected unpinned 200 to be evicted, got %+v", e)
	}

	idx.DemoteWorker("w1")
	if e, _ := idx.Lookup([]uint64{100}); e.Tier != TierCPU || e.WorkerID != "" {
		t.Fatalf("expected DemoteWorker to move 100 to TierCPU, got %+v", e)
	}
}

func TestAdmissionControllerPressureAndBudget(t *testing.T) {
	ac := NewAdmissionController(PolicyConfig{
		MaxCPUBudgetBytes:     4096,
		MaxConcurrentHydrates: 1,
		DefaultLease:          10 * time.Second,
	})

	if ok, _ := ac.TryAcquireHydrate(1024); !ok {
		t.Fatal("expected first hydrate to be admitted")
	}
	if ok, reason := ac.TryAcquireHydrate(1024); ok || reason != "pressure" {
		t.Fatalf("expected pressure drop, got ok=%v reason=%q", ok, reason)
	}
	ac.ReleaseHydrate()

	if !ac.TryReserveOffload(3500) {
		t.Fatal("expected first offload reserve to succeed")
	}
	if ok, reason := ac.TryAcquireHydrate(1024); ok || reason != "budget" {
		t.Fatalf("expected budget drop, got ok=%v reason=%q", ok, reason)
	}
}

func TestLlamaSlotBackendStageAndOffload(t *testing.T) {
	var actions []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/slots":
			_, _ = w.Write([]byte(`[{"id":0,"is_processing":false,"state":0}]`))
		case r.Method == http.MethodPost && strings.HasPrefix(r.URL.Path, "/slots/0"):
			actions = append(actions, r.URL.Query().Get("action"))
			if r.URL.Query().Get("action") == "save" {
				_, _ = w.Write([]byte(`{"n_saved":64,"bytes":65536}`))
			} else {
				_, _ = w.Write([]byte(`{"n_restored":64,"bytes":65536}`))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	b := NewLlamaSlotBackend(2 * time.Second)
	saved, err := b.Offload(context.Background(), srv.URL, "kv_test.bin")
	if err != nil || saved != 65536 {
		t.Fatalf("offload failed: saved=%d err=%v", saved, err)
	}
	hydrated, _, err := b.Stage(context.Background(), srv.URL, "kv_test.bin")
	if err != nil || hydrated != 65536 {
		t.Fatalf("stage failed: hydrated=%d err=%v", hydrated, err)
	}
	if len(actions) != 2 || actions[0] != "save" || actions[1] != "restore" {
		t.Fatalf("unexpected slot actions: %v", actions)
	}
}

func TestLlamaSlotBackendErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slots" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	b := NewLlamaSlotBackend(time.Second)
	if _, _, err := b.Stage(context.Background(), srv.URL, "missing.bin"); err == nil {
		t.Fatal("expected Stage to return error on 503 /slots")
	}
	if _, err := b.Offload(context.Background(), srv.URL, "missing.bin"); err == nil {
		t.Fatal("expected Offload to return error on 503 /slots")
	}
}
