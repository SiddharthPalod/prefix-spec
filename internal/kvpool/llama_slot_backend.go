package kvpool

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// LlamaSlotBackend stages and offloads KV cache state via llama-server's /slots HTTP API.
type LlamaSlotBackend struct {
	client *http.Client
}

// NewLlamaSlotBackend constructs a LlamaSlotBackend with the given HTTP timeout.
func NewLlamaSlotBackend(timeout time.Duration) *LlamaSlotBackend {
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	return &LlamaSlotBackend{
		client: &http.Client{Timeout: timeout},
	}
}

// Name identifies this backend in Prometheus metrics.
func (b *LlamaSlotBackend) Name() string {
	return "llama_slot"
}

type slotEntry struct {
	ID           int  `json:"id"`
	IsProcessing bool `json:"is_processing"`
	State        int  `json:"state"`
}

type slotActionResp struct {
	NRestored int   `json:"n_restored"`
	NSaved    int   `json:"n_saved"`
	Bytes     int64 `json:"bytes"`
}

// Stage restores a saved KV artifact from --slot-save-path into an idle slot on workerURL.
func (b *LlamaSlotBackend) Stage(ctx context.Context, workerURL string, artifact string) (int64, time.Duration, error) {
	t0 := time.Now()
	slotID, err := b.pickIdleSlot(ctx, workerURL)
	if err != nil {
		return 0, time.Since(t0), err
	}

	resp, err := b.postSlotAction(ctx, workerURL, slotID, "restore", artifact)
	if err != nil {
		return 0, time.Since(t0), err
	}
	hydrated := resp.Bytes
	if hydrated <= 0 && resp.NRestored > 0 {
		hydrated = int64(resp.NRestored) * 1024
	}
	return hydrated, time.Since(t0), nil
}

// Offload saves a slot's KV state from workerURL into --slot-save-path under artifact.
func (b *LlamaSlotBackend) Offload(ctx context.Context, workerURL string, artifact string) (int64, error) {
	slotID, err := b.pickIdleSlot(ctx, workerURL)
	if err != nil {
		return 0, err
	}
	resp, err := b.postSlotAction(ctx, workerURL, slotID, "save", artifact)
	if err != nil {
		return 0, err
	}
	saved := resp.Bytes
	if saved <= 0 && resp.NSaved > 0 {
		saved = int64(resp.NSaved) * 1024
	}
	return saved, nil
}

func (b *LlamaSlotBackend) pickIdleSlot(ctx context.Context, workerURL string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, workerURL+"/slots", nil)
	if err != nil {
		return 0, err
	}
	resp, err := b.client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("GET /slots returned %d", resp.StatusCode)
	}
	var slots []slotEntry
	if err := json.NewDecoder(resp.Body).Decode(&slots); err != nil {
		return 0, err
	}
	if len(slots) == 0 {
		return 0, fmt.Errorf("worker %s reported zero slots", workerURL)
	}
	for _, s := range slots {
		if !s.IsProcessing && s.State == 0 {
			return s.ID, nil
		}
	}
	return slots[0].ID, nil
}

func (b *LlamaSlotBackend) postSlotAction(ctx context.Context, workerURL string, slotID int, action, filename string) (slotActionResp, error) {
	body, err := json.Marshal(map[string]string{"filename": filename})
	if err != nil {
		return slotActionResp{}, err
	}
	url := fmt.Sprintf("%s/slots/%d?action=%s", workerURL, slotID, action)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return slotActionResp{}, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := b.client.Do(req)
	if err != nil {
		return slotActionResp{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return slotActionResp{}, fmt.Errorf("POST %s returned %d", url, resp.StatusCode)
	}
	var out slotActionResp
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return out, nil
}
