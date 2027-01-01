package config

import (
	"fmt"
	"os"
	"strings"
	"time"
)

// Mode selects the proxy routing/execution strategy across project phases.
type Mode string

const (
	ModeL1 Mode = "l1"
	ModeL2 Mode = "l2"
	ModeL3 Mode = "l3"
	ModeL4 Mode = "l4"
)

// Valid reports whether m is a supported proxy mode.
func (m Mode) Valid() bool {
	switch m {
	case ModeL1, ModeL2, ModeL3, ModeL4:
		return true
	default:
		return false
	}
}

// Config holds runtime settings for the prefix-spec proxy.
type Config struct {
	Mode               Mode
	ListenAddr         string
	MetricsAddr        string
	Workers            []string
	HealthPath         string
	HealthInterval     time.Duration
	HealthTimeout      time.Duration
	RequestTimeout     time.Duration
	ScrapeSlots        bool
	SlotScrapeInterval time.Duration
	Beta               float64
	Lambda             float64
	BlockSize          int
	MaxDraftK          int
	Beta2              float64
	Gamma              float64
	KVBudgetMB         int64
	MaxHydrates        int
	PrefillWorkers     []string
	DecodeWorkers      []string
	HandoffTimeout     time.Duration
	KVDir              string
}

// Default returns baseline configuration values suitable for local or Colab execution.
func Default() Config {
	return Config{
		Mode:               ModeL1,
		ListenAddr:         envOrDefault("PREFIXSPEC_LISTEN", ":8000"),
		MetricsAddr:        envOrDefault("PREFIXSPEC_METRICS_ADDR", ""),
		Workers:            ParseWorkers(envOrDefault("PREFIXSPEC_WORKERS", "http://127.0.0.1:8081,http://127.0.0.1:8082")),
		HealthPath:         envOrDefault("PREFIXSPEC_HEALTH_PATH", "/health"),
		HealthInterval:     5 * time.Second,
		HealthTimeout:      2 * time.Second,
		RequestTimeout:     120 * time.Second,
		ScrapeSlots:        false,
		SlotScrapeInterval: 2 * time.Second,
		Beta:               1.0,
		Lambda:             0.5,
		BlockSize:          16,
		MaxDraftK:          6,
		Beta2:              0.7,
		Gamma:              0.3,
		KVBudgetMB:         4096,
		MaxHydrates:        2,
		PrefillWorkers:     ParseWorkers(envOrDefault("PREFIXSPEC_PREFILL_WORKERS", "")),
		DecodeWorkers:      ParseWorkers(envOrDefault("PREFIXSPEC_DECODE_WORKERS", "")),
		HandoffTimeout:     5 * time.Second,
		KVDir:              envOrDefault("PREFIXSPEC_KV_DIR", "/dev/shm/kv_slots"),
	}
}

// Validate checks that required fields are well-formed.
func (c Config) Validate() error {
	if !c.Mode.Valid() {
		return fmt.Errorf("invalid mode %q: must be one of l1, l2, l3, l4", c.Mode)
	}
	if strings.TrimSpace(c.ListenAddr) == "" {
		return fmt.Errorf("listen address cannot be empty")
	}
	if len(c.Workers) == 0 && len(c.PrefillWorkers) == 0 && len(c.DecodeWorkers) == 0 {
		return fmt.Errorf("at least one worker URL must be configured")
	}
	if c.HealthInterval <= 0 {
		return fmt.Errorf("health interval must be positive")
	}
	return nil
}

// ParseWorkers splits a comma-separated list of worker base URLs, trimming whitespace and trailing slashes.
func ParseWorkers(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		trimmed := strings.TrimRight(strings.TrimSpace(p), "/")
		if trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}
