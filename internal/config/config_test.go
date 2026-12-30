package config

import (
	"reflect"
	"testing"
	"time"
)

func TestParseWorkers(t *testing.T) {
	got := ParseWorkers(" http://127.0.0.1:8081/ , , http://127.0.0.1:8082/// ")
	want := []string{"http://127.0.0.1:8081", "http://127.0.0.1:8082"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if empty := ParseWorkers("   "); empty != nil {
		t.Fatalf("expected nil for blank input, got %v", empty)
	}
}

func TestConfigValidate(t *testing.T) {
	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("default config should be valid, got %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"invalid mode", func(c *Config) { c.Mode = Mode("l9") }},
		{"empty listen", func(c *Config) { c.ListenAddr = "  " }},
		{"no workers", func(c *Config) { c.Workers = nil }},
		{"zero health interval", func(c *Config) { c.HealthInterval = 0 * time.Second }},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := Default()
			tc.mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}
