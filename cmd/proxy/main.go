package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/SiddharthPalod/prefix-spec/internal/config"
	"github.com/SiddharthPalod/prefix-spec/internal/ingress"
	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/SiddharthPalod/prefix-spec/internal/router"
	"github.com/SiddharthPalod/prefix-spec/internal/worker"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	cfg := config.Default()

	modeFlag := flag.String("mode", string(cfg.Mode), "Routing mode: l1|l2|l3|l4")
	workersFlag := flag.String("workers", strings.Join(cfg.Workers, ","), "Comma-separated worker base URLs")
	healthPathFlag := flag.String("health-path", cfg.HealthPath, "Worker health-check path (e.g. /health for llama-server, / for Ollama)")
	listenFlag := flag.String("listen", cfg.ListenAddr, "Proxy HTTP listen address")
	metricsPortFlag := flag.String("metrics-port", cfg.MetricsAddr, "Optional separate address/port for /metrics (e.g. :9091)")
	healthIntervalFlag := flag.Duration("health-interval", cfg.HealthInterval, "Worker /health poll interval")
	requestTimeoutFlag := flag.Duration("request-timeout", cfg.RequestTimeout, "Upstream request timeout")
	scrapeSlotsFlag := flag.Bool("scrape-slots", cfg.ScrapeSlots, "Enable periodic /slots polling on workers")
	flag.Parse()

	cfg.Mode = config.Mode(strings.ToLower(strings.TrimSpace(*modeFlag)))
	cfg.Workers = config.ParseWorkers(*workersFlag)
	cfg.HealthPath = *healthPathFlag
	cfg.ListenAddr = *listenFlag
	cfg.MetricsAddr = normalizeAddr(*metricsPortFlag)
	cfg.HealthInterval = *healthIntervalFlag
	cfg.RequestTimeout = *requestTimeoutFlag
	cfg.ScrapeSlots = *scrapeSlotsFlag

	if err := cfg.Validate(); err != nil {
		log.Fatalf("invalid configuration: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool := worker.NewPool(cfg.Workers, cfg.HealthTimeout)
	pool.SetHealthPath(cfg.HealthPath)
	go pool.StartHealthLoop(ctx, cfg.HealthInterval)

	if cfg.ScrapeSlots {
		scraper := worker.NewSlotScraper(pool, cfg.HealthTimeout)
		go scraper.StartLoop(ctx, cfg.SlotScrapeInterval)
	}

	r, err := buildRouter(cfg.Mode, pool)
	if err != nil {
		log.Fatalf("router init failed: %v", err)
	}

	collector := metrics.NewCollector(prometheus.DefaultRegisterer, string(cfg.Mode))
	handler := ingress.NewHandler(r, pool, collector, cfg.RequestTimeout)

	mux := http.NewServeMux()
	handler.RegisterRoutes(mux)
	mux.Handle("/metrics", promhttp.Handler())

	srv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	if cfg.MetricsAddr != "" && cfg.MetricsAddr != cfg.ListenAddr {
		metricsMux := http.NewServeMux()
		metricsMux.Handle("/metrics", promhttp.Handler())
		metricsSrv := &http.Server{
			Addr:              cfg.MetricsAddr,
			Handler:           metricsMux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			log.Printf("metrics listening on %s", cfg.MetricsAddr)
			if err := metricsSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("metrics server error: %v", err)
			}
		}()
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = metricsSrv.Shutdown(shutdownCtx)
		}()
	}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	log.Printf("prefix-spec mode=%s listening on %s workers=%v", cfg.Mode, cfg.ListenAddr, cfg.Workers)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatalf("proxy server error: %v", err)
	}
}

func buildRouter(mode config.Mode, pool *worker.Pool) (router.Router, error) {
	switch mode {
	case config.ModeL1:
		return router.NewL1Naive(pool), nil
	default:
		return nil, fmt.Errorf("mode %q is not implemented in Phase 1 (supported: l1)", mode)
	}
}

func normalizeAddr(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if !strings.Contains(trimmed, ":") {
		return ":" + trimmed
	}
	return trimmed
}
