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
	"github.com/SiddharthPalod/prefix-spec/internal/kvpool"
	"github.com/SiddharthPalod/prefix-spec/internal/metrics"
	"github.com/SiddharthPalod/prefix-spec/internal/pd"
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
	betaFlag := flag.Float64("beta", cfg.Beta, "L2 prefix-match weight")
	lambdaFlag := flag.Float64("lambda", cfg.Lambda, "L2 queue-depth penalty weight")
	blockSizeFlag := flag.Int("block-size", cfg.BlockSize, "L2/L3 radix prefix block size in tokens")
	maxDraftKFlag := flag.Int("max-draft-k", cfg.MaxDraftK, "L2/L3 adaptive speculation max DraftK")
	beta2Flag := flag.Float64("beta2", cfg.Beta2, "L3 Tier-2 CPU/shared pool hit weight")
	gammaFlag := flag.Float64("gamma", cfg.Gamma, "L3 Tier-2 hydration penalty weight")
	kvBudgetMBFlag := flag.Int64("kv-budget-mb", cfg.KVBudgetMB, "L3 Tier-2 CPU offload budget in MB")
	maxHydratesFlag := flag.Int("max-hydrates", cfg.MaxHydrates, "L3 max concurrent Tier-2 hydrations")
	prefillWorkersFlag := flag.String("prefill-workers", strings.Join(cfg.PrefillWorkers, ","), "L4 comma-separated prefill worker URLs")
	decodeWorkersFlag := flag.String("decode-workers", strings.Join(cfg.DecodeWorkers, ","), "L4 comma-separated decode worker URLs")
	handoffTimeoutFlag := flag.Duration("handoff-timeout", cfg.HandoffTimeout, "L4 KV handoff timeout before decode recompute fallback")
	kvDirFlag := flag.String("kv-dir", cfg.KVDir, "L4 shared KV slot staging directory (e.g. /dev/shm/kv_slots)")
	flag.Parse()

	cfg.Mode = config.Mode(strings.ToLower(strings.TrimSpace(*modeFlag)))
	cfg.Workers = config.ParseWorkers(*workersFlag)
	cfg.HealthPath = *healthPathFlag
	cfg.ListenAddr = *listenFlag
	cfg.MetricsAddr = normalizeAddr(*metricsPortFlag)
	cfg.HealthInterval = *healthIntervalFlag
	cfg.RequestTimeout = *requestTimeoutFlag
	cfg.ScrapeSlots = *scrapeSlotsFlag
	cfg.Beta = *betaFlag
	cfg.Lambda = *lambdaFlag
	cfg.BlockSize = *blockSizeFlag
	cfg.MaxDraftK = *maxDraftKFlag
	cfg.Beta2 = *beta2Flag
	cfg.Gamma = *gammaFlag
	cfg.KVBudgetMB = *kvBudgetMBFlag
	cfg.MaxHydrates = *maxHydratesFlag
	cfg.PrefillWorkers = config.ParseWorkers(*prefillWorkersFlag)
	cfg.DecodeWorkers = config.ParseWorkers(*decodeWorkersFlag)
	cfg.HandoffTimeout = *handoffTimeoutFlag
	cfg.KVDir = strings.TrimSpace(*kvDirFlag)

	if err := cfg.Validate(); err != nil {
		log.Fatalf("invalid configuration: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	allWorkers := mergeWorkers(cfg.Workers, cfg.PrefillWorkers, cfg.DecodeWorkers)
	pool := worker.NewPool(allWorkers, cfg.HealthTimeout)
	pool.SetHealthPath(cfg.HealthPath)
	go pool.StartHealthLoop(ctx, cfg.HealthInterval)

	if cfg.ScrapeSlots {
		scraper := worker.NewSlotScraper(pool, cfg.HealthTimeout)
		go scraper.StartLoop(ctx, cfg.SlotScrapeInterval)
	}

	collector := metrics.NewCollector(prometheus.DefaultRegisterer, string(cfg.Mode))
	r, err := buildRouter(cfg, pool, collector)
	if err != nil {
		log.Fatalf("router init failed: %v", err)
	}

	handler := ingress.NewHandler(r, pool, collector, cfg.RequestTimeout)
	if cfg.Mode == config.ModeL4 {
		backend := kvpool.NewLlamaSlotBackend(cfg.HandoffTimeout)
		transport := pd.NewShmTransport(backend, cfg.KVDir)
		leases := pd.NewLeaseManager(transport.CleanupArtifact)
		coord := pd.NewCoordinator(
			&http.Client{Timeout: cfg.RequestTimeout},
			transport,
			leases,
			collector,
			pd.CoordinatorConfig{HandoffTimeout: cfg.HandoffTimeout},
		)
		handler.SetPDCoordinator(coord)
	}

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

func buildRouter(cfg config.Config, pool *worker.Pool, collector *metrics.Collector) (router.Router, error) {
	switch cfg.Mode {
	case config.ModeL1:
		return router.NewL1Naive(pool), nil
	case config.ModeL2:
		l2Cfg := router.DefaultL2Config()
		l2Cfg.Beta = cfg.Beta
		l2Cfg.Lambda = cfg.Lambda
		l2Cfg.BlockSize = cfg.BlockSize
		l2Cfg.Spec.MaxDraftK = cfg.MaxDraftK
		return router.NewL2Radix(pool, l2Cfg, collector), nil
	case config.ModeL3:
		l3Cfg := router.DefaultL3Config()
		l3Cfg.Beta1 = cfg.Beta
		l3Cfg.Beta2 = cfg.Beta2
		l3Cfg.Lambda = cfg.Lambda
		l3Cfg.Gamma = cfg.Gamma
		l3Cfg.BlockSize = cfg.BlockSize
		l3Cfg.Spec.MaxDraftK = cfg.MaxDraftK
		l3Cfg.Policy.MaxCPUBudgetBytes = cfg.KVBudgetMB << 20
		l3Cfg.Policy.MaxConcurrentHydrates = cfg.MaxHydrates
		backend := kvpool.NewLlamaSlotBackend(10 * time.Second)
		return router.NewL3Tiered(pool, l3Cfg, backend, collector), nil
	case config.ModeL4:
		l4Cfg := router.DefaultL4Config()
		l4Cfg.Beta = cfg.Beta
		l4Cfg.Lambda = cfg.Lambda
		l4Cfg.BlockSize = cfg.BlockSize
		l4Cfg.Spec.MaxDraftK = cfg.MaxDraftK
		l4Cfg.PrefillWorkers = cfg.PrefillWorkers
		l4Cfg.DecodeWorkers = cfg.DecodeWorkers
		return router.NewL4Disagg(pool, l4Cfg, collector), nil
	default:
		return nil, fmt.Errorf("mode %q is not yet implemented (supported: l1, l2, l3, l4)", cfg.Mode)
	}
}

func mergeWorkers(groups ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, g := range groups {
		for _, w := range g {
			if _, ok := seen[w]; ok {
				continue
			}
			seen[w] = struct{}{}
			out = append(out, w)
		}
	}
	return out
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
