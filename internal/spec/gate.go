package spec

import "sync"

// Config tunes the adaptive speculative decoding gate thresholds and hysteresis.
type Config struct {
	WindowSize         int
	DisableAlpha       float64
	ReenableAlpha      float64
	HighAlpha          float64
	ConservativeK      int
	MaxDraftK          int
	HighQueueThreshold int
}

// DefaultConfig returns Phase 2 baseline gate parameters.
func DefaultConfig() Config {
	return Config{
		WindowSize:         5,
		DisableAlpha:       0.45,
		ReenableAlpha:      0.50,
		HighAlpha:          0.70,
		ConservativeK:      3,
		MaxDraftK:          6,
		HighQueueThreshold: 4,
	}
}

// Decision is the output of evaluating the speculation gate for a single request.
type Decision struct {
	EnableSpec bool
	DraftK     int
	Alpha      float64
	Reason     string
}

type sample struct {
	accepted int
	drafted  int
}

type window struct {
	samples  []sample
	pos      int
	count    int
	disabled bool
}

func (w *window) add(accepted, drafted, capSize int) {
	if drafted <= 0 {
		return
	}
	if len(w.samples) < capSize {
		w.samples = append(w.samples, sample{accepted: accepted, drafted: drafted})
		w.count = len(w.samples)
		return
	}
	w.samples[w.pos] = sample{accepted: accepted, drafted: drafted}
	w.pos = (w.pos + 1) % capSize
}

func (w *window) alpha() (float64, bool) {
	if w.count == 0 {
		return 0, false
	}
	var acc, drf int
	for _, s := range w.samples {
		acc += s.accepted
		drf += s.drafted
	}
	if drf == 0 {
		return 0, false
	}
	return float64(acc) / float64(drf), true
}

// Gate tracks per-session and global speculative acceptance rates (alpha)
// and dynamically enables/clamps/bypasses DraftK with hysteresis.
type Gate struct {
	mu       sync.Mutex
	cfg      Config
	sessions map[string]*window
	global   window
}

// NewGate constructs a Gate with cfg (applying defaults for non-positive fields).
func NewGate(cfg Config) *Gate {
	def := DefaultConfig()
	if cfg.WindowSize <= 0 {
		cfg.WindowSize = def.WindowSize
	}
	if cfg.DisableAlpha <= 0 {
		cfg.DisableAlpha = def.DisableAlpha
	}
	if cfg.ReenableAlpha < cfg.DisableAlpha {
		cfg.ReenableAlpha = def.ReenableAlpha
	}
	if cfg.HighAlpha <= cfg.ReenableAlpha {
		cfg.HighAlpha = def.HighAlpha
	}
	if cfg.ConservativeK <= 0 {
		cfg.ConservativeK = def.ConservativeK
	}
	if cfg.MaxDraftK < cfg.ConservativeK {
		cfg.MaxDraftK = def.MaxDraftK
	}
	if cfg.HighQueueThreshold <= 0 {
		cfg.HighQueueThreshold = def.HighQueueThreshold
	}
	return &Gate{
		cfg:      cfg,
		sessions: make(map[string]*window),
	}
}

// Record records observed accepted and drafted token counts for sessionID.
func (g *Gate) Record(sessionID string, accepted, drafted int) {
	if drafted <= 0 {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	g.global.add(accepted, drafted, g.cfg.WindowSize)
	if sessionID != "" {
		w, ok := g.sessions[sessionID]
		if !ok {
			w = &window{}
			g.sessions[sessionID] = w
		}
		w.add(accepted, drafted, g.cfg.WindowSize)
	}
}

// Evaluate returns the speculation decision for sessionID given the target worker's queueDepth.
func (g *Gate) Evaluate(sessionID string, queueDepth int) Decision {
	if queueDepth >= g.cfg.HighQueueThreshold {
		return Decision{
			EnableSpec: false,
			DraftK:     0,
			Alpha:      0,
			Reason:     "high_queue",
		}
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	w := &g.global
	if sessionID != "" {
		if sw, ok := g.sessions[sessionID]; ok {
			if _, hasSamples := sw.alpha(); hasSamples {
				w = sw
			}
		}
	}

	alpha, ok := w.alpha()
	if !ok {
		return Decision{
			EnableSpec: true,
			DraftK:     g.cfg.ConservativeK,
			Alpha:      1.0,
			Reason:     "warmup",
		}
	}

	if w.disabled {
		if alpha >= g.cfg.ReenableAlpha {
			w.disabled = false
		}
	} else if alpha < g.cfg.DisableAlpha {
		w.disabled = true
	}

	if w.disabled {
		return Decision{
			EnableSpec: false,
			DraftK:     0,
			Alpha:      alpha,
			Reason:     "low_alpha",
		}
	}

	if alpha >= g.cfg.HighAlpha {
		return Decision{
			EnableSpec: true,
			DraftK:     g.cfg.MaxDraftK,
			Alpha:      alpha,
			Reason:     "high_alpha",
		}
	}

	return Decision{
		EnableSpec: true,
		DraftK:     g.cfg.ConservativeK,
		Alpha:      alpha,
		Reason:     "conservative",
	}
}
