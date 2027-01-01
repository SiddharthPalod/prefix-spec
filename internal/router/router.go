package router

import "context"

// RouteDecision describes the worker and speculative decoding parameters chosen for a request.
type RouteDecision struct {
	TargetWorker  string
	DecodeWorker  string // Reserved for L4 disaggregated prefill/decode
	MatchedTokens int    // Always 0 in L1
	EnableSpec    bool   // Always false in L1
	DraftK        int    // Always 0 in L1
}

// Router selects a target worker for incoming requests and receives post-stream feedback.
type Router interface {
	Select(ctx context.Context, sessionID string, prompt string) (RouteDecision, error)
	ReportOutcome(sessionID, workerID string, ttftMs float64, tpotMs float64, hitTokens int)
}

// SpecReporter is optionally implemented by routers that adapt speculative decoding
// using per-stream draft/acceptance telemetry from llama-server.
type SpecReporter interface {
	RecordSpecOutcome(sessionID string, accepted, drafted int)
}

// PrefillReporter is optionally implemented by disaggregated routers (L4) so the
// coordinator can release prefill concurrency as soon as Hop 1 completes.
type PrefillReporter interface {
	ReportPrefillDone(prefillWorker string)
}
