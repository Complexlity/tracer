package emitter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/benx421/traced/emitter/internal/span"
	"github.com/google/uuid"
)

// Config holds all tunable parameters for the emitter.
type Config struct {
	TargetURL      string
	Workers        int
	Duration       time.Duration
	WindowSeconds  int
	OutOfOrderProb float64 // probability [0,1) of shuffling spans within a batch
	BatchSize      int
	Verify         bool
	RatePerWorker  float64 // average requests/second per worker (Poisson process)
}

// SentRecord holds metadata about a successfully dispatched trace.
type SentRecord struct {
	SentAt       time.Time
	TraceStartAt time.Time
	SpanCount    int
}

type Stats struct {
	RequestsAttempted int64 `json:"requests_attempted"`
	RequestsSucceeded int64 `json:"requests_succeeded"`
	RequestsFailed    int64 `json:"requests_failed"`
	RequestsCancelled int64 `json:"requests_cancelled"`
	SpansSent         int64 `json:"spans_sent"`
}

type TriggerResult struct {
	TraceID   string `json:"trace_id"`
	SpanCount int    `json:"span_count"`
	Message   string `json:"message"`
}

// Emitter orchestrates the worker pool and dispatches span batches to the target API.
type Emitter struct {
	cfg    Config
	sent   map[string]SentRecord // trace_id -> record; guarded by mu
	mu     sync.Mutex
	client *http.Client

	lifecycleMu       sync.Mutex
	cancel            context.CancelFunc
	workers           sync.WaitGroup
	requestsAttempted atomic.Int64
	requestsSucceeded atomic.Int64
	requestsFailed    atomic.Int64
	requestsCancelled atomic.Int64
	spansSent         atomic.Int64
}

// New constructs an Emitter with the given configuration.
func New(cfg Config) *Emitter {
	return &Emitter{
		cfg:  cfg,
		sent: make(map[string]SentRecord),
		client: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				MaxIdleConnsPerHost: cfg.Workers,
				IdleConnTimeout:     90 * time.Second,
			},
		},
	}
}

// Start begins emitting spans indefinitely using the given base context.
// It returns immediately; workers run in the background until Stop is called
// or the base context is cancelled.
func (e *Emitter) Start(baseCtx context.Context) error {
	e.lifecycleMu.Lock()
	defer e.lifecycleMu.Unlock()

	e.mu.Lock()
	if e.cancel != nil {
		e.mu.Unlock()
		return fmt.Errorf("emitter already running")
	}
	ctx, cancel := context.WithCancel(baseCtx)
	e.cancel = cancel
	e.workers.Add(e.cfg.Workers)
	e.mu.Unlock()

	for i := range e.cfg.Workers {
		go func(workerID int) {
			defer e.workers.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))
			var totalSpans, totalTraces atomic.Int64
			e.runWorker(ctx, rng, &totalSpans, &totalTraces)
		}(i)
	}
	return nil
}

// Stop halts emission and waits until all workers have exited.
func (e *Emitter) Stop() {
	e.lifecycleMu.Lock()
	defer e.lifecycleMu.Unlock()

	e.mu.Lock()
	cancel := e.cancel
	e.cancel = nil
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	e.workers.Wait()
}

func (e *Emitter) Stats() Stats {
	return Stats{
		RequestsAttempted: e.requestsAttempted.Load(),
		RequestsSucceeded: e.requestsSucceeded.Load(),
		RequestsFailed:    e.requestsFailed.Load(),
		RequestsCancelled: e.requestsCancelled.Load(),
		SpansSent:         e.spansSent.Load(),
	}
}

// IsRunning returns true if the emitter is currently emitting spans.
func (e *Emitter) IsRunning() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cancel != nil
}

// Sent returns a snapshot copy safe to read after Run returns.
func (e *Emitter) Sent() map[string]SentRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make(map[string]SentRecord, len(e.sent))
	for k, v := range e.sent {
		out[k] = v
	}
	return out
}

// EmitOnce generates and sends one trace immediately.
func (e *Emitter) EmitOnce(ctx context.Context) (TriggerResult, error) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	spans := e.generateTrace(rng)
	res, err := e.postSpans(ctx, spans)
	if err != nil {
		return TriggerResult{}, err
	}

	return TriggerResult{
		TraceID:   spans[0].TraceID,
		SpanCount: len(spans),
		Message:   res,
	}, nil
}

type serviceOp struct {
	service   string
	operation string
}

var catalogue = []serviceOp{
	{"checkout", "place_order"},
	{"checkout", "apply_discount"},
	{"checkout", "calculate_tax"},
	{"inventory", "reserve_stock"},
	{"inventory", "check_availability"},
	{"payment", "authorise"},
	{"payment", "capture"},
	{"shipping", "create_label"},
	{"shipping", "estimate_delivery"},
	{"notification", "send_confirmation"},
}

func pickServiceOp(rng *rand.Rand) serviceOp {
	return catalogue[rng.Intn(len(catalogue))]
}

// Run launches cfg.Workers goroutines that POST traces until ctx is cancelled.
func (e *Emitter) Run(ctx context.Context) error {
	var (
		totalSpans  atomic.Int64
		totalTraces atomic.Int64
	)

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	tickerDone := make(chan struct{})
	go func() {
		defer close(tickerDone)
		for {
			select {
			case <-ticker.C:
				slog.Info("progress",
					"spans", totalSpans.Load(),
					"traces", totalTraces.Load())
			case <-ctx.Done():
				return
			}
		}
	}()

	var wg sync.WaitGroup
	wg.Add(e.cfg.Workers)

	for i := range e.cfg.Workers {
		go func(workerID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)))
			e.runWorker(ctx, rng, &totalSpans, &totalTraces)
		}(i)
	}

	wg.Wait()
	<-tickerDone

	slog.Info("done", "spans", totalSpans.Load(), "traces", totalTraces.Load())
	return nil
}

func (e *Emitter) runWorker(
	ctx context.Context,
	rng *rand.Rand,
	totalSpans *atomic.Int64,
	totalTraces *atomic.Int64,
) {
	backoff := 100 * time.Millisecond
	const maxBackoff = 5 * time.Second

	var surgeUntil time.Time
	var lastRequestStart time.Time

	for {
		now := time.Now()
		rate := e.cfg.RatePerWorker
		if now.Before(surgeUntil) {
			rate *= 4
		} else if rng.Float64() < 0.05 {
			surgeUntil = now.Add(time.Duration(2000+rng.Intn(4000)) * time.Millisecond)
			rate *= 4
		}

		interval := time.Duration(-math.Log(rng.Float64()) * float64(time.Second) / rate)
		nextRequest := now.Add(interval)
		if !lastRequestStart.IsZero() {
			nextRequest = lastRequestStart.Add(interval)
			if nextRequest.Before(now) {
				nextRequest = now
			}
		}
		if wait := time.Until(nextRequest); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}

		var batch []span.Span
		var traceIDs []string
		var traceCounts []int
		var traceStarts []time.Time
		for len(batch) < e.cfg.BatchSize {
			select {
			case <-ctx.Done():
				return
			default:
			}

			spans := e.generateTrace(rng)
			traceIDs = append(traceIDs, spans[0].TraceID)
			traceCounts = append(traceCounts, len(spans))
			startTime := spans[0].StartTime
			for _, generatedSpan := range spans[1:] {
				if generatedSpan.StartTime < startTime {
					startTime = generatedSpan.StartTime
				}
			}
			traceStarts = append(traceStarts, time.Unix(0, startTime))
			batch = append(batch, spans...)
		}

		lastRequestStart = time.Now()
		_, err := e.postSpans(ctx, batch)
		if err != nil {
			slog.Warn("post failed", "err", err)
			jitter := time.Duration(rng.Int63n(int64(backoff)))
			timer := time.NewTimer(backoff + jitter)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			if backoff < maxBackoff {
				backoff *= 2
			}
			lastRequestStart = time.Now()
			continue
		}

		backoff = 100 * time.Millisecond
		now = time.Now()
		e.mu.Lock()
		for i, id := range traceIDs {
			e.sent[id] = SentRecord{
				SentAt:       now,
				TraceStartAt: traceStarts[i],
				SpanCount:    traceCounts[i],
			}
		}
		e.mu.Unlock()

		totalSpans.Add(int64(len(batch)))
		totalTraces.Add(int64(len(traceIDs)))
	}
}

func (e *Emitter) generateTrace(rng *rand.Rand) []span.Span {
	traceID := uuid.New().String()

	rootOp := pickServiceOp(rng)
	rootStart := time.Now()
	rootDurationMs := 50 + rng.Intn(451) // [50, 500]
	rootEnd := rootStart.Add(time.Duration(rootDurationMs) * time.Millisecond)

	root := span.Span{
		TraceID:   traceID,
		SpanID:    uuid.New().String(),
		Service:   rootOp.service,
		Operation: rootOp.operation,
		StartTime: rootStart.UnixNano(),
		EndTime:   rootEnd.UnixNano(),
		Status:    statusString(rng),
		Tags:      map[string]string{},
	}

	spans := make([]span.Span, 0, 5)
	spans = append(spans, root)

	childCount := 1 + rng.Intn(4) // [1, 4]
	for range childCount {
		childOp := pickServiceOp(rng)
		childOffsetMs := rng.Intn(rootDurationMs + 1)
		childStart := rootStart.Add(time.Duration(childOffsetMs) * time.Millisecond)

		remainingMs := rootDurationMs - childOffsetMs
		childDurationMs := 10
		if remainingMs > 10 {
			childDurationMs = 10 + rng.Intn(remainingMs)
		}
		childEnd := childStart.Add(time.Duration(childDurationMs) * time.Millisecond)

		spans = append(spans, span.Span{
			TraceID:      traceID,
			SpanID:       uuid.New().String(),
			ParentSpanID: root.SpanID,
			Service:      childOp.service,
			Operation:    childOp.operation,
			StartTime:    childStart.UnixNano(),
			EndTime:      childEnd.UnixNano(),
			Status:       statusString(rng),
			Tags:         map[string]string{},
		})
	}

	if rng.Float64() < e.cfg.OutOfOrderProb {
		rng.Shuffle(len(spans), func(i, j int) {
			spans[i], spans[j] = spans[j], spans[i]
		})
	}

	return spans
}

// statusString returns "ok" 95% of the time, "error" 5%.
func statusString(rng *rand.Rand) string {
	if rng.Float64() < 0.95 {
		return "ok"
	}
	return "error"
}

func (e *Emitter) postSpans(ctx context.Context, spans []span.Span) (string, error) {
	payload := span.IngestRequest{Spans: spans}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal spans: %w", err)
	}

	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost,
		e.cfg.TargetURL+"/spans",
		bytes.NewReader(body),
	)
	if err != nil {
		return "", fmt.Errorf("build request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	e.requestsAttempted.Add(1)

	resp, err := e.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			e.requestsCancelled.Add(1)
		} else {
			e.requestsFailed.Add(1)
		}
		return "", fmt.Errorf("post /spans: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			e.requestsCancelled.Add(1)
		} else {
			e.requestsFailed.Add(1)
		}
		return "", fmt.Errorf("failed to read response body: %w", err)
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		e.requestsFailed.Add(1)
		return "", fmt.Errorf("post /spans: unexpected status %d", resp.StatusCode)
	}

	e.requestsSucceeded.Add(1)
	e.spansSent.Add(int64(len(spans)))
	return string(bodyBytes), nil
}
