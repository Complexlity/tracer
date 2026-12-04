package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/benx421/traced/emitter/internal/emitter"
	"github.com/benx421/traced/emitter/internal/verifier"
)

// startConfig holds the optional overrides accepted by POST /start. Any omitted
// field falls back to the base configuration loaded from env/CLI flags.
type startConfig struct {
	Target   *string  `json:"target"`
	Workers  *int     `json:"workers"`
	Rate     *float64 `json:"rate"`
	Duration *string  `json:"duration"`
	Window   *int     `json:"window"`
	Disorder *float64 `json:"disorder"`
	Batch    *int     `json:"batch"`
	Verify   *bool    `json:"verify"`
}

// verifySummary is the JSON-safe view of a verifier.Summary.
type verifySummary struct {
	Passed         bool   `json:"passed"`
	Expected       int    `json:"expected"`
	Found          int    `json:"found"`
	Missing        int    `json:"missing"`
	SpanMismatches int    `json:"span_mismatches"`
	Error          string `json:"error,omitempty"`
}

// triggerServer serves the on-demand HTTP control plane for the emitter.
// It owns a single mutable "current" emitter so that /start and /stop can be
// called repeatedly with different configurations.
type triggerServer struct {
	baseCfg   emitter.Config
	controlMu sync.Mutex
	mu        sync.Mutex
	e         *emitter.Emitter // currently running emitter, or nil
	cfg       emitter.Config   // configuration of the currently running emitter
	lastStats emitter.Stats
}

func newTriggerHandler(baseCfg emitter.Config) http.Handler {
	mux := http.NewServeMux()
	s := &triggerServer{baseCfg: baseCfg}

	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	mux.HandleFunc("/trigger", s.handleTrigger)
	mux.HandleFunc("/start", s.handleStart)
	mux.HandleFunc("/stop", s.handleStop)
	mux.HandleFunc("/status", s.handleStatus)
	mux.HandleFunc("/verify", s.handleVerify)

	return mux
}

// handleTrigger POST /trigger sends one synthetic trace using the base config.
func (s *triggerServer) handleTrigger(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	e := emitter.New(s.baseCfg)
	result, err := e.EmitOnce(r.Context())
	if err != nil {
		slog.Warn("trigger failed", "err", err)
		http.Error(w, fmt.Sprintf("failed to forward spans: %v", err), http.StatusBadGateway)
		return
	}

	slog.Info("trigger sent", "trace_id", result.TraceID, "spans", result.SpanCount)
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(result); err != nil {
		slog.Error("write trigger response", "err", err)
	}
}

// handleStart POST /start begins emitting spans indefinitely using the merged
// configuration. Returns 409 if the emitter is already running; call /stop
// first, then /start again with a new configuration.
func (s *triggerServer) handleStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var overrides startConfig
	if r.Body != nil {
		if err := json.NewDecoder(r.Body).Decode(&overrides); err != nil && err != io.EOF {
			http.Error(w, fmt.Sprintf("invalid request body: %v", err), http.StatusBadRequest)
			return
		}
	}

	cfg := s.mergeConfig(overrides)

	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	s.mu.Lock()
	if s.e != nil {
		s.mu.Unlock()
		http.Error(w, "emitter already running; call /stop first", http.StatusConflict)
		return
	}
	e := emitter.New(cfg)
	s.e = e
	s.cfg = cfg
	s.lastStats = emitter.Stats{}
	s.mu.Unlock()

	// Start runs indefinitely until e.Stop() is called (or the duration elapses).
	go e.Start(context.Background())

	if cfg.Duration > 0 {
		go s.autoStopAfter(cfg.Duration)
	}

	slog.Info("emitter started via /start",
		"workers", cfg.Workers,
		"rate_per_worker", cfg.RatePerWorker,
		"duration", cfg.Duration,
		"verify", cfg.Verify,
	)

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]any{
		"status": "started",
		"config": cfg,
	}); err != nil {
		slog.Error("write start response", "err", err)
	}
}

// autoStopAfter stops the emitter (and runs the verifier if enabled) once the
// configured duration has elapsed, so a timed stress run finishes on its own.
func (s *triggerServer) autoStopAfter(d time.Duration) {
	<-time.After(d)
	s.stop()
}

// handleStop POST /stop halts emission and, if verification is enabled, runs
// the verifier against what was sent and reports the outcome.
func (s *triggerServer) handleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	summary, stats, err := s.stop()
	if err != nil {
		slog.Warn("stop failed", "err", err)
		http.Error(w, fmt.Sprintf("failed to stop emitter: %v", err), http.StatusBadRequest)
		return
	}

	resp := map[string]any{"status": "stopped", "stats": stats}
	if summary != nil {
		resp["verify"] = summary
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(resp); err != nil {
		slog.Error("write stop response", "err", err)
	}
}

// stop halts the current emitter (if any) and optionally verifies what was
// sent. It is safe to call when not running; the second caller is a no-op.
func (s *triggerServer) stop() (*verifySummary, emitter.Stats, error) {
	s.controlMu.Lock()
	defer s.controlMu.Unlock()

	s.mu.Lock()
	e := s.e
	cfg := s.cfg
	s.mu.Unlock()

	if e == nil {
		s.mu.Lock()
		stats := s.lastStats
		s.mu.Unlock()
		return nil, stats, nil
	}

	e.Stop()
	stats := e.Stats()
	s.mu.Lock()
	s.lastStats = stats
	s.e = nil
	s.cfg = emitter.Config{}
	s.mu.Unlock()
	slog.Info("emitter stopped")

	var summary *verifySummary
	if cfg.Verify {
		sum, err := s.runVerify(cfg, e)
		if err != nil {
			slog.Warn("verification failed", "err", err)
			summary = &verifySummary{
				Passed:         sum.Passed,
				Expected:       sum.Expected,
				Found:          sum.Found,
				Missing:        sum.Missing,
				SpanMismatches: sum.SpanMismatches,
				Error:          err.Error(),
			}
		} else {
			summary = &verifySummary{
				Passed:         sum.Passed,
				Expected:       sum.Expected,
				Found:          sum.Found,
				Missing:        sum.Missing,
				SpanMismatches: sum.SpanMismatches,
				Error:          sum.Error,
			}
		}
	}
	return summary, stats, nil
}

// runVerify builds a verifier from the emitter's config and sent snapshot and
// executes a single verification pass.
func (s *triggerServer) runVerify(cfg emitter.Config, e *emitter.Emitter) (verifier.Summary, error) {
	v := verifier.New(cfg.TargetURL, e.Sent())
	return v.Run()
}

// handleStatus GET /status reports whether the emitter is currently running.
func (s *triggerServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.Header().Set("Allow", http.MethodGet)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	s.mu.Lock()
	e := s.e
	stats := s.lastStats
	s.mu.Unlock()
	running := e != nil && e.IsRunning()
	if e != nil {
		stats = e.Stats()
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]any{
		"running": running,
		"stats":   stats,
	}); err != nil {
		slog.Error("write status response", "err", err)
	}
}

// handleVerify POST /verify runs a one-off verification against the currently
// running (or most recently stopped) emitter's sent snapshot.
func (s *triggerServer) handleVerify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	s.mu.Lock()
	e := s.e
	cfg := s.cfg
	s.mu.Unlock()
	if e == nil {
		http.Error(w, "no emitter has run yet", http.StatusBadRequest)
		return
	}

	sum, err := s.runVerify(cfg, e)
	if err != nil {
		slog.Warn("verify failed", "err", err)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(verifySummary{Error: err.Error()})
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(verifySummary{
		Passed:         sum.Passed,
		Expected:       sum.Expected,
		Found:          sum.Found,
		Missing:        sum.Missing,
		SpanMismatches: sum.SpanMismatches,
	}); err != nil {
		slog.Error("write verify response", "err", err)
	}
}

// mergeConfig applies per-request overrides on top of the base configuration.
// Zero/nil override values leave the base value untouched.
func (s *triggerServer) mergeConfig(o startConfig) emitter.Config {
	cfg := s.baseCfg
	if o.Target != nil {
		cfg.TargetURL = *o.Target
	}
	if o.Workers != nil {
		cfg.Workers = *o.Workers
	}
	if o.Rate != nil {
		cfg.RatePerWorker = *o.Rate
	}
	if o.Duration != nil {
		if d, err := time.ParseDuration(*o.Duration); err == nil {
			cfg.Duration = d
		}
	}
	if o.Window != nil {
		cfg.WindowSeconds = *o.Window
	}
	if o.Disorder != nil {
		cfg.OutOfOrderProb = *o.Disorder
	}
	if o.Batch != nil {
		cfg.BatchSize = *o.Batch
	}
	if o.Verify != nil {
		cfg.Verify = *o.Verify
	}
	return cfg
}

func runTriggerServer(addr string, baseCfg emitter.Config) error {
	server := &http.Server{
		Addr:              addr,
		Handler:           newTriggerHandler(baseCfg),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serverErr := make(chan error, 1)
	go func() {
		slog.Info("trigger server listening", "addr", addr)
		serverErr <- server.ListenAndServe()
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-serverErr:
		if !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("trigger server: %w", err)
		}
		return nil
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			return fmt.Errorf("shutdown trigger server: %w", err)
		}
		if err := <-serverErr; !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("trigger server: %w", err)
		}
		return nil
	}
}
