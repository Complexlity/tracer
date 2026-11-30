package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/benx421/traced/emitter/internal/emitter"
)

func newTriggerHandler(e *emitter.Emitter) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/trigger", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}

		result, str, err := e.EmitOnce(r.Context())
		if err != nil {
			slog.Warn("trigger failed", "err", err)
			http.Error(w, fmt.Sprintf("failed to forward spans: %v", err), http.StatusBadGateway)
			return
		}

		slog.Info("trigger sent", "trace_id", result.TraceID, "spans", result.SpanCount, "result", str)
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(result); err != nil {
			slog.Error("write trigger response", "err", err)
		}
	})
	return mux
}

func runTriggerServer(addr string, e *emitter.Emitter) error {
	server := &http.Server{
		Addr:              addr,
		Handler:           newTriggerHandler(e),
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
