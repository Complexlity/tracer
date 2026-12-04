package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/benx421/traced/emitter/internal/emitter"
	"github.com/benx421/traced/emitter/internal/verifier"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	target := flag.String("target", envString("TARGET_URL", "http://localhost:8080"),
		"Base URL of the Traced API (env: TARGET_URL)")

	workers := flag.Int("workers", envInt("WORKERS", 20),
		"Number of concurrent worker goroutines (env: WORKERS)")

	duration := flag.Duration("duration", envDuration("DURATION", 60*time.Second),
		"Total run duration, e.g. 60s, 5m (env: DURATION)")

	window := flag.Int("window", envInt("WINDOW_SECONDS", 30),
		"Rolling-window size in seconds, must match the API config (env: WINDOW_SECONDS)")

	disorder := flag.Float64("disorder", envFloat("OUT_OF_ORDER_PROB", 0.3),
		"Probability [0,1) of shuffling spans within a batch (env: OUT_OF_ORDER_PROB)")

	batch := flag.Int("batch", envInt("BATCH_SIZE", 10),
		"Maximum spans per ingest request (env: BATCH_SIZE)")

	verify := flag.Bool("verify", envBool("VERIFY", true),
		"Run the post-emission verifier when done (env: VERIFY)")

	rate := flag.Float64("rate", envFloat("RATE_PER_WORKER", 5),
		"Average requests/second per worker (env: RATE_PER_WORKER)")

	listenAddr := flag.String("listen", envString("EMITTER_LISTEN_ADDR", ""),
		"Serve an on-demand trigger endpoint at this address instead of running the load test")

	flag.Usage = func() {
		fmt.Fprintf(os.Stderr, "Usage: emitter [flags]\n\n")
		flag.PrintDefaults()
	}

	flag.Parse()

	slog.Info("starting",
		"target", *target,
		"workers", *workers,
		"rate_per_worker", *rate,
		"duration", *duration,
		"window_sec", *window,
		"disorder", *disorder,
		"batch", *batch,
		"verify", *verify,
	)

	cfg := emitter.Config{
		TargetURL:      *target,
		Workers:        *workers,
		Duration:       *duration,
		WindowSeconds:  *window,
		OutOfOrderProb: *disorder,
		BatchSize:      *batch,
		Verify:         *verify,
		RatePerWorker:  *rate,
	}

	e := emitter.New(cfg)

	if *listenAddr != "" {
		return runTriggerServer(*listenAddr, cfg)
	}

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	if err := e.Run(ctx); err != nil {
		return fmt.Errorf("emitter run: %w", err)
	}

	if *verify {
		v := verifier.New(*target, e.Sent())
		summary, err := v.Run()
		if err != nil {
			return err
		}
		slog.Info("verification summary",
			"expected", summary.Expected,
			"found", summary.Found,
			"missing", summary.Missing,
			"span_mismatches", summary.SpanMismatches)
		if !summary.Passed {
			return fmt.Errorf("verification failed")
		}
	}

	return nil
}

func envString(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envFloat(key string, def float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
