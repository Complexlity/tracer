package verifier

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/benx421/traced/emitter/internal/emitter"
	"github.com/benx421/traced/emitter/internal/span"
)

func testTraceServer(t *testing.T, cutoff time.Time, traces []span.TraceSummary, traceSpans map[string][]span.Span) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/traces", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Trace-Cutoff-Nanos", strconv.FormatInt(cutoff.UnixNano(), 10))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		end := offset + limit
		if end > len(traces) {
			end = len(traces)
		}
		var page []span.TraceSummary
		if offset < len(traces) {
			page = traces[offset:end]
		}
		_ = json.NewEncoder(w).Encode(struct {
			Traces []span.TraceSummary `json:"traces"`
			Total  int                 `json:"total"`
		}{Traces: page, Total: len(traces)})
	})
	mux.HandleFunc("/traces/", func(w http.ResponseWriter, r *http.Request) {
		id := r.URL.Path[len("/traces/"):]
		spans, ok := traceSpans[id]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(struct {
			Spans []span.Span `json:"spans"`
		}{Spans: spans})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func TestRunDoesNotTreatUnrelatedTracesAsExpected(t *testing.T) {
	cutoff := time.Now()
	server := testTraceServer(t, cutoff, []span.TraceSummary{
		{TraceID: "unrelated", SpanCount: 1},
	}, nil)
	records := map[string]emitter.SentRecord{
		"expected": {
			TraceStartAt: cutoff.Add(time.Second),
			SpanCount:    1,
		},
	}

	summary, err := New(server.URL, records).Run()
	if err != nil {
		t.Fatal(err)
	}
	if summary.Passed || summary.Expected != 1 || summary.Found != 0 || summary.Missing != 1 {
		t.Fatalf("unexpected verification summary: %+v", summary)
	}
}

func TestRunUsesAPIWindowCutoffAndFetchesAllPages(t *testing.T) {
	cutoff := time.Now().UTC().Truncate(time.Nanosecond)
	const expectedID = "expected-on-last-page"
	traces := make([]span.TraceSummary, 1000)
	for i := range traces {
		traces[i] = span.TraceSummary{TraceID: fmt.Sprintf("unrelated-%04d", i), SpanCount: 1}
	}
	traces = append(traces, span.TraceSummary{TraceID: expectedID, SpanCount: 1})
	server := testTraceServer(t, cutoff, traces, map[string][]span.Span{
		expectedID: {{TraceID: expectedID, SpanID: "span-1"}},
	})
	records := map[string]emitter.SentRecord{
		expectedID: {
			TraceStartAt: cutoff,
			SpanCount:    1,
		},
		"aged-out": {
			TraceStartAt: cutoff.Add(-time.Nanosecond),
			SpanCount:    1,
		},
	}

	summary, err := New(server.URL, records).Run()
	if err != nil {
		t.Fatal(err)
	}
	if !summary.Passed || summary.Expected != 1 || summary.Found != 1 || summary.Missing != 0 {
		t.Fatalf("unexpected verification summary: %+v", summary)
	}
}

func TestRunCountsSummarySpanMismatch(t *testing.T) {
	cutoff := time.Now()
	const traceID = "trace-with-wrong-count"
	server := testTraceServer(t, cutoff, []span.TraceSummary{
		{TraceID: traceID, SpanCount: 2},
	}, map[string][]span.Span{
		traceID: {
			{TraceID: traceID, SpanID: "span-1"},
			{TraceID: traceID, SpanID: "span-2"},
		},
	})
	records := map[string]emitter.SentRecord{
		traceID: {
			TraceStartAt: cutoff.Add(time.Second),
			SpanCount:    3,
		},
	}

	summary, err := New(server.URL, records).Run()
	if err != nil {
		t.Fatal(err)
	}
	if summary.Passed || summary.Found != 1 || summary.Missing != 0 || summary.SpanMismatches != 1 {
		t.Fatalf("unexpected verification summary: %+v", summary)
	}
}
