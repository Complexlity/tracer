package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/benx421/traced/emitter/internal/emitter"
	"github.com/benx421/traced/emitter/internal/span"
)

func TestTriggerEmitsOneTrace(t *testing.T) {
	var received span.IngestRequest
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/spans" {
			t.Errorf("unexpected target request: %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Errorf("decode spans: %v", err)
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("Spans saved"))
	}))
	defer target.Close()

	handler := newTriggerHandler(emitter.Config{
		TargetURL:      target.URL,
		OutOfOrderProb: 0,
	})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/trigger", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("trigger status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	if len(received.Spans) < 2 || len(received.Spans) > 5 {
		t.Fatalf("received %d spans, want 2 to 5", len(received.Spans))
	}

	var result emitter.TriggerResult
	if err := json.NewDecoder(recorder.Body).Decode(&result); err != nil {
		t.Fatalf("decode trigger result: %v", err)
	}
	if result.TraceID != received.Spans[0].TraceID ||
		result.SpanCount != len(received.Spans) ||
		result.Message != "Spans saved" {
		t.Fatalf("trigger result does not match sent trace: %+v", result)
	}
}

func TestTriggerRejectsNonPost(t *testing.T) {
	handler := newTriggerHandler(emitter.Config{})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/trigger", nil))

	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("trigger status = %d, want %d", recorder.Code, http.StatusMethodNotAllowed)
	}
	if recorder.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("Allow header = %q, want %q", recorder.Header().Get("Allow"), http.MethodPost)
	}
}

func TestTriggerReportsTargetFailure(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "not ready", http.StatusServiceUnavailable)
	}))
	defer target.Close()

	handler := newTriggerHandler(emitter.Config{TargetURL: target.URL})
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/trigger", nil))

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("trigger status = %d, want %d", recorder.Code, http.StatusBadGateway)
	}
	if !strings.Contains(recorder.Body.String(), "unexpected status 503") {
		t.Fatalf("trigger error = %q, want target failure detail", recorder.Body.String())
	}
}

// mockTarget records every span batch POSTed to /spans and implements the
// read endpoints the verifier calls (GET /traces and GET /traces/{id}).
type mockTarget struct {
	server    *httptest.Server
	mu        sync.Mutex
	traces    map[string][]span.Span // trace_id -> spans
	dropSpans bool
}

func newMockTarget(t *testing.T) *mockTarget {
	t.Helper()
	m := &mockTarget{traces: make(map[string][]span.Span)}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/spans":
			m.handleSpans(w, r)
		case r.Method == http.MethodGet && r.URL.Path == "/traces":
			m.handleTraces(w, r)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/traces/"):
			m.handleTrace(w, r)
		default:
			http.Error(w, "unexpected", http.StatusNotFound)
		}
	}))
	return m
}

func (m *mockTarget) handleSpans(w http.ResponseWriter, r *http.Request) {
	var req span.IngestRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	m.mu.Lock()
	if !m.dropSpans {
		for _, s := range req.Spans {
			m.traces[s.TraceID] = append(m.traces[s.TraceID], s)
		}
	}
	m.mu.Unlock()
	w.WriteHeader(http.StatusAccepted)
}

func (m *mockTarget) handleTraces(w http.ResponseWriter, r *http.Request) {
	m.mu.Lock()
	total := len(m.traces)
	summaries := make([]span.TraceSummary, 0, total)
	for id, spans := range m.traces {
		summaries = append(summaries, span.TraceSummary{
			TraceID:    id,
			SpanCount:  len(spans),
			DurationMs: 10,
			Status:     "ok",
		})
	}
	m.mu.Unlock()

	sort.Slice(summaries, func(i, j int) bool {
		return summaries[i].TraceID < summaries[j].TraceID
	})
	total = len(summaries)
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
	if limit <= 0 {
		limit = total
	}
	end := offset + limit
	if end > total {
		end = total
	}
	var page []span.TraceSummary
	if offset < total {
		page = summaries[offset:end]
	}

	w.Header().Set("X-Trace-Cutoff-Nanos", strconv.FormatInt(time.Now().Add(-time.Hour).UnixNano(), 10))
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"traces": page, "total": total})
}

func (m *mockTarget) handleTrace(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimPrefix(r.URL.Path, "/traces/")
	m.mu.Lock()
	spans, ok := m.traces[id]
	m.mu.Unlock()
	if !ok {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"spans": spans})
}

func (m *mockTarget) url() string { return m.server.URL }
func (m *mockTarget) count() int  { m.mu.Lock(); defer m.mu.Unlock(); return len(m.traces) }
func (m *mockTarget) close()      { m.server.Close() }

func serve(t *testing.T, handler http.Handler, method, path string, body io.Reader) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, path, body)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	handler.ServeHTTP(rec, req)
	return rec
}

func decodeMap(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &m); err != nil {
		t.Fatalf("decode response: %v (body: %s)", err, rec.Body.String())
	}
	return m
}

func baseTestConfig(target string) emitter.Config {
	return emitter.Config{
		TargetURL:      target,
		Workers:        2,
		RatePerWorker:  5,
		Duration:       0,
		WindowSeconds:  60,
		OutOfOrderProb: 0,
		BatchSize:      10,
		Verify:         false,
	}
}

func TestStartStopStatusFlow(t *testing.T) {
	mock := newMockTarget(t)
	defer mock.close()

	handler := newTriggerHandler(baseTestConfig(mock.url()))

	rec := serve(t, handler, "GET", "/status", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("status before start: %d", rec.Code)
	}
	if got := decodeMap(t, rec)["running"]; got != false {
		t.Fatalf("running before start = %v, want false", got)
	}

	rec = serve(t, handler, "POST", "/start", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("start status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if got := decodeMap(t, rec)["status"]; got != "started" {
		t.Fatalf("start status body = %v, want started", got)
	}

	rec = serve(t, handler, "GET", "/status", nil)
	if got := decodeMap(t, rec)["running"]; got != true {
		t.Fatalf("running after start = %v, want true", got)
	}

	rec = serve(t, handler, "POST", "/stop", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	stopResponse := decodeMap(t, rec)
	if got := stopResponse["status"]; got != "stopped" {
		t.Fatalf("stop status body = %v, want stopped", got)
	}
	stopStats, ok := stopResponse["stats"].(map[string]any)
	if !ok {
		t.Fatalf("stop response did not include stats: %v", stopResponse)
	}
	if stopStats["requests_attempted"].(float64) !=
		stopStats["requests_succeeded"].(float64)+stopStats["requests_failed"].(float64)+
			stopStats["requests_cancelled"].(float64) {
		t.Fatalf("stop stats do not reconcile request outcomes: %v", stopStats)
	}

	rec = serve(t, handler, "GET", "/status", nil)
	status := decodeMap(t, rec)
	if got := status["running"]; got != false {
		t.Fatalf("running after stop = %v, want false", got)
	}
	statusStats, ok := status["stats"].(map[string]any)
	if !ok || statusStats["requests_attempted"] != stopStats["requests_attempted"] {
		t.Fatalf("status did not retain final stats: %v", status)
	}
}

func TestStartRejectsWhenAlreadyRunning(t *testing.T) {
	mock := newMockTarget(t)
	defer mock.close()

	handler := newTriggerHandler(baseTestConfig(mock.url()))

	if rec := serve(t, handler, "POST", "/start", nil); rec.Code != http.StatusOK {
		t.Fatalf("first start status = %d, want %d", rec.Code, http.StatusOK)
	}
	if rec := serve(t, handler, "POST", "/start", nil); rec.Code != http.StatusConflict {
		t.Fatalf("second start status = %d, want %d", rec.Code, http.StatusConflict)
	}
	serve(t, handler, "POST", "/stop", nil)
}

func TestStopWhenNotRunningIsNoop(t *testing.T) {
	mock := newMockTarget(t)
	defer mock.close()

	handler := newTriggerHandler(baseTestConfig(mock.url()))

	rec := serve(t, handler, "POST", "/stop", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	resp := decodeMap(t, rec)
	if resp["status"] != "stopped" {
		t.Fatalf("stop status body = %v, want stopped", resp["status"])
	}
	if _, ok := resp["verify"]; ok {
		t.Fatalf("verify should not run when emitter was never started")
	}
}

func TestVerifyRequiresEmitter(t *testing.T) {
	mock := newMockTarget(t)
	defer mock.close()

	handler := newTriggerHandler(baseTestConfig(mock.url()))

	rec := serve(t, handler, "POST", "/verify", nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("verify status = %d, want %d", rec.Code, http.StatusBadRequest)
	}
}

func TestStartPostsSpansToTarget(t *testing.T) {
	mock := newMockTarget(t)
	defer mock.close()

	base := baseTestConfig(mock.url())
	base.Workers = 1
	base.RatePerWorker = 200
	base.BatchSize = 2
	handler := newTriggerHandler(base)

	if rec := serve(t, handler, "POST", "/start",
		strings.NewReader(`{"workers":1,"rate":200,"batch":2,"verify":false}`)); rec.Code != http.StatusOK {
		t.Fatalf("start status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	// Give the worker time to assemble and post at least one batch.
	time.Sleep(300 * time.Millisecond)

	rec := serve(t, handler, "POST", "/stop", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	if got := mock.count(); got < 1 {
		t.Fatalf("expected at least 1 trace posted to target, got %d", got)
	}
	stats, ok := decodeMap(t, rec)["stats"].(map[string]any)
	if !ok || stats["spans_sent"].(float64) == 0 {
		t.Fatalf("stop response did not include sent span stats: %v", stats)
	}
}

func TestStartWithVerifyRunsVerifierOnStop(t *testing.T) {
	mock := newMockTarget(t)
	defer mock.close()

	base := baseTestConfig(mock.url())
	base.Workers = 1
	base.RatePerWorker = 100
	base.BatchSize = 2
	base.Verify = true
	handler := newTriggerHandler(base)

	if rec := serve(t, handler, "POST", "/start",
		strings.NewReader(`{"workers":1,"rate":100,"batch":2,"verify":true,"duration":"0"}`)); rec.Code != http.StatusOK {
		t.Fatalf("start status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	time.Sleep(300 * time.Millisecond)

	rec := serve(t, handler, "POST", "/stop", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}

	resp := decodeMap(t, rec)
	verify, ok := resp["verify"].(map[string]any)
	if !ok {
		t.Fatalf("stop response did not include verify summary: %v", resp)
	}
	if verify["passed"] != true {
		t.Fatalf("verification did not pass: %v", verify)
	}
}

func TestStopRetainsCountsWhenVerificationFails(t *testing.T) {
	mock := newMockTarget(t)
	mock.dropSpans = true
	defer mock.close()

	base := baseTestConfig(mock.url())
	base.Workers = 1
	base.RatePerWorker = 100
	base.BatchSize = 2
	base.Verify = true
	handler := newTriggerHandler(base)

	if rec := serve(t, handler, "POST", "/start", nil); rec.Code != http.StatusOK {
		t.Fatalf("start status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	time.Sleep(300 * time.Millisecond)

	rec := serve(t, handler, "POST", "/stop", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("stop status = %d, want %d: %s", rec.Code, http.StatusOK, rec.Body.String())
	}
	verify, ok := decodeMap(t, rec)["verify"].(map[string]any)
	if !ok {
		t.Fatalf("stop response did not include verifier summary: %s", rec.Body.String())
	}
	if verify["passed"] != false ||
		verify["expected"].(float64) == 0 ||
		verify["found"].(float64) != 0 ||
		verify["missing"] != verify["expected"] ||
		verify["error"] != "verification failed" {
		t.Fatalf("failed verification summary lost its counts: %v", verify)
	}
}
