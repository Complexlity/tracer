package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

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

	handler := newTriggerHandler(emitter.New(emitter.Config{
		TargetURL:      target.URL,
		OutOfOrderProb: 0,
	}))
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
	handler := newTriggerHandler(emitter.New(emitter.Config{}))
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

	handler := newTriggerHandler(emitter.New(emitter.Config{TargetURL: target.URL}))
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/trigger", nil))

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("trigger status = %d, want %d", recorder.Code, http.StatusBadGateway)
	}
	if !strings.Contains(recorder.Body.String(), "unexpected status 503") {
		t.Fatalf("trigger error = %q, want target failure detail", recorder.Body.String())
	}
}
