package verifier

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"time"

	"github.com/benx421/traced/emitter/internal/emitter"
	"github.com/benx421/traced/emitter/internal/span"
)

const tracePageSize = 1000

type Summary struct {
	Passed         bool   `json:"passed"`
	Expected       int    `json:"expected"`
	Found          int    `json:"found"`
	Missing        int    `json:"missing"`
	SpanMismatches int    `json:"span_mismatches"`
	Error          string `json:"error,omitempty"`
}

type Verifier struct {
	targetURL string
	client    *http.Client
	sent      map[string]emitter.SentRecord
}

func New(targetURL string, sent map[string]emitter.SentRecord) *Verifier {
	return &Verifier{
		targetURL: targetURL,
		client:    &http.Client{Timeout: 10 * time.Second},
		sent:      sent,
	}
}

func (v *Verifier) Run() (Summary, error) {
	foundTraces, cutoff, err := v.fetchTraces()
	if err != nil {
		return Summary{}, err
	}

	expected := make(map[string]emitter.SentRecord)
	for id, record := range v.sent {
		if record.TraceStartAt.IsZero() {
			return Summary{}, fmt.Errorf("sent trace %s has no trace start timestamp", id)
		}
		if !record.TraceStartAt.Before(cutoff) {
			expected[id] = record
		}
	}

	found := 0
	for id := range expected {
		if _, ok := foundTraces[id]; ok {
			found++
		}
	}
	missing := len(expected) - found
	mismatches := v.checkSpanCounts(expected, foundTraces)

	summary := Summary{
		Expected:       len(expected),
		Found:          found,
		Missing:        missing,
		SpanMismatches: mismatches,
		Passed:         missing == 0 && mismatches == 0,
	}
	if !summary.Passed {
		summary.Error = "verification failed"
	}
	log.Printf("verification summary expected=%d found=%d missing=%d span_mismatches=%d",
		summary.Expected, summary.Found, summary.Missing, summary.SpanMismatches)
	return summary, nil
}

func (v *Verifier) fetchTraces() (map[string]span.TraceSummary, time.Time, error) {
	found := make(map[string]span.TraceSummary)
	offset := 0
	var latestCutoff time.Time

	for {
		page, total, cutoff, err := v.fetchTracePage(offset)
		if err != nil {
			return nil, time.Time{}, err
		}
		if cutoff.After(latestCutoff) {
			latestCutoff = cutoff
		}
		for _, trace := range page {
			found[trace.TraceID] = trace
		}
		if len(page) == 0 || offset+len(page) >= total {
			break
		}
		offset += len(page)
	}

	return found, latestCutoff, nil
}

func (v *Verifier) fetchTracePage(offset int) ([]span.TraceSummary, int, time.Time, error) {
	url := fmt.Sprintf("%s/traces?limit=%d&offset=%d", v.targetURL, tracePageSize, offset)
	resp, err := v.client.Get(url)
	if err != nil {
		return nil, 0, time.Time{}, fmt.Errorf("fetch traces: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, 0, time.Time{}, fmt.Errorf("GET %s returned HTTP %d", url, resp.StatusCode)
	}

	cutoffText := resp.Header.Get("X-Trace-Cutoff-Nanos")
	cutoffNanos, err := strconv.ParseInt(cutoffText, 10, 64)
	if err != nil {
		return nil, 0, time.Time{}, fmt.Errorf("invalid X-Trace-Cutoff-Nanos header %q: %w", cutoffText, err)
	}

	var body struct {
		Traces []span.TraceSummary `json:"traces"`
		Total  int                 `json:"total"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, 0, time.Time{}, fmt.Errorf("decode traces response: %w", err)
	}
	return body.Traces, body.Total, time.Unix(0, cutoffNanos), nil
}

func (v *Verifier) checkSpanCounts(expected map[string]emitter.SentRecord, found map[string]span.TraceSummary) int {
	mismatched := make(map[string]struct{})
	candidates := make([]string, 0, len(expected))
	for id, record := range expected {
		summary, ok := found[id]
		if !ok {
			continue
		}
		candidates = append(candidates, id)
		if summary.SpanCount != record.SpanCount {
			log.Printf("span count mismatch for trace %s: expected summary=%d found summary=%d",
				id, record.SpanCount, summary.SpanCount)
			mismatched[id] = struct{}{}
		}
	}

	if len(candidates) == 0 {
		return len(mismatched)
	}
	sampleSize := len(candidates) / 10
	if sampleSize < 1 {
		sampleSize = 1
	}
	if sampleSize > 100 {
		sampleSize = 100
	}
	for _, index := range rand.Perm(len(candidates))[:sampleSize] {
		id := candidates[index]
		actualSpans, err := v.fetchTrace(id)
		if err != nil {
			log.Printf("failed to verify spans for trace %s: %v", id, err)
			mismatched[id] = struct{}{}
			continue
		}
		if len(actualSpans) != expected[id].SpanCount {
			log.Printf("span count mismatch for trace %s: expected=%d found=%d",
				id, expected[id].SpanCount, len(actualSpans))
			mismatched[id] = struct{}{}
		}
	}
	return len(mismatched)
}

func (v *Verifier) fetchTrace(traceID string) ([]span.Span, error) {
	url := fmt.Sprintf("%s/traces/%s", v.targetURL, traceID)
	resp, err := v.client.Get(url)
	if err != nil {
		return nil, fmt.Errorf("fetch trace %s: %w", traceID, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s returned HTTP %d", url, resp.StatusCode)
	}
	var body struct {
		Spans []span.Span `json:"spans"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("decode trace %s: %w", traceID, err)
	}
	return body.Spans, nil
}
