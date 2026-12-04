package emitter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/benx421/traced/emitter/internal/span"
)

func TestPostSpansTracksRequestOutcomes(t *testing.T) {
	tests := []struct {
		name         string
		status       int
		wantErr      bool
		wantSuccess  int64
		wantFailed   int64
		wantCanceled int64
		wantSpans    int64
		cancel       bool
	}{
		{
			name:        "accepted",
			status:      http.StatusAccepted,
			wantSuccess: 1,
			wantSpans:   2,
		},
		{
			name:       "rejected",
			status:     http.StatusServiceUnavailable,
			wantErr:    true,
			wantFailed: 1,
		},
		{
			name:         "cancelled",
			status:       http.StatusAccepted,
			wantErr:      true,
			wantCanceled: 1,
			cancel:       true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
			}))
			defer target.Close()

			e := New(Config{TargetURL: target.URL})
			ctx := context.Background()
			if tt.cancel {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			_, err := e.postSpans(ctx, []span.Span{{}, {}})
			if (err != nil) != tt.wantErr {
				t.Fatalf("postSpans() error = %v, wantErr %v", err, tt.wantErr)
			}

			got := e.Stats()
			if got.RequestsAttempted != 1 ||
				got.RequestsSucceeded != tt.wantSuccess ||
				got.RequestsFailed != tt.wantFailed ||
				got.RequestsCancelled != tt.wantCanceled ||
				got.SpansSent != tt.wantSpans {
				t.Fatalf("Stats() = %+v, want attempted=1 succeeded=%d failed=%d cancelled=%d spans=%d",
					got, tt.wantSuccess, tt.wantFailed, tt.wantCanceled, tt.wantSpans)
			}
		})
	}
}
