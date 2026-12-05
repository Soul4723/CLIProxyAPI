package helps

import (
	"net/http"
	"testing"
	"time"
)

func TestGoogleQuotaExhaustionAntigravityEnvelopesAndTimestamps(t *testing.T) {
	now := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	resetAt := now.Add(2*time.Hour + 15*time.Minute + 30*time.Second)

	const directMessageBody = `{"error":{"code":429,"message":"Individual quota reached. You have exhausted your capacity on this model. Resets in 3h40m39s.","status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED","domain":"cloudcode-pa.googleapis.com","metadata":{"model":"gemini-4-neon-high"}}]}}`
	arrayWrappedBody := `[` + directMessageBody + `]`
	responseWrappedBody := `{"response":` + directMessageBody + `}`
	timestampOnlyBody := `{"error":{"code":429,"message":"Quota exhausted.","status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"QUOTA_EXHAUSTED","domain":"cloudcode-pa.googleapis.com","metadata":{"model":"gemini-4-neon-high","quotaResetTimeStamp":"` + resetAt.Format(time.RFC3339) + `"}}]}}`
	rateLimitBody := `{"error":{"code":429,"message":"Too many requests. Resets in 10s.","status":"RESOURCE_EXHAUSTED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"RATE_LIMIT_EXCEEDED","domain":"cloudcode-pa.googleapis.com"}]}}`

	cases := []struct {
		name          string
		body          string
		wantExhausted bool
		wantDelay     time.Duration
	}{
		{
			name:          "direct_resets_in_message",
			body:          directMessageBody,
			wantExhausted: true,
			wantDelay:     3*time.Hour + 40*time.Minute + 39*time.Second,
		},
		{
			name:          "array_wrapped_envelope",
			body:          arrayWrappedBody,
			wantExhausted: true,
			wantDelay:     3*time.Hour + 40*time.Minute + 39*time.Second,
		},
		{
			name:          "response_wrapped_envelope",
			body:          responseWrappedBody,
			wantExhausted: true,
			wantDelay:     3*time.Hour + 40*time.Minute + 39*time.Second,
		},
		{
			name:          "quota_reset_timestamp_fallback",
			body:          timestampOnlyBody,
			wantExhausted: true,
			wantDelay:     2*time.Hour + 15*time.Minute + 30*time.Second,
		},
		{
			name:          "rate_limit_not_quota_exhaustion",
			body:          rateLimitBody,
			wantExhausted: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exhausted, delay := GoogleQuotaExhaustion(http.StatusTooManyRequests, nil, []byte(tc.body), now)
			if exhausted != tc.wantExhausted {
				t.Fatalf("GoogleQuotaExhaustion exhausted = %v, want %v", exhausted, tc.wantExhausted)
			}
			if !tc.wantExhausted {
				return
			}
			if delay == nil || *delay != tc.wantDelay {
				t.Fatalf("GoogleQuotaExhaustion delay = %v, want %v", delay, tc.wantDelay)
			}
		})
	}

	// Verify ParseRetryDelayWithHeaders also parses both "Resets in ..." and RFC3339 quotaResetTimeStamp.
	if got, err := ParseRetryDelayWithHeaders(nil, []byte(directMessageBody), now); err != nil || got == nil || *got != 3*time.Hour+40*time.Minute+39*time.Second {
		t.Fatalf("ParseRetryDelayWithHeaders(Resets in) = (%v, %v), want 3h40m39s", got, err)
	}
	gotTS, errTS := ParseRetryDelayWithHeaders(nil, []byte(timestampOnlyBody), now)
	if errTS != nil || gotTS == nil || *gotTS != 2*time.Hour+15*time.Minute+30*time.Second {
		t.Fatalf("ParseRetryDelayWithHeaders(quotaResetTimeStamp) = (%v, %v), want 2h15m30s", gotTS, errTS)
	}
}
