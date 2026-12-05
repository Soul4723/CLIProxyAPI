package helps

import (
	"net/http"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
)

// GoogleQuotaExhaustion reports whether a Google error response is a 429
// RESOURCE_EXHAUSTED whose google.rpc.ErrorInfo reason is QUOTA_EXHAUSTED, and
// when the quota returns: the retry delay in the body (including RFC3339
// quotaResetTimeStamp metadata), else a positive Retry-After header, else nil.
// RATE_LIMIT_EXCEEDED and keyword matches are not explicit quota exhaustion.
func GoogleQuotaExhaustion(statusCode int, headers http.Header, body []byte, now time.Time) (bool, *time.Duration) {
	if statusCode != http.StatusTooManyRequests {
		return false, nil
	}
	unwrapped := UnwrapGoogleRPCErrorObjectBytes(body)
	var errNode ojson.Result
	for _, path := range []string{"error", "response.error"} {
		candidate := ojson.GetBytesNoCopy(unwrapped, path)
		if candidate.Exists() && candidate.IsObject() {
			errNode = candidate
			break
		}
	}
	if !errNode.Exists() || !strings.EqualFold(strings.TrimSpace(errNode.Get("status").String()), "RESOURCE_EXHAUSTED") {
		return false, nil
	}
	exhausted := false
	for _, detail := range errNode.Get("details").Array() {
		if detail.Get("@type").String() == "type.googleapis.com/google.rpc.ErrorInfo" && strings.EqualFold(strings.TrimSpace(detail.Get("reason").String()), "QUOTA_EXHAUSTED") {
			exhausted = true
		}
	}
	if !exhausted {
		return false, nil
	}
	if delay, err := ParseRetryDelay(unwrapped); err == nil && delay != nil && *delay > 0 {
		return true, delay
	}
	if delay := parseGoogleQuotaResetTimestamp(unwrapped, now); delay != nil && *delay > 0 {
		return true, delay
	}
	if retryAt, ok := parseRetryAfterHeader(getHeaderCaseInsensitive(headers, "Retry-After"), now); ok && retryAt.After(now) {
		reset := retryAt.Sub(now)
		return true, &reset
	}
	return true, nil
}
