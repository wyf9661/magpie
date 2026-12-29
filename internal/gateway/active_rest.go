package gateway

import (
	"net/http"
	"time"
)

// activeFailureResting says c is actively resting from a failOther 5xx
// backoff (a plain outage rest, not the overload ladder) or from a
// definite quota 403. While another candidate is still available such a
// member must not be asked through its rest: it is skipped (and affinity
// must not force it first). With no alternative left, existing single
// candidate / probe semantics remain.
func activeFailureRestingAt(c *candidate, now time.Time) bool {
	if c == nil {
		return false
	}
	r, ok := c.resting()
	if !ok || r.there || !now.Before(r.asksAt(now)) {
		return false
	}
	switch {
	case r.Why == failOther && r.Status >= http.StatusInternalServerError && r.Status < 600 && r.Status != http.StatusServiceUnavailable && r.By == "backoff":
		return true
	case r.Why == failQuota && r.Status == http.StatusForbidden && r.By != "off":
		return true
	}
	return false
}

func activeFailureResting(c *candidate) bool { return activeFailureRestingAt(c, time.Now()) }

// willBackoffRest says a failed last candidate's own failure is the plain
// failOther 5xx backoff rest: it must not be added to busyNow/replan as a
// busy member to ask over and over inside patience. Overload/demand and
// model/session refusals keep their own semantics.
func willBackoffRest(c *candidate, status int, header http.Header, body []byte) bool {
	if c != nil && (c.p.NoFailRest() || c.off) {
		return false
	}
	if status < 500 || status >= 600 || status == http.StatusServiceUnavailable || failure(status, body) != failOther {
		return false
	}
	if overloadedFailure(c, status, header, body) || demandRefused(status, wordsOf(body)) || queued(body) ||
		modelRefused(status, body) || sessionLimitRefused(status, body) || protectionRefused(status, body) {
		return false
	}
	return true
}
