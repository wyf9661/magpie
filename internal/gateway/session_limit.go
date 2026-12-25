package gateway

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	sessionContextLimit = "session_context_limit"
	sessionTurnLimit    = "session_turn_limit"

	sessionRequiredHeader = "X-Magpie-Session-Required"
	sessionReasonHeader   = "X-Magpie-Session-Reason"
	sessionWindowHeader   = "X-Magpie-Session-Window"

	sessionBlockTTL = 24 * time.Hour
)

var (
	// Pirten says "当前会话上下文已接近 250K 上限" rather than the
	// usual "maximum context length" wording. Keep this classifier narrow:
	// it must not turn an ordinary 429 or a daily quota into a session hold.
	sessionContextLimitRE = regexp.MustCompile(`(?is)(?:current\s+)?(?:session|conversation|会话)[^\n。]{0,80}(?:context|上下文)[^\n。]{0,40}(?:near|接近|达到|已达|reached)[^0-9]{0,16}([0-9][0-9,]*(?:\.[0-9]+)?)\s*([kKmM]?)\s*(?:limit|上限)`)
	sessionTurnLimitRE    = regexp.MustCompile(`(?is)(?:current\s+)?(?:session|conversation|会话)[^\n。]{0,60}(?:reached|hit|已达)[^0-9]{0,16}([0-9]+)\s*(?:model\s+)?(?:turns?|rounds?|轮)[^\n。]{0,16}(?:limit|max|上限)`)
	sessionTurnNewRE      = regexp.MustCompile(`(?is)(?:current\s+)?(?:session|conversation|会话)[^\n。]{0,60}(?:reached|hit|已达)[^0-9]{0,16}([0-9]+)\s*(?:model\s+)?(?:turns?|rounds?|轮)[^\n。]{0,120}(?:/compact|/new|new session|start a new session|新开会话|压缩上下文)`)
	sessionRateLimitRE    = regexp.MustCompile(`(?i)rate.?limit|retry[- ]after|try again later|(?:tokens?|requests?)\s+per[- ]\s*(?:second|minute|hour|day|week|month)|per[- ]\s*(?:second|minute|hour|day|week|month)`)
)

// sessionLimitReason classifies only a provider's explicit current-session
// ceiling. The returned window is a context ceiling in tokens, or zero for a
// turn ceiling. Daily quotas and ordinary rate limits deliberately return no
// reason: those belong to the normal provider/account rest logic.
func sessionLimitReason(status int, body []byte) (reason string, window int) {
	if status < 400 || status >= 500 {
		return "", 0
	}
	text := string(body)
	if sessionRateLimitRE.MatchString(text) {
		return "", 0
	}
	if m := sessionContextLimitRE.FindStringSubmatch(text); len(m) > 2 {
		return sessionContextLimit, scaledSessionNumber(m[1], m[2])
	}
	if sessionTurnLimitRE.MatchString(text) || sessionTurnNewRE.MatchString(text) {
		return sessionTurnLimit, 0
	}
	return "", 0
}

func scaledSessionNumber(raw, suffix string) int {
	value, err := strconv.ParseFloat(strings.ReplaceAll(raw, ",", ""), 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
		return 0
	}
	factor := 1.0
	switch strings.ToLower(suffix) {
	case "k":
		factor = 1_000
	case "m":
		factor = 1_000_000
	}
	value *= factor
	if value > float64(math.MaxInt) {
		return 0
	}
	return int(math.Round(value))
}

func sessionRequiredMessage(reason string, window int) string {
	switch reason {
	case sessionContextLimit:
		if window > 0 {
			return fmt.Sprintf("new session required: the provider conversation reached its %d-token context limit; start a new session", window)
		}
		return "new session required: the provider conversation reached its context limit; start a new session"
	case sessionTurnLimit:
		return "new session required: the provider conversation reached its turn limit; start a new session"
	default:
		return "new session required: this provider session cannot accept another turn; start a new session"
	}
}

type sessionRouteBlock struct {
	at     time.Time
	reason string
	window int
}

type sessionRouteBlocks struct {
	mu sync.Mutex
	m  map[string]sessionRouteBlock
}

func sessionRouteKey(session string, c candidate) string {
	return session + "\x00" + c.restKey()
}

func (b *sessionRouteBlocks) pruneLocked(now time.Time) {
	for key, entry := range b.m {
		if now.Sub(entry.at) > sessionBlockTTL {
			delete(b.m, key)
		}
	}
}

func (b *sessionRouteBlocks) mark(session string, c candidate, reason string, window int) {
	if session == "" || reason == "" {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil {
		b.m = make(map[string]sessionRouteBlock)
	}
	now := time.Now()
	b.pruneLocked(now)
	b.m[sessionRouteKey(session, c)] = sessionRouteBlock{at: now, reason: reason, window: window}
}

func (b *sessionRouteBlocks) get(session string, c candidate) (sessionRouteBlock, bool) {
	if session == "" {
		return sessionRouteBlock{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil {
		return sessionRouteBlock{}, false
	}
	now := time.Now()
	key := sessionRouteKey(session, c)
	entry, ok := b.m[key]
	if !ok {
		return sessionRouteBlock{}, false
	}
	if now.Sub(entry.at) > sessionBlockTTL {
		delete(b.m, key)
		return sessionRouteBlock{}, false
	}
	// A live conversation keeps its session hold alive while it is observed.
	entry.at = now
	b.m[key] = entry
	return entry, true
}

func (b *sessionRouteBlocks) sweep() {
	b.mu.Lock()
	if len(b.m) > 0 {
		b.pruneLocked(time.Now())
	}
	b.mu.Unlock()
}

func (b *sessionRouteBlocks) hasAny() bool {
	b.mu.Lock()
	n := len(b.m)
	b.mu.Unlock()
	return n > 0
}

func (b *sessionRouteBlocks) maybeSweep(nowNanos, intervalNanos int64, ttl time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.m) == 0 {
		return
	}
	if ttl <= 0 {
		ttl = sessionBlockTTL
	}
	now := time.Unix(0, nowNanos)
	for key, entry := range b.m {
		if now.Sub(entry.at) > ttl {
			delete(b.m, key)
		}
	}
}

func (b *sessionRouteBlocks) clear() {
	b.mu.Lock()
	b.m = nil
	b.mu.Unlock()
}

// sweepOldSessionBlocks drops idle session state without touching live holds.
// The request path never scans the whole map; a bounded periodic sweep keeps
// one-off session ids from leaving an unbounded set on a long-lived gateway.
func (s *Server) sweepOldSessionBlocks() {
	s.sessionBlocks.sweep()
}

func (s *Server) sweepOldSessionBlocksEvery(interval time.Duration) {
	if interval <= 0 {
		interval = time.Hour
	}
	// No long-lived goroutine is started for a Server that may live only for
	// tests. A sweep happens on request admission at this interval.
	s.sessionSweepNanos.Store(int64(interval))
}

func (s *Server) maybeSweepOldSessionBlocks() {
	if !s.sessionBlocks.hasAny() {
		return
	}
	interval := s.sessionSweepNanos.Load()
	if interval <= 0 {
		interval = int64(time.Hour)
	}
	now := time.Now().UnixNano()
	last := s.sessionSweepChecked.Load()
	if last != 0 && now-last < interval {
		return
	}
	if !s.sessionSweepChecked.CompareAndSwap(last, now) {
		return
	}
	s.sessionBlocks.maybeSweep(now, interval, sessionBlockTTL)
}

func (s *Server) filterSessionRoutes(session string, cands []candidate, pl planned) ([]candidate, planned, int, sessionRouteBlock) {
	if session == "" {
		return cands, pl, 0, sessionRouteBlock{}
	}
	blocked := 0
	var first sessionRouteBlock
	cands, pl = candsWithout(cands, pl, func(c candidate) bool {
		entry, ok := s.sessionBlocks.get(session, c)
		if !ok {
			return false
		}
		blocked++
		if first.reason == "" {
			first = entry
		}
		return true
	})
	return cands, pl, blocked, first
}

func (s *Server) filterSessionList(session string, cands []candidate) []candidate {
	if session == "" {
		return cands
	}
	return slicesDeleteFunc(cands, func(c candidate) bool {
		_, ok := s.sessionBlocks.get(session, c)
		return ok
	})
}

func (s *Server) filterSessionWeighted(session string, cands []candidate, weights []Weighed) ([]candidate, []Weighed) {
	if session == "" {
		return cands, weights
	}
	out := make([]candidate, 0, len(cands))
	outW := make([]Weighed, 0, len(weights))
	for i, c := range cands {
		if _, blocked := s.sessionBlocks.get(session, c); blocked {
			continue
		}
		out = append(out, c)
		if i < len(weights) {
			outW = append(outW, weights[i])
		}
	}
	return out, outW
}

// stays independent of the repository's Go version-specific helper usage.
func slicesDeleteFunc[T any](in []T, deleteIf func(T) bool) []T {
	out := make([]T, 0, len(in))
	for _, value := range in {
		if !deleteIf(value) {
			out = append(out, value)
		}
	}
	return out
}
