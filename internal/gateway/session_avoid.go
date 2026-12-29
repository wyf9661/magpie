package gateway

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/yetone/magpie/internal/lazyre"
	"github.com/yetone/magpie/internal/provider"
)

const newSessionRequiredMsg = "This conversation has reached its model-turn or context limit on the available routes. Start a new session (for example /new or /compact) to continue."

// failSession is a vendor's 400 saying this conversation itself has reached
// a turn/context limit and needs /compact or a new session. It is not the
// key's or account's quota: only this session avoids that provider/account
// or key, for a bounded time, and a new session may use it at once.
const failSession = "session_limit"

// NewSessionHeader marks magpie's structured answer when every remaining
// candidate is avoided for this session by such a limit.
const NewSessionHeader = "X-Magpie-New-Session"

// writeNewSessionRequired answers with magpie's structured reason and
// header (code new_session_required) once every remaining candidate is
// avoided for this session.
func writeNewSessionRequired(w http.ResponseWriter, from provider.Protocol, msg string) int {
	w.Header().Set(NewSessionHeader, "required")
	return writeErrorSaid(w, from, http.StatusBadRequest, msg, "new_session_required", nil)
}

// How long a session stays away from a provider/account or key once it
// answered with its session limit, and how many such pairs are kept: the
// map is bounded and reclaimed, never written as a quota or context rest.
var (
	sessionAvoidTTL  = 30 * time.Minute
	sessionAvoidMost = 4096
)

type sessionAvoidKey struct {
	session string
	rest    string // stable c.restKey()
}

type sessionAvoidEntry struct {
	at    time.Time
	until time.Time
}

var sessionAvoid = struct {
	sync.Mutex
	m map[sessionAvoidKey]sessionAvoidEntry
}{m: map[sessionAvoidKey]sessionAvoidEntry{}}

func sessionAvoidKeyOf(session string, c *candidate) sessionAvoidKey {
	return sessionAvoidKey{session: session, rest: c.restKey()}
}

// sessionLimitRefused recognises only the explicit conversation-limit 400s
// (Keyruo, Pirten, OmniAi and their kin), never a daily quota, a turns-per-
// minute limit, a real context-window overflow or a request-shape/policy
// refusal.
func sessionLimitRefused(status int, body []byte) bool {
	if status != 400 {
		return false
	}
	if _, refused := policyRefusal(body); refused {
		return false
	}
	w := wordsOf(body)
	if tooLong(status, string(w)) || overflowed(status, w) || sessionContextOverflow.Match(w) || minuteWords.Match(w) || minuteRate(w) {
		return false
	}
	if !sessionHint.Match(w) || !sessionNewHint.Match(w) {
		return false
	}
	if sessionTurnLimitWords.Match(w) {
		return true
	}
	return sessionContextNear.Match(w)
}

var (
	sessionHint = lazyre.New(`(?i)当前会话|本会话|这个会话|该会话|this (?:conversation|session)|the (?:conversation|session)|会话`)
	// sessionNewHint: the refusal tells the user how to go on.
	sessionNewHint = lazyre.New(`(?i)/new\b|/compact\b|新开会话|新会话|新对话|start (?:a )?new (?:session|conversation)|new (?:session|conversation)|open (?:a )?new (?:session|conversation)`)
	// sessionTurnLimitWords: a conversation/session turn count met its cap.
	sessionTurnLimitWords = lazyre.New(`(?i)(?:conversation|session)[^\n]{0,120}(?:reached|hit|exceeded|at)[^\n]{0,80}(?:model\s+)?(?:turns?|轮|回合)(?:[^\n]{0,80}(?:上限|limit|maximum|max\b))?|(?:当前|本)?会话[^\n]{0,80}(?:模型)?(?:已回复|已达|达到|超过)[^\n]{0,40}(?:轮|回合)[^\n]{0,40}(?:上限|限制)|session_turn_limit_exceeded`)
	// sessionContextNear: a session near a context threshold that asks for a
	// new session (OmniAi's 250K notice), not a model-window overflow.
	sessionContextNear     = lazyre.New(`(?i)250\s*k|near\s+(?:the\s+)?(?:context|window|token)|接近[^\n]{0,16}(?:250|上下文|窗口|上限)|即将达到|approaching`)
	sessionContextOverflow = lazyre.New(`(?i)context_length_exceeded|context window (?:is )?(?:full|exceeded)|maximum context length|prompt (?:is )?too long|上下文[^\n]{0,8}(?:超出|超过|超长)|超出[^\n]{0,8}上下文`)
)

// sessionAvoidedAt says session must not ask c now, reclaiming the entry if
// its TTL has passed.
func sessionAvoidedAt(session string, c *candidate, now time.Time) bool {
	if session == "" || c == nil {
		return false
	}
	k := sessionAvoidKeyOf(session, c)
	sessionAvoid.Lock()
	e, ok := sessionAvoid.m[k]
	if ok && !now.Before(e.until) {
		delete(sessionAvoid.m, k)
		ok = false
	}
	sessionAvoid.Unlock()
	return ok
}

func sessionAvoided(session string, c *candidate) bool {
	return sessionAvoidedAt(session, c, time.Now())
}

// noteSessionAvoided records the session-limit avoidance for c's stable
// restKey, deduping and reclaiming expired entries; the map stays bounded
// by sessionAvoidMost (oldest entry evicted when full).
func noteSessionAvoided(session string, c *candidate, now time.Time) {
	if session == "" || c == nil {
		return
	}
	k := sessionAvoidKeyOf(session, c)
	sessionAvoid.Lock()
	defer sessionAvoid.Unlock()
	for key, e := range sessionAvoid.m {
		if !now.Before(e.until) {
			delete(sessionAvoid.m, key)
		}
	}
	if _, ok := sessionAvoid.m[k]; !ok && len(sessionAvoid.m) >= sessionAvoidMost {
		var old sessionAvoidKey
		var oldAt time.Time
		for key, e := range sessionAvoid.m {
			if oldAt.IsZero() || e.at.Before(oldAt) {
				old, oldAt = key, e.at
			}
		}
		delete(sessionAvoid.m, old)
	}
	sessionAvoid.m[k] = sessionAvoidEntry{at: now, until: now.Add(sessionAvoidTTL)}
}

// dropSessionAvoided removes the session-avoided candidates from cs, and
// from ws in step when ws is aligned with cs (the trace's rows).
func dropSessionAvoided(session string, cs []candidate, ws []Weighed) (out []candidate, outW []Weighed, dropped bool) {
	aligned := len(ws) == len(cs)
	for i := range cs {
		if sessionAvoided(session, &cs[i]) {
			dropped = true
			continue
		}
		out = append(out, cs[i:i+1]...)
		if aligned {
			outW = append(outW, ws[i:i+1]...)
		}
	}
	if !dropped {
		return cs, ws, false
	}
	return out, outW, true
}

// dropSessionAvoidedWeighed is dropSessionAvoided for a left/order list
// that is only rows: it matches the rows of the session's avoided
// provider/accounts by their rest key spelling.
func dropSessionAvoidedWeighed(session string, ws []Weighed) ([]Weighed, bool) {
	if session == "" {
		return ws, false
	}
	sessionAvoid.Lock()
	keys := make(map[string]bool)
	for k := range sessionAvoid.m {
		if k.session == session && time.Now().Before(sessionAvoid.m[k].until) {
			keys[k.rest] = true
		}
	}
	sessionAvoid.Unlock()
	if len(keys) == 0 {
		return ws, false
	}
	keyOf := func(w Weighed) string {
		if w.Kind == "account" && w.User != "" {
			return w.Provider + "@" + strings.ToLower(w.User)
		}
		return w.ID
	}
	out := make([]Weighed, 0, len(ws))
	for _, w := range ws {
		if keys[keyOf(w)] {
			continue
		}
		out = append(out, w)
	}
	return out, len(out) != len(ws)
}
