package gateway

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/provider"
)

const (
	pirtenContextNear = "Pirten开发者计划: 当前会话上下文已接近 250K 上限，请直接新开一个会话继续（此前已完成的轮次会自动保留计入通过率）"
	pirtenTurnLimit   = "Pirten开发者计划: 当前会话已达 100 轮上限，请新开会话继续（前面已完成对话不受影响）"
)

func TestPirtenSessionLimitMessagesClassify(t *testing.T) {
	for _, tc := range []struct {
		name  string
		body  string
		kind  string
		limit int
	}{
		{"context near limit", pirtenContextNear, sessionContextLimit, 250000},
		{"context reached with thousands separator", "当前会话上下文已达到 250,000 上限", sessionContextLimit, 250000},
		{"turn limit", pirtenTurnLimit, sessionTurnLimit, 0},
		{"model turns without the word limit", "KEYRUO · api.keyruo.com: This conversation has reached 105 model turns. Run /compact to continue with a summarized context, or /new to start a new session.", sessionTurnLimit, 0},
		{"turn-rate limit is not a session ceiling", "This conversation has reached 10 turns per minute. Retry after 30 seconds.", "", 0},
		{"per-minute limit word is not a session ceiling", "This conversation has reached 10 turns per-minute limit. Retry-After: 30", "", 0},
		{"daily quota is not a session limit", "daily 100 requests limit reached; resets tomorrow", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, limit := sessionLimitReason(http.StatusBadRequest, []byte(tc.body))
			if got != tc.kind || limit != tc.limit {
				t.Fatalf("sessionLimitReason() = %q, %d; want %q, %d", got, limit, tc.kind, tc.limit)
			}
		})
	}
}

func TestPirtenSessionLimitRespectsStrictAffinity(t *testing.T) {
	fresh(t)
	var firstCalls, otherCalls int
	serveOn(t, "first", "first-key", []string{"m"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		firstCalls++
		w.Header().Set("Content-Type", "application/json")
		if firstCalls == 1 {
			io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"first"},"finish_reason":"stop"}]}`)
			return
		}
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"`+pirtenTurnLimit+`"}}`)
	}))
	serveOn(t, "other", "other-key", []string{"m"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		otherCalls++
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"other"},"finish_reason":"stop"}]}`)
	}))
	if err := provider.SaveGroup(provider.Group{
		ID: "strict-route", Name: "Strict route", Members: []string{"first/m", "other/m"}, Routing: provider.Ordered, Affinity: provider.AffinityStrict,
	}); err != nil {
		t.Fatal(err)
	}
	s := New()
	request := `{"model":"group/strict-route","messages":[{"role":"user","content":"hello"}]}`
	if code, body := postAs(t, s, "strict-session", request); code != http.StatusOK || !strings.Contains(body, "first") {
		t.Fatalf("first request: %d %s", code, body)
	}
	if code, _ := postAs(t, s, "strict-session", request); code != http.StatusBadRequest {
		t.Fatalf("strict second request: %d", code)
	}
	if otherCalls != 0 {
		t.Fatalf("strict session sent to another provider %d times", otherCalls)
	}
}

func TestPirtenTurnRate429NeverBlocksSession(t *testing.T) {
	fresh(t)
	var calls int
	serveOn(t, "rated", "rated-key", []string{"m"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		calls++
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusTooManyRequests)
		io.WriteString(w, `{"error":{"message":"This conversation has reached 10 turns per-minute limit."}}`)
	}))
	s := New()
	request := `{"model":"rated/m","messages":[{"role":"user","content":"hello"}]}`
	for range 2 {
		if code, body := postAs(t, s, "rate-session", request); code != http.StatusTooManyRequests {
			t.Fatalf("rate limit response: %d %s", code, body)
		}
	}
	if s.sessionBlocks.hasAny() || calls < 2 {
		t.Fatalf("turn-rate limit was stored as a session ceiling: calls=%d", calls)
	}
}

func TestPirtenSessionLimitFailsOverAndBlocksOnlyThatSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"context", pirtenContextNear},
		{"turns", pirtenTurnLimit},
		{"keyruo model turns", "KEYRUO · api.keyruo.com: This conversation has reached 105 model turns. Run /compact to continue with a summarized context, or /new to start a new session."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fresh(t)
			var pirtenCalls, otherCalls int
			serveOn(t, "pirten", "pirten-key", []string{"m"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.ReadAll(r.Body)
				pirtenCalls++
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				io.WriteString(w, `{"error":{"message":"`+tc.body+`"}}`)
			}))
			serveOn(t, "other", "other-key", []string{"m"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				io.ReadAll(r.Body)
				otherCalls++
				w.Header().Set("Content-Type", "application/json")
				io.WriteString(w, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"other"},"finish_reason":"stop"}]}`)
			}))
			if err := provider.SaveGroup(provider.Group{
				ID: "pirten-route", Name: "Pirten route", Members: []string{"pirten/m", "other/m"}, Routing: provider.Ordered,
			}); err != nil {
				t.Fatal(err)
			}
			s := New()
			request := `{"model":"group/pirten-route","messages":[{"role":"user","content":"hello"}]}`
			code, body := postAs(t, s, "session-a", request)
			if code != http.StatusOK || !strings.Contains(body, "other") {
				t.Fatalf("first request: %d %s", code, body)
			}
			if pirtenCalls != 1 || otherCalls != 1 {
				t.Fatalf("first request calls: Pirten=%d other=%d; want 1/1", pirtenCalls, otherCalls)
			}
			code, body = postAs(t, s, "session-a", request)
			if code != http.StatusOK || !strings.Contains(body, "other") {
				t.Fatalf("blocked-session request: %d %s", code, body)
			}
			if pirtenCalls != 1 || otherCalls != 2 {
				t.Fatalf("same session calls: Pirten=%d other=%d; want 1/2", pirtenCalls, otherCalls)
			}
			code, body = postAs(t, s, "session-b", request)
			if code != http.StatusOK || !strings.Contains(body, "other") {
				t.Fatalf("new-session request: %d %s", code, body)
			}
			if pirtenCalls != 2 || otherCalls != 3 {
				t.Fatalf("new session calls: Pirten=%d other=%d; want 2/3", pirtenCalls, otherCalls)
			}
		})
	}
}

func postWithHeaders(t *testing.T, s *Server, session, body string) (int, string, http.Header) {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(body))
	if session != "" {
		req.Header.Set("x-session-id", session)
	}
	s.Handler().ServeHTTP(rec, req)
	return rec.Code, rec.Body.String(), rec.Header()
}

func TestPirtenSessionLimitReturnsStructuredNewSessionError(t *testing.T) {
	fresh(t)
	var calls int
	serveOn(t, "pirten", "pirten-key", []string{"m"}, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		calls++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"`+pirtenTurnLimit+`"}}`)
	}))
	s := New()
	request := `{"model":"pirten/m","messages":[{"role":"user","content":"hello"}]}`
	code, _, headers := postWithHeaders(t, s, "session-a", request)
	if code != http.StatusBadRequest || calls != 1 {
		t.Fatalf("first request: code=%d calls=%d; want 400/1", code, calls)
	}
	if headers.Get(sessionRequiredHeader) != "true" || headers.Get(sessionReasonHeader) != sessionTurnLimit {
		t.Fatalf("first response headers: required=%q reason=%q", headers.Get(sessionRequiredHeader), headers.Get(sessionReasonHeader))
	}
	code, body, headers := postWithHeaders(t, s, "session-a", request)
	if code != http.StatusBadRequest || calls != 1 {
		t.Fatalf("held request: code=%d calls=%d; want 400/1", code, calls)
	}
	if headers.Get(sessionRequiredHeader) != "true" || headers.Get(sessionReasonHeader) != sessionTurnLimit {
		t.Fatalf("held response headers: required=%q reason=%q", headers.Get(sessionRequiredHeader), headers.Get(sessionReasonHeader))
	}
	if !strings.Contains(body, "new session required") {
		t.Fatalf("held response lacks new-session instruction: %s", body)
	}
}

func TestSessionRouteBlocksSweepDropsIdleState(t *testing.T) {
	var b sessionRouteBlocks
	c := candidate{rest: "a"}
	b.mark("session-1", c, sessionContextLimit, 250000)
	b.mark("session-2", c, sessionTurnLimit, 0)
	b.pruneLocked(time.Now().Add(sessionBlockTTL + time.Second))
	if _, ok := b.get("session-1", c); ok {
		t.Fatal("expired session block survived")
	}
}

func TestPirtenSessionLimitRespectsPassCodes(t *testing.T) {
	fresh(t)
	var calls int
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		calls++
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		io.WriteString(w, `{"error":{"message":"`+pirtenTurnLimit+`"}}`)
	}))
	t.Cleanup(up.Close)
	if err := provider.Save(provider.Provider{ID: "pirten", Name: "PIRTEN", Key: "k", Chat: up.URL, Models: []string{"m"}, PassCodes: "400"}); err != nil {
		t.Fatal(err)
	}
	s := New()
	request := `{"model":"pirten/m","messages":[{"role":"user","content":"hello"}]}`
	for i := 1; i <= 2; i++ {
		code, _ := postAs(t, s, "session-pass", request)
		if code != http.StatusBadRequest || calls != i {
			t.Fatalf("pass-coded request %d: code=%d calls=%d", i, code, calls)
		}
	}
}
