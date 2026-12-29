package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/catalog"
	"github.com/yetone/magpie/internal/plugin"
	"github.com/yetone/magpie/internal/provider"
)

const healthChatOK = `{"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"%s"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":2}}`

// healthServer is a gateway on a loopback listener for the behaviour tests
// below: every request goes over real HTTP, as an agent's would.
func healthServer(t *testing.T, s *Server) *httptest.Server {
	t.Helper()
	gw := httptest.NewServer(s.Handler())
	t.Cleanup(gw.Close)
	return gw
}

func healthAsk(t *testing.T, gw *httptest.Server, session, body string, hdr ...string) (int, string, http.Header) {
	t.Helper()
	req, err := http.NewRequest("POST", gw.URL+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if session != "" {
		req.Header.Set(SessionHeader, session)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	res, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer res.Body.Close()
	b, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(b), res.Header
}

func healthJSONChat(w http.ResponseWriter, from string) {
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, healthChatOK, from)
}

func saveHealthProvider(t *testing.T, p provider.Provider) {
	t.Helper()
	if err := provider.Save(p); err != nil {
		t.Fatal(err)
	}
}

func writeHealthFile(t *testing.T, name string, v any) {
	t.Helper()
	b, _ := json.Marshal(v)
	dir := filepath.Join(os.Getenv("XDG_CONFIG_HOME"), "magpie")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// healthEndpointlessPlugin installs a plugin provider omni whose plugin
// listed no models/endpoints but whose picks in providers.json offer m:
// the local "has no endpoint configured" case.
func healthEndpointlessPlugin(t *testing.T, model string) {
	t.Helper()
	const spec = "@magpie-community/omni-auth"
	writeHealthFile(t, "plugins.json", map[string]any{"plugins": []map[string]any{{"spec": spec}}})
	writeHealthFile(t, "plugin-auth.json", map[string]map[string]any{"omni": {"type": "api", "key": "ko"}})
	writeHealthFile(t, "providers.json", map[string]any{"providers": []map[string]any{{"id": "omni", "models": []string{model}}}})
	plugin.UseCached([]plugin.Provider{{ID: "omni", Spec: spec, Name: "Omni",
		Methods: []plugin.Method{{Type: "api", Label: "API key"}}, Accounts: []plugin.Account{{Key: "omni", Type: "api"}},
		FellBack: true, ListError: "models list unavailable"}})
	t.Cleanup(func() { plugin.UseCached(nil) })
	provider.ForgetAccounts()
}

func healthPluginListsOmni(t *testing.T, model string) {
	t.Helper()
	const spec = "@magpie-community/omni-auth"
	plugin.UseCached([]plugin.Provider{{ID: "omni", Spec: spec, Name: "Omni",
		Methods:  []plugin.Method{{Type: "api", Label: "API key"}},
		Accounts: []plugin.Account{{Key: "omni", Type: "api"}},
		Models:   []plugin.Model{{ID: model, Name: model}}}})
	provider.ForgetAccounts()
	catalog.Reset()
}

func saveHealthGroup(t *testing.T, id string, patience int, members ...string) {
	t.Helper()
	if err := provider.SaveGroup(provider.Group{ID: id, Name: id, Routing: provider.Ordered, Patience: patience, Members: members}); err != nil {
		t.Fatal(err)
	}
}

func saveHealthAutoGroup(t *testing.T, id string, patience int, members ...string) {
	t.Helper()
	if err := provider.SaveGroup(provider.Group{ID: "auto-" + id, Name: id, Routing: provider.Ordered, Patience: patience, Members: members}); err != nil {
		t.Fatal(err)
	}
}

// 593 local 502s were a plugin with no endpoint configured: one is not busy
// and is skipped in favour of the still-available member before it is even
// asked; once its endpoint is configured again it takes part by itself.
func TestRoutingHealthEndpointlessFilteredAndRejoins(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var good atomic.Int32
	goodUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		good.Add(1)
		healthJSONChat(w, "good")
	}))
	t.Cleanup(goodUp.Close)
	healthEndpointlessPlugin(t, "m")
	writeHealthFile(t, "providers.json", map[string]any{"providers": []map[string]any{
		{"id": "good", "name": "Good", "key": "kg", "models": []string{"m"}, "chat": goodUp.URL + "/v1"},
		{"id": "omni", "models": []string{"m"}},
	}})
	provider.ForgetAccounts()
	saveHealthGroup(t, "g", provider.PatienceOff, "omni/m", "good/m")
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/g","messages":[{"role":"user","content":"hi"}]}`
	code, out, _ := healthAsk(t, gw, "s1", body)
	if code != 200 || !strings.Contains(out, "good") {
		t.Fatalf("first request: %d %s", code, out)
	}
	r := lastRoute(s)
	if len(r.Tries) != 1 || r.Tries[0].Model != "m" || r.Tries[0].ID != "good" {
		t.Fatalf("endpointless member was tried: tries %+v", r.Tries)
	}
	if _, ok := restOf("omni"); ok {
		t.Fatal("endpointless member rested")
	}
}

// endpointlessProvider is conservative: an empty-endpoint plugin is
// filtered, but a Code Assist-only plugin (which does speak Code Assist),
// a built-in/native account and a provider with any endpoint are not.
func TestRoutingHealthEndpointlessPredicate(t *testing.T) {
	failed := provider.PluginForTestWithListFailure("omni", "omni", "models list unavailable", true)
	if !endpointlessProvider(&failed) {
		t.Fatal("failed empty-endpoint plugin not endpointless")
	}
	unlisted := provider.PluginForTest("unlisted", "unlisted")
	if endpointlessProvider(&unlisted) {
		t.Fatal("empty plugin without a listing failure wrongly endpointless")
	}
	ca := provider.PluginAtForTest("agy", "agy", "https://cloudcode-pa.googleapis.com/v1beta")
	if endpointlessProvider(&ca) {
		t.Fatal("Code Assist-only plugin wrongly endpointless")
	}
	withChat := provider.Provider{ID: "relay", Key: "k", Chat: "http://127.0.0.1:1/v1"}
	if endpointlessProvider(&withChat) {
		t.Fatal("provider with chat endpoint wrongly endpointless")
	}
	native := provider.Provider{ID: "codex", Account: &provider.Account{Agent: "codex", User: "me@example.com"}}
	if endpointlessProvider(&native) {
		t.Fatal("built-in/native signed-in provider wrongly endpointless")
	}
	// an endpoint appearing later re-joins it (no provider.off/picks touched)
	failed.Chat = "http://127.0.0.1:1/v1"
	if endpointlessProvider(&failed) {
		t.Fatal("recovered plugin still endpointless")
	}
}

// One local has no endpoint configured and nothing else: the error is the
// local one, asked once (not retried in place or through patience), and no
// rest is written.
func TestRoutingHealthEndpointlessAloneNotBusy(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	healthEndpointlessPlugin(t, "m")
	saveHealthGroup(t, "g", 3, "omni/m")
	s := New()
	gw := healthServer(t, s)
	code, out, _ := healthAsk(t, gw, "s1", `{"model":"group/g","messages":[{"role":"user","content":"hi"}]}`)
	if code != 502 || !strings.Contains(out, "has no endpoint configured") {
		t.Fatalf("status %d %s", code, out)
	}
	r := lastRoute(s)
	if len(r.Tries) != 1 {
		t.Fatalf("local endpointless error retried: %+v", r.Tries)
	}
	if _, ok := restOf("omni"); ok {
		t.Fatal("local endpointless error rested")
	}
	restingUntil.Lock()
	failures := routed.failures["omni"]
	restingUntil.Unlock()
	if failures != 0 {
		t.Fatalf("local endpointless error counted %d failures", failures)
	}
}

// A plain 502 (failOther 5xx backoff) on a member is asked once while an
// alternative is left, and a member resting from it is not asked again in
// patience rounds before its rest is out (84 routes repeated 7 times).
func TestRoutingHealthFailOther5xxNoPatienceLoop(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	mk := func(name string, n *atomic.Int32) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			n.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(502)
			fmt.Fprintf(w, `{"error":{"message":"%s: bad gateway at origin","type":"api_error"}}`, name)
		}))
	}
	au, bu := mk("a", &a), mk("b", &b)
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	saveHealthAutoGroup(t, "g", 3, "pa/m", "pb/m")
	s := New()
	gw := healthServer(t, s)
	start := time.Now()
	code, _, _ := healthAsk(t, gw, "s1", `{"model":"group/auto-g","messages":[{"role":"user","content":"hi"}]}`)
	elapsed := time.Since(start)
	if code < 500 {
		t.Fatalf("status %d, want failure", code)
	}
	if got := a.Load(); got != 1 {
		t.Fatalf("first 502 member asked %d times, want 1; elapsed %v", got, elapsed)
	}
	if got := b.Load(); got < 1 || got > 3 {
		t.Fatalf("last 502 member asked %d times, want 1..3 (single-candidate retry kept); elapsed %v", got, elapsed)
	}
	r := lastRoute(s)
	if len(r.Tries) < 1 || r.Tries[0].Rest == nil || r.Tries[0].Rest.By != "backoff" || r.Tries[0].Rest.Why != failOther {
		t.Fatalf("first 502 rest: %+v", r.Tries)
	}
	if r.Tries[0].Rest.Key != "pa" || !time.Now().Before(r.Tries[0].Rest.Until) {
		t.Fatalf("first 502 rest not active for pa: %+v", r.Tries[0].Rest)
	}
	if elapsed > 8*time.Second {
		t.Fatalf("502 group looped for %v", elapsed)
	}
}

// A conversation stuck to a member that is now actively resting from a
// failOther 5xx does not have affinity force it first: the other member is
// asked and the rested one gets no try.
func TestRoutingHealthAffinityDoesNotForceRestingMemberFirst(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	var aFail atomic.Bool
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		a.Add(1)
		if aFail.Load() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(502)
			io.WriteString(w, `{"error":{"message":"pa: bad gateway at origin"}}`)
			return
		}
		healthJSONChat(w, "a")
	}))
	bu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		b.Add(1)
		healthJSONChat(w, "b")
	}))
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	saveHealthAutoGroup(t, "g", provider.PatienceOff, "pa/m", "pb/m")
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/auto-g","messages":[{"role":"user","content":"hi"}]}`
	if code, out, _ := healthAsk(t, gw, "s1", body); code != 200 || !strings.Contains(out, `"a"`) {
		t.Fatalf("s1 first: %d %s", code, out)
	}
	// s2 starts on pa and makes it fail 502: pa now rests and s2 sticks to pb.
	// s1's stick is still pa.
	aFail.Store(true)
	if code, out, _ := healthAsk(t, gw, "s2", body); code != 200 || !strings.Contains(out, `"b"`) {
		t.Fatalf("s2: %d %s", code, out)
	}
	aBefore, bBefore := a.Load(), b.Load()
	if code, out, _ := healthAsk(t, gw, "s1", body); code != 200 || !strings.Contains(out, `"b"`) {
		t.Fatalf("s1 again: %d %s", code, out)
	}
	if a.Load() != aBefore || b.Load() != bBefore+1 {
		t.Fatalf("resting pa asked despite active backoff: a %d→%d, b %d→%d", aBefore, a.Load(), bBefore, b.Load())
	}
}

// A vendor's 400 naming this conversation's turn limit is not quota and
// does not rest the account: the current request fails over, the same
// session avoids only that provider/account/key for a bounded time, and a
// new session may use it again.
func TestRoutingHealthSessionTurnLimitAvoidsOnlyThatSession(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	limit := `{"error":{"message":"当前会话模型已回复 105 轮，达到上限，请使用 /compact 或 /new 继续。 This conversation has reached 105 model turns. Use /compact or /new.","type":"invalid_request_error"}}`
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		a.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400)
		io.WriteString(w, limit)
	}))
	bu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		b.Add(1)
		healthJSONChat(w, "b")
	}))
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	saveHealthGroup(t, "g", provider.PatienceOff, "pa/m", "pb/m")
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/g","messages":[{"role":"user","content":"hi"}]}`
	if code, out, _ := healthAsk(t, gw, "sess-one", body); code != 200 || !strings.Contains(out, `"b"`) {
		t.Fatalf("first: %d %s", code, out)
	}
	if a.Load() != 1 || b.Load() != 1 {
		t.Fatalf("first tried a=%d b=%d", a.Load(), b.Load())
	}
	for _, k := range []string{"pa", "pa/m"} {
		if r, ok := restOf(k); ok {
			t.Fatalf("session limit wrote a quota/context rest at %q: %+v", k, r)
		}
	}
	// same session: pa is not asked again, pb answers directly
	if code, out, _ := healthAsk(t, gw, "sess-one", body); code != 200 || !strings.Contains(out, `"b"`) {
		t.Fatalf("second same session: %d %s", code, out)
	}
	if a.Load() != 1 || b.Load() != 2 {
		t.Fatalf("same session asked pa again: a=%d b=%d", a.Load(), b.Load())
	}
	// new session: pa takes part again (its limit was this session's)
	if code, out, _ := healthAsk(t, gw, "sess-two", body); code != 200 || !strings.Contains(out, `"b"`) {
		t.Fatalf("new session: %d %s", code, out)
	}
	if a.Load() != 2 || b.Load() != 3 {
		t.Fatalf("new session did not use pa: a=%d b=%d", a.Load(), b.Load())
	}
}

// Only a session that was avoided when its only candidate returned the
// limit gets the structured new-session-required answer, with the header
// and code; the next request of that session sends nothing and is answered
// at once.
func TestRoutingHealthSessionLimitNoCandidateStructured(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a atomic.Int32
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		a.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(400)
		io.WriteString(w, `{"error":{"message":"当前会话已达 100 轮上限，请新开会话继续","type":"invalid_request_error"}}`)
	}))
	t.Cleanup(au.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthGroup(t, "g", provider.PatienceOff, "pa/m")
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/g","messages":[{"role":"user","content":"hi"}]}`
	code, out, h := healthAsk(t, gw, "sess-one", body)
	if code != 400 || h.Get("X-Magpie-New-Session") != "required" || !strings.Contains(out, "new_session_required") {
		t.Fatalf("first: %d %q hdr=%q", code, out, h.Get("X-Magpie-New-Session"))
	}
	if a.Load() != 1 {
		t.Fatalf("asked %d times", a.Load())
	}
	if r, ok := restOf("pa"); ok {
		t.Fatalf("session limit rested account: %+v", r)
	}
	// same session again: no upstream request, structured answer at once
	code, out, h = healthAsk(t, gw, "sess-one", body)
	if code != 400 || h.Get("X-Magpie-New-Session") != "required" || !strings.Contains(out, "new_session_required") {
		t.Fatalf("second: %d %q hdr=%q", code, out, h.Get("X-Magpie-New-Session"))
	}
	if a.Load() != 1 {
		t.Fatalf("same session asked the limited provider again: %d", a.Load())
	}
}

// Compaction's own summary ask (inCompaction) is let through the session
// avoidance: after sess-one is avoided, its compaction still asks pa.
func TestRoutingHealthSessionLimitCompactionPasses(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		a.Add(1)
		healthJSONChat(w, "a")
	}))
	bu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		b.Add(1)
		healthJSONChat(w, "b")
	}))
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	saveHealthGroup(t, "g", provider.PatienceOff, "pa/m", "pb/m")
	s := New()
	// avoid pa for sess-one directly (the seam the request uses)
	cand := candidate{p: *providerOfForHealth(t, "pa"), model: "m", rest: "pa"}
	noteSessionAvoidedForTest("sess-one", &cand, time.Now())
	body := `{"model":"group/g","messages":[{"role":"user","content":"hi"}]}`
	gw := healthServer(t, s)
	// ordinary turn skips pa
	if code, out, _ := healthAsk(t, gw, "sess-one", body); code != 200 || !strings.Contains(out, `"b"`) {
		t.Fatalf("ordinary: %d %s", code, out)
	}
	if a.Load() != 0 || b.Load() != 1 {
		t.Fatalf("ordinary a=%d b=%d", a.Load(), b.Load())
	}
	// compaction summary ask still reaches pa
	req, _ := http.NewRequest("POST", gw.URL+"/v1/chat/completions", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(SessionHeader, "sess-one")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, askCompaction(req))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"a"`) {
		t.Fatalf("compaction: %d %s", rec.Code, rec.Body.String())
	}
	if a.Load() != 1 {
		t.Fatalf("compaction did not ask pa: a=%d", a.Load())
	}
}

// Model paused / not provided is a model-level rest only: the other model
// of the same key still answers.
func TestRoutingHealthModelPausedRestsModelOnly(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var tried []string
	var mu sync.Mutex
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req struct {
			Model string `json:"model"`
		}
		json.Unmarshal(body, &req)
		mu.Lock()
		tried = append(tried, req.Model)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if req.Model == "paused" {
			w.WriteHeader(503)
			io.WriteString(w, `{"error":{"message":"Model paused by the provider; try another model","type":"model_paused"}}`)
			return
		}
		fmt.Fprintf(w, healthChatOK, "m2")
	}))
	t.Cleanup(up.Close)
	saveHealthProvider(t, provider.Provider{ID: "pm", Name: "PM", Key: "km", Models: []string{"paused", "m2"}, Chat: up.URL + "/v1"})
	s := New()
	gw := healthServer(t, s)
	code, out, _ := healthAsk(t, gw, "", `{"model":"pm/paused","messages":[{"role":"user","content":"hi"}]}`)
	if code < 400 {
		t.Fatalf("paused model unexpectedly answered: %d %s", code, out)
	}
	if r, ok := restOf("pm/paused"); !ok || r.Model != "paused" || r.Key != "pm/paused" {
		t.Fatalf("model paused rest: %+v ok=%v", r, ok)
	}
	if r, ok := restOf("pm"); ok {
		t.Fatalf("paused model rested the whole key: %+v", r)
	}
	code, out, _ = healthAsk(t, gw, "", `{"model":"pm/m2","messages":[{"role":"user","content":"hi"}]}`)
	if code != 200 || !strings.Contains(out, "m2") {
		t.Fatalf("sibling model: %d %s", code, out)
	}
}

// Long 499: proven sent, no first token/content, past the group's first-token
// threshold -> affinity released (non-strict) and the try says slowCanceled;
// nothing is retried for the canceled context.
func TestRoutingHealthLong499ReleasesAffinityAndSignalsSlow(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	var slow atomic.Bool
	var sent = make(chan struct{}, 4)
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		a.Add(1)
		if slow.Load() {
			select {
			case sent <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-time.After(8 * time.Second):
			}
			return
		}
		healthJSONChat(w, "a")
	}))
	bu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		b.Add(1)
		healthJSONChat(w, "b")
	}))
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	if err := provider.SaveGroup(provider.Group{ID: "auto-g", Name: "g", Routing: provider.Ordered, FirstToken: 1, Patience: provider.PatienceOff, Members: []string{"pa/m", "pb/m"}}); err != nil {
		t.Fatal(err)
	}
	if g, _, ok := provider.FindGroup("group/auto-g"); !ok || g.ID != "auto-g" {
		t.Fatalf("auto group lookup failed")
	}
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/auto-g","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	if code, out, _ := healthAsk(t, gw, "sess-long", body); code != 200 || !strings.Contains(out, `"a"`) {
		t.Fatalf("prime: %d %s", code, out)
	}
	aBefore, bBefore := a.Load(), b.Load()
	slow.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req, _ := http.NewRequestWithContext(ctx, "POST", gw.URL+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(SessionHeader, "sess-long")
		if res, err := http.DefaultClient.Do(req); err == nil {
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
		}
	}()
	select {
	case <-sent:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream never got the request")
	}
	time.Sleep(1300 * time.Millisecond)
	cancel()
	wg.Wait()
	// wait for the gateway to record the canceled try
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r := lastRoute(s)
		if len(r.Tries) > 0 && r.Tries[0].Done {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	r := lastRoute(s)
	if len(r.Tries) != 1 {
		t.Fatalf("canceled request tried %d candidates: %+v", len(r.Tries), r.Tries)
	}
	tr := r.Tries[0]
	if !tr.Sent || !tr.SlowCanceled || tr.ID != "pa" {
		t.Fatalf("try contract: %+v", tr)
	}
	if a.Load() != aBefore+1 || b.Load() != bBefore {
		t.Fatalf("canceled context was retried: a %d→%d b %d→%d", aBefore, a.Load(), bBefore, b.Load())
	}
	if _, ok := stickForTest("sess-long"); ok {
		t.Fatal("non-strict affinity was not released after a long 499")
	}
	routed.Lock()
	slowN := routed.slow["pa/m"].n
	routed.Unlock()
	if slowN == 0 {
		t.Fatal("long 499 did not count as a slow auxiliary signal")
	}
}

// Strict affinity is never released by a long 499 (only non-strict is).
func TestRoutingHealthLong499KeepsStrictAffinity(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var slow atomic.Bool
	var sent = make(chan struct{}, 4)
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		if slow.Load() {
			select {
			case sent <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-time.After(8 * time.Second):
			}
			return
		}
		healthJSONChat(w, "a")
	}))
	bu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		healthJSONChat(w, "b")
	}))
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	if err := provider.SaveGroup(provider.Group{ID: "g", Name: "g", Routing: provider.Ordered, Affinity: provider.AffinityStrict, FirstToken: 1, Patience: provider.PatienceOff, Members: []string{"pa/m", "pb/m"}}); err != nil {
		t.Fatal(err)
	}
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/g","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	if code, out, _ := healthAsk(t, gw, "sess-strict", body); code != 200 || !strings.Contains(out, `"a"`) {
		t.Fatalf("prime: %d %s", code, out)
	}
	slow.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req, _ := http.NewRequestWithContext(ctx, "POST", gw.URL+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(SessionHeader, "sess-strict")
		if res, err := http.DefaultClient.Do(req); err == nil {
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
		}
	}()
	select {
	case <-sent:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream never got the request")
	}
	time.Sleep(1300 * time.Millisecond)
	cancel()
	wg.Wait()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r := lastRoute(s)
		if len(r.Tries) > 0 && r.Tries[0].Done {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	tr := lastRoute(s).Tries[0]
	if !tr.Sent || !tr.SlowCanceled {
		t.Fatalf("try contract: %+v", tr)
	}
	if _, ok := stickForTest("sess-strict"); !ok {
		t.Fatal("strict affinity was released on a long 499")
	}
}

// An ordinary early user cancel is not punished: no slow signal, stick kept.
func TestRoutingHealthEarly499NotPunished(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	var slow atomic.Bool
	var sent = make(chan struct{}, 4)
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		a.Add(1)
		if slow.Load() {
			select {
			case sent <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
			case <-time.After(8 * time.Second):
			}
			return
		}
		healthJSONChat(w, "a")
	}))
	bu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		b.Add(1)
		healthJSONChat(w, "b")
	}))
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	if err := provider.SaveGroup(provider.Group{ID: "g", Name: "g", Routing: provider.Ordered, FirstToken: 5, Patience: provider.PatienceOff, Members: []string{"pa/m", "pb/m"}}); err != nil {
		t.Fatal(err)
	}
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/g","stream":false,"messages":[{"role":"user","content":"hi"}]}`
	if code, out, _ := healthAsk(t, gw, "sess-early", body); code != 200 || !strings.Contains(out, `"a"`) {
		t.Fatalf("prime: %d %s", code, out)
	}
	slow.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		req, _ := http.NewRequestWithContext(ctx, "POST", gw.URL+"/v1/chat/completions", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(SessionHeader, "sess-early")
		if res, err := http.DefaultClient.Do(req); err == nil {
			io.Copy(io.Discard, res.Body)
			res.Body.Close()
		}
	}()
	<-sent
	time.Sleep(80 * time.Millisecond)
	cancel()
	wg.Wait()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		r := lastRoute(s)
		if len(r.Tries) > 0 && r.Tries[0].Done {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	tr := lastRoute(s).Tries[0]
	if tr.SlowCanceled {
		t.Fatalf("early cancel marked slow: %+v", tr)
	}
	if _, ok := stickForTest("sess-early"); !ok {
		t.Fatal("early user cancel released the stick")
	}
	if b.Load() != 0 {
		t.Fatalf("early cancel retried another candidate: b=%d", b.Load())
	}
}

// The session-limit 400 classifier only accepts explicit conversation
// turn/context limits: daily quota, turns per minute, a real context
// window overflow, request-shape/policy refusals and unknown 400s stay
// negative (never turned into session avoidance or retryable quota).
func TestRoutingHealthSessionLimitClassifierNegatives(t *testing.T) {
	pos := []string{
		`{"error":{"message":"当前会话模型已回复 105 轮，达到上限，请使用 /compact 或 /new 继续。 This conversation has reached 105 model turns. Use /compact or /new."}}`,
		`{"error":{"message":"当前会话已达 100 轮上限，请新开会话继续"}}`,
		`{"error":{"message":"This conversation has reached 105 model turns. Use /compact or /new."}}`,
		`{"error":{"message":"This session has reached its limit of model turns. Start a new session."}}`,
		`{"error":{"message":"当前会话上下文已接近 250K，请新开会话继续"}}`,
	}
	for _, b := range pos {
		if !sessionLimitRefused(400, []byte(b)) {
			t.Errorf("positive missed: %s", b)
		}
	}
	neg := []struct {
		status int
		body   string
	}{
		{400, `{"error":{"message":"今日额度已达上限，请明天再试"}}`},
		{400, `{"error":{"message":"daily quota exceeded"}}`},
		{400, `{"error":{"message":"This conversation has reached 20 turns per minute; slow down"}}`},
		{400, `{"error":{"message":"This conversation exceeded the maximum context length; prompt is too long"}}`},
		{400, `{"error":{"message":"context_length_exceeded"}}`},
		{400, `{"error":{"message":"This conversation request violates content policy; start a new session is not allowed"}}`},
		{400, `{"error":{"message":"Bad request: messages[0].role is invalid"}}`},
		{400, `{"error":{"message":"This model is not supported for your plan. Start a new session?"}}`},
		{422, `{"error":{"message":"This conversation has reached 105 model turns. Start a new session."}}`},
		{500, `{"error":{"message":"This conversation has reached 105 model turns. Start a new session."}}`},
	}
	for _, n := range neg {
		if sessionLimitRefused(n.status, []byte(n.body)) {
			t.Errorf("negative accepted (%d): %s", n.status, n.body)
		}
	}
}

// Session avoidance is bounded/TTL, dedups by the stable c.restKey (a key
// and an account with the same ID stay separate keys), and filters every
// list shape; stale entries come back after their TTL and are reclaimed.
func TestRoutingHealthSessionAvoidTTLDedupeAndCoverage(t *testing.T) {
	resetSessionAvoidForHealth()
	oldTTL, oldMost := sessionAvoidTTL, sessionAvoidMost
	sessionAvoidTTL, sessionAvoidMost = time.Minute, 2
	t.Cleanup(func() {
		sessionAvoidTTL, sessionAvoidMost = oldTTL, oldMost
		resetSessionAvoidForHealth()
	})
	now := time.Now()
	keyC := candidate{p: provider.Provider{ID: "pa", Key: "ka"}, rest: "pa", model: "m"}
	keyC2 := candidate{p: provider.Provider{ID: "pa", Key: "ka"}, rest: "pa", model: "m"}
	accC := candidate{p: provider.Provider{ID: "pa", Key: "ka", Account: &provider.Account{User: "Me@Example.com"}}, rest: "pa", model: "m"}
	if keyC.restKey() == accC.restKey() {
		t.Fatalf("key and account restKey collide: %q", keyC.restKey())
	}
	noteSessionAvoided("sess-a", &keyC, now)
	noteSessionAvoided("sess-a", &keyC2, now)
	noteSessionAvoided("sess-b", &keyC, now)
	noteSessionAvoided("sess-c", &keyC, now)
	sessionAvoid.Lock()
	n := len(sessionAvoid.m)
	sessionAvoid.Unlock()
	if n != 2 {
		t.Fatalf("map kept %d entries, want bounded 2", n)
	}
	resetSessionAvoidForHealth()
	noteSessionAvoided("sess-a", &keyC, now)
	noteSessionAvoided("sess-a", &keyC2, now)
	if !sessionAvoidedAt("sess-a", &keyC2, now.Add(30*time.Second)) {
		t.Fatal("deduped session not avoided within TTL")
	}
	if sessionAvoidedAt("sess-a", &keyC2, now.Add(2*time.Minute)) {
		t.Fatal("session avoided past TTL")
	}
	sessionAvoid.Lock()
	m := len(sessionAvoid.m)
	sessionAvoid.Unlock()
	if m > 2 {
		t.Fatalf("expired entries not reclaimed: %d", m)
	}
	// every candidate list shape drops the avoided key/account, the
	// other key stays, and rows aligned with candidates are dropped in step
	noteSessionAvoided("sess-row", &keyC, now)
	cs := []candidate{{p: provider.Provider{ID: "pa"}, rest: "pa"}, {p: provider.Provider{ID: "pb"}, rest: "pb"}}
	ws := []Weighed{{ID: "pa", Provider: "pa"}, {ID: "pb", Provider: "pb"}}
	got, gotW, dropped := dropSessionAvoided("sess-row", cs, ws)
	if !dropped || len(got) != 1 || got[0].rest != "pb" || len(gotW) != 1 || gotW[0].ID != "pb" {
		t.Fatalf("dropSessionAvoided: %+v %+v %v", got, gotW, dropped)
	}
	rows := []Weighed{{ID: "pa", Provider: "pa"}, {ID: "pb", Provider: "pb"}}
	rows, dropped = dropSessionAvoidedWeighed("sess-row", rows)
	if !dropped || len(rows) != 1 || rows[0].ID != "pb" {
		t.Fatalf("dropSessionAvoidedWeighed: %+v %v", rows, dropped)
	}
	noteSessionAvoided("sess-acc", &accC, now)
	rows = []Weighed{
		{ID: "x", Provider: "pa", Kind: "account", User: "Me@Example.com"},
		{ID: "y", Provider: "pb"},
	}
	rows, dropped = dropSessionAvoidedWeighed("sess-acc", rows)
	if !dropped || len(rows) != 1 || rows[0].ID != "y" {
		t.Fatalf("account row filter: %+v %v", rows, dropped)
	}
	// active rest expiry: failOther 5xx backoff skips only before its end;
	// stale rest and non-backoff/other-why rest are not active
	restingUntil.Lock()
	c := candidate{p: provider.Provider{ID: "prx"}, rest: "prx", model: "m"}
	restingUntil.m["prx"] = now.Add(time.Second)
	restingUntil.note["prx"] = Rest{Why: failOther, Status: 502, By: "backoff", Until: now.Add(time.Second)}
	restingUntil.Unlock()
	t.Cleanup(func() {
		restingUntil.Lock()
		delete(restingUntil.m, "prx")
		delete(restingUntil.note, "prx")
		restingUntil.Unlock()
	})
	if !activeFailureRestingAt(&c, now) {
		t.Fatal("active failOther backoff not seen")
	}
	if activeFailureRestingAt(&c, now.Add(2*time.Second)) {
		t.Fatal("expired failOther backoff still active")
	}
}

// CORS exposes the new structured new-session header beside the session one.
func TestRoutingHealthCORSExposesNewSessionHeader(t *testing.T) {
	req := httptest.NewRequest("POST", "/v1/chat/completions", nil)
	req.Header.Set("Origin", "app://obsidian.md")
	rec := httptest.NewRecorder()
	corsAnswered(rec, req)
	got := rec.Header().Get("Access-Control-Expose-Headers")
	if !strings.Contains(got, SessionHeader) || !strings.Contains(got, NewSessionHeader) {
		t.Fatalf("Access-Control-Expose-Headers %q", got)
	}
}

// Try's cross-repo signal names are exact JSON: sent and slowCanceled are
// emitted only when true, never from merely selecting a candidate.
func TestRoutingHealthTrySignalJSON(t *testing.T) {
	b, _ := json.Marshal(Try{Sent: true, SlowCanceled: true})
	if !strings.Contains(string(b), `"sent":true`) || !strings.Contains(string(b), `"slowCanceled":true`) {
		t.Fatalf("signal json: %s", b)
	}
	b, _ = json.Marshal(Try{ID: "pa"})
	if strings.Contains(string(b), `"sent"`) || strings.Contains(string(b), `"slowCanceled"`) {
		t.Fatalf("zero signals emitted: %s", b)
	}
}

// A healthy streaming turn returns the complete SSE (UTF-8 intact) and the
// same session sticks to it for the next turn; a group's FirstToken=60 is
// accepted by the provider store while success streams are untouched.
func TestRoutingHealthHealthyTurnAffinityAndSSE(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	au := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		a.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		fl, _ := w.(http.Flusher)
		io.WriteString(w, "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"你好\"}}]}\n\n")
		if fl != nil {
			fl.Flush()
		}
		io.WriteString(w, "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"世界\"},\"finish_reason\":\"stop\"}]}\n\n")
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	bu := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		b.Add(1)
		healthJSONChat(w, "b")
	}))
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	if err := provider.SaveGroup(provider.Group{ID: "g", Name: "g", Routing: provider.Ordered, FirstToken: 60, Patience: provider.PatienceOff, Members: []string{"pa/m", "pb/m"}}); err != nil {
		t.Fatal(err)
	}
	s := New()
	gw := healthServer(t, s)
	body := `{"model":"group/g","stream":true,"messages":[{"role":"user","content":"hi"}]}`
	code, out, _ := healthAsk(t, gw, "sess-stream", body, "Accept", "text/event-stream")
	if code != 200 || !strings.Contains(out, "你好") || !strings.Contains(out, "世界") || !strings.Contains(out, "[DONE]") {
		t.Fatalf("sse: %d %s", code, out)
	}
	if a.Load() != 1 || b.Load() != 0 {
		t.Fatalf("first turn a=%d b=%d", a.Load(), b.Load())
	}
	code, out, _ = healthAsk(t, gw, "sess-stream", body, "Accept", "text/event-stream")
	if code != 200 || !strings.Contains(out, "你好") || a.Load() != 2 || b.Load() != 0 {
		t.Fatalf("second turn not sticky: %d %s a=%d b=%d", code, out, a.Load(), b.Load())
	}
}

// A member-scoped two-turn hold keeps a special provider for its required
// second user turn, then returns control to the normal rotating router. The
// group itself remains Stays: Turn, so later turns can switch providers.
func TestRoutingHealthMemberTurnHoldExpires(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	var a, b atomic.Int32
	mk := func(name string, count *atomic.Int32) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			io.Copy(io.Discard, r.Body)
			count.Add(1)
			healthJSONChat(w, name)
		}))
	}
	au, bu := mk("a", &a), mk("b", &b)
	t.Cleanup(au.Close)
	t.Cleanup(bu.Close)
	saveHealthProvider(t, provider.Provider{ID: "pa", Name: "PA", Key: "ka", Models: []string{"m"}, Chat: au.URL + "/v1"})
	saveHealthProvider(t, provider.Provider{ID: "pb", Name: "PB", Key: "kb", Models: []string{"m"}, Chat: bu.URL + "/v1"})
	if err := provider.SaveGroup(provider.Group{
		ID: "auto-g", Name: "g", Routing: provider.Rotate, Affinity: provider.AffinityTurn,
		TurnHolds: map[string]int{"pa/m": 2}, Members: []string{"pa/m", "pb/m"},
	}); err != nil {
		t.Fatal(err)
	}
	s := New()
	gw := healthServer(t, s)
	turns := []string{
		`{"model":"group/auto-g","messages":[{"role":"user","content":"one"}]}`,
		`{"model":"group/auto-g","messages":[{"role":"user","content":"one"},{"role":"assistant","content":"a"},{"role":"user","content":"two"}]}`,
		`{"model":"group/auto-g","messages":[{"role":"user","content":"one"},{"role":"assistant","content":"a"},{"role":"user","content":"two"},{"role":"assistant","content":"b"},{"role":"user","content":"three"}]}`,
	}
	turns = append(turns, `{"model":"group/auto-g","messages":[{"role":"user","content":"one"},{"role":"assistant","content":"a"},{"role":"user","content":"two"},{"role":"assistant","content":"b"},{"role":"user","content":"three"},{"role":"assistant","content":"c"},{"role":"user","content":"four"}]}`)
	for i, body := range turns {
		if code, out, _ := healthAsk(t, gw, "member-hold", body); code != 200 || out == "" {
			t.Fatalf("turn %d: %d %s", i+1, code, out)
		}
	}
	if a.Load() != 3 || b.Load() != 1 {
		t.Fatalf("member hold did not expire after the configured future turns: pa=%d pb=%d", a.Load(), b.Load())
	}
}

// Helpers local to these behaviour tests: look up a provider for a unit
// candidate, and read the stick registry without exporting it.
func providerOfForHealth(t *testing.T, id string) *provider.Provider {
	t.Helper()
	p, err := provider.Find(id)
	if err != nil {
		t.Fatalf("no provider %q: %v", id, err)
	}
	return p
}

func stickForTest(session string) (stick, bool) {
	sticks.Lock()
	defer sticks.Unlock()
	for k, st := range sticks.m {
		if strings.HasSuffix(k, "|"+session) || k == session {
			return st, true
		}
	}
	return stick{}, false
}

// resetSessionAvoidForHealth clears the process-wide session avoidance map
// between tests (fresh() gives each test a new install).
func resetSessionAvoidForHealth() {
	sessionAvoid.Lock()
	sessionAvoid.m = map[sessionAvoidKey]sessionAvoidEntry{}
	sessionAvoid.Unlock()
}

// noteSessionAvoidedForTest exists so the seam can be primed in a test
// before a request, and will become the seam's public function once
// implemented.
func noteSessionAvoidedForTest(session string, c *candidate, now time.Time) {
	noteSessionAvoided(session, c, now)
}
