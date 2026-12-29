package gateway

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/plugin"
	"github.com/yetone/magpie/internal/provider"
	"github.com/yetone/magpie/internal/routes"
	"github.com/yetone/magpie/internal/testenv"
)

// A real offline plugin response can request one additional user turn for
// its member. The hint is consumed before the response reaches the caller,
// then expires and leaves Stays: Turn in control again.
func TestPluginResponseTurnHoldReachesRoutingForOneFutureTurn(t *testing.T) {
	fresh(t)
	resetSessionAvoidForHealth()
	bun := testenv.Bun(t)
	t.Setenv("MAGPIE_BUN", bun)
	t.Setenv("FAKE_ID", "fakeco")
	t.Setenv("FAKE_TURN_HOLD", "1")
	t.Cleanup(plugin.Settle)

	var pluginCalls, otherCalls atomic.Int32
	cancelled := make(chan struct{}, 1)
	stream := func(name string, count *atomic.Int32) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			count.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			flusher, _ := w.(http.Flusher)
			content := name
			if strings.Contains(string(body), "fail-after-delta") || strings.Contains(string(body), "cancel-after-delta") {
				content = "partial"
			}
			fmt.Fprintf(w, "data: {\"id\":\"hold\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":%q},\"finish_reason\":null}]}\n\n", content)
			if flusher != nil {
				flusher.Flush()
			}
			if strings.Contains(string(body), "fail-after-delta") {
				fmt.Fprint(w, "data: {\"error\":{\"message\":\"late stream failure\"}}\n\n")
				return
			}
			if strings.Contains(string(body), "cancel-after-delta") {
				select {
				case <-r.Context().Done():
					cancelled <- struct{}{}
				case <-time.After(3 * time.Second):
				}
				return
			}
			fmt.Fprint(w, "data: {\"id\":\"hold\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2}}\n\ndata: [DONE]\n\n")
		}
	}
	pluginUp := httptest.NewServer(stream("from-plugin", &pluginCalls))
	otherUp := httptest.NewServer(stream("from-other", &otherCalls))
	t.Cleanup(pluginUp.Close)
	t.Cleanup(otherUp.Close)
	t.Setenv("FAKE_BASE", pluginUp.URL+"/v1")

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	abs, err := filepath.Abs("../plugin/testdata/fake/index.js")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plugin.Add(ctx, abs); err != nil {
		t.Fatal(err)
	}
	if _, err := plugin.Providers(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := provider.StartPluginSignIn("fakeco", 1, map[string]string{"where": "work", "team": "hold"})
	if err != nil {
		t.Fatal(err)
	}
	if err := provider.SubmitSignInCallback(st.ID, "good"); err != nil {
		t.Fatal(err)
	}
	if _, err := plugin.Providers(ctx); err != nil {
		t.Fatal(err)
	}
	saveHealthProvider(t, provider.Provider{ID: "other", Name: "Other", Key: "other-key", Models: []string{"m"}, Chat: otherUp.URL + "/v1"})
	if err := provider.SaveGroup(provider.Group{
		ID: "turn-hold-inner", Name: "turn-hold-inner", Routing: provider.Rotate,
		Members: []string{"fakeco/fake-1", "other/m"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := provider.SaveGroup(provider.Group{
		ID: "auto-plugin-hold", Name: "plugin-hold", Routing: provider.Ordered,
		Affinity: provider.AffinityTurn, Members: []string{"group/turn-hold-inner"},
	}); err != nil {
		t.Fatal(err)
	}

	s := New()
	gw := healthServer(t, s)
	turns := []string{
		`{"model":"group/auto-plugin-hold","stream":true,"messages":[{"role":"user","content":"one"}]}`,
		`{"model":"group/auto-plugin-hold","stream":true,"messages":[{"role":"user","content":"one"},{"role":"assistant","content":"from-plugin"},{"role":"user","content":"two"}]}`,
		`{"model":"group/auto-plugin-hold","stream":true,"messages":[{"role":"user","content":"one"},{"role":"assistant","content":"from-plugin"},{"role":"user","content":"two"},{"role":"assistant","content":"from-plugin"},{"role":"user","content":"three"}]}`,
	}
	for i, body := range turns {
		code, out, headers := healthAsk(t, gw, "plugin-hold-session", body, "Accept", "text/event-stream")
		if code != http.StatusOK || out == "" {
			t.Fatalf("turn %d: %d %s", i+1, code, out)
		}
		if got := headers.Get(provider.TurnHoldHeader); got != "" {
			t.Fatalf("turn %d leaked internal hold header: %q", i+1, got)
		}
		if i == 1 {
			route := lastRoute(s)
			if len(route.Tries) == 0 || route.Tries[0].ID != "fakeco" || route.Affinity.Why != "member-turn" {
				t.Fatalf("second user turn did not use plugin member hold: tries=%+v affinity=%+v", route.Tries, route.Affinity)
			}
		}
		if i == 2 {
			route := lastRoute(s)
			if route.Affinity.Why == "member-turn" {
				t.Fatalf("member hold was renewed past its one-turn grant: %+v", route.Affinity)
			}
		}
	}
	if pluginCalls.Load() < 2 || pluginCalls.Load()+otherCalls.Load() != 3 {
		t.Fatalf("unexpected member calls: plugin=%d other=%d", pluginCalls.Load(), otherCalls.Load())
	}

	// A late SSE error must not commit the plugin's response-header hint.
	routes.Forget(provider.GroupPrefix + "auto-plugin-hold")
	routes.Forget(provider.GroupPrefix + "turn-hold-inner")
	failureBody := `{"model":"group/auto-plugin-hold","stream":true,"messages":[{"role":"user","content":"fail-after-delta"}]}`
	if _, _, headers := healthAsk(t, gw, "plugin-hold-late-failure", failureBody, "Accept", "text/event-stream"); headers.Get(provider.TurnHoldHeader) != "" {
		t.Fatalf("late failure leaked internal hold header: %q", headers.Get(provider.TurnHoldHeader))
	}
	retryBody := `{"model":"group/auto-plugin-hold","stream":true,"messages":[{"role":"user","content":"fail-after-delta"},{"role":"assistant","content":"partial"},{"role":"user","content":"continue"}]}`
	healthAsk(t, gw, "plugin-hold-late-failure", retryBody, "Accept", "text/event-stream")
	if route := lastRoute(s); route.Affinity.Why == "member-turn" {
		t.Fatalf("late SSE failure committed a member hold: %+v", route.Affinity)
	}

	// Closing the client's body after the first chunk cancels the request
	// context. The speculative hold header must not become a saved stick.
	cancelReq, err := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"group/auto-plugin-hold","stream":true,"messages":[{"role":"user","content":"cancel-after-delta"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	cancelReq.Header.Set("Content-Type", "application/json")
	cancelReq.Header.Set("Accept", "text/event-stream")
	cancelReq.Header.Set(SessionHeader, "plugin-hold-cancel")
	response, err := (&http.Client{Timeout: 10 * time.Second}).Do(cancelReq)
	if err != nil {
		t.Fatalf("cancel request: %v", err)
	}
	if _, err := bufio.NewReader(response.Body).ReadString('\n'); err != nil {
		response.Body.Close()
		t.Fatalf("first streamed chunk: %v", err)
	}
	if response.Header.Get(provider.TurnHoldHeader) != "" {
		t.Fatalf("cancelable stream leaked internal hold header: %q", response.Header.Get(provider.TurnHoldHeader))
	}
	response.Body.Close()
	select {
	case <-cancelled:
	case <-time.After(4 * time.Second):
		t.Fatal("client cancellation did not reach the plugin upstream")
	}
	if stick, ok := stickForTest("plugin-hold-cancel"); ok {
		t.Fatalf("canceled stream committed a stick: %+v", stick)
	}
}
