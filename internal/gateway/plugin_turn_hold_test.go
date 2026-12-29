package gateway

import (
	"net/http"
	"testing"

	"github.com/yetone/magpie/internal/provider"
)

func TestPluginTurnHoldConsumesOnlyBoundedPluginSuccessHints(t *testing.T) {
	p := provider.PluginForTest("pirten-longrun", "pirten-longrun")
	res := &http.Response{StatusCode: http.StatusOK, Header: http.Header{provider.TurnHoldHeader: {"2"}}}
	if got := pluginTurnHold(p, res); got != 2 {
		t.Fatalf("hold=%d, want 2", got)
	}
	if got := res.Header.Get(provider.TurnHoldHeader); got != "" {
		t.Fatalf("internal header leaked: %q", got)
	}

	for _, tc := range []struct {
		name  string
		p     provider.Provider
		code  int
		value string
		want  int
	}{
		{name: "native provider", p: provider.Provider{ID: "native"}, code: 200, value: "2"},
		{name: "redirect response", p: p, code: 302, value: "2"},
		{name: "error response", p: p, code: 503, value: "2"},
		{name: "out of range", p: p, code: 200, value: "99"},
		{name: "invalid", p: p, code: 200, value: "two"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res := &http.Response{StatusCode: tc.code, Header: http.Header{provider.TurnHoldHeader: {tc.value}}}
			if got := pluginTurnHold(tc.p, res); got != tc.want {
				t.Fatalf("hold=%d, want %d", got, tc.want)
			}
			if res.Header.Get(provider.TurnHoldHeader) != "" {
				t.Fatal("internal header was not consumed")
			}
		})
	}
}
