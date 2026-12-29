package gateway

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/yetone/magpie/internal/provider"
)

type pluginTurnHoldKey struct{}

func withPluginTurnHold(ctx context.Context, hold *int) context.Context {
	return context.WithValue(ctx, pluginTurnHoldKey{}, hold)
}

// notePluginTurnHold consumes a bounded success-only member hold requested by
// a plugin. It stores the value in the current try's context so both normal
// and translated streaming paths can apply it to their candidate.
func notePluginTurnHold(ctx context.Context, p provider.Provider, res *http.Response) {
	hold, ok := ctx.Value(pluginTurnHoldKey{}).(*int)
	if !ok || hold == nil {
		return
	}
	if n := pluginTurnHold(p, res); n > 0 {
		*hold = n
	}
}

func pluginTurnHold(p provider.Provider, res *http.Response) int {
	if res == nil {
		return 0
	}
	raw := strings.TrimSpace(res.Header.Get(provider.TurnHoldHeader))
	res.Header.Del(provider.TurnHoldHeader)
	if !p.IsPlugin() || raw == "" || res.StatusCode < 200 || res.StatusCode >= 300 {
		return 0
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > provider.MaxMemberTurnHold {
		return 0
	}
	return n
}
