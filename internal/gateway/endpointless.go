package gateway

import (
	"bytes"

	"github.com/yetone/magpie/internal/provider"
)

// failNoEndpoint is magpie's own local "has no endpoint configured": not
// the vendor, not busy, no rest and no patience retry — the next candidate
// is asked at once.
const failNoEndpoint = "no_endpoint"

func endpointlessSaid(raw, body []byte) bool {
	return bytes.Contains(raw, []byte("has no endpoint configured")) || bytes.Contains(body, []byte("has no endpoint configured"))
}

// endpointlessProvider says every endpoint of p is locally known to be
// empty, so a request would fail with magpie's own "has no endpoint
// configured" without reaching any vendor. Only providers whose endpoints
// it can confirm here are filtered: a plugin that listed no model with a
// protocol (all its URLs empty), or a key provider with no URL at all.
// Code Assist-only plugins and accounts, Vertex, built-in/native sign-ins
// and any provider with an endpoint are never taken for endpointless.
//
// Nothing is written to provider.off or picks: once its plugin lists its
// models again (or its URL is configured), the same provider takes part by
// itself on the next plan.
func endpointlessProvider(p *provider.Provider) bool {
	if p == nil || len(p.Speaks()) > 0 {
		return false
	}
	if p.IsPlugin() {
		// A plugin account may expose its own protocol through the host even
		// while its model-list hook is temporarily empty. Only a confirmed
		// listing failure/fallback proves the local endpoint is unavailable;
		// an empty cached plugin record alone is not enough to discard it.
		return p.PluginListFailed()
	}
	if p.IsVertex() || p.Account != nil {
		return false
	}
	return p.Key != ""
}

func endpointless(c *candidate) bool {
	return c != nil && endpointlessProvider(&c.p)
}
