package plugin

import "context"

type sentKey struct{}

// WithSent puts a callback in ctx that Fetch calls when the plugin's own
// fetch is dispatched (host.js's "sent" event, sent immediately before
// calling the fetch), the exact send boundary a Try.Sent may be set from.
func WithSent(ctx context.Context, fn func()) context.Context {
	return context.WithValue(ctx, sentKey{}, fn)
}

func sentOf(ctx context.Context) func() {
	fn, _ := ctx.Value(sentKey{}).(func())
	return fn
}
