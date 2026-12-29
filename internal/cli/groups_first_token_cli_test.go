package cli

import (
	"strings"
	"testing"

	"github.com/yetone/magpie/internal/provider"
)

// first-token=60 sets the group's FirstToken (seconds); empty follows the
// default for every group; wait is -1; invalid or out-of-range is refused
// with the value kept.
func TestGroupFirstTokenPairs(t *testing.T) {
	none := func(string) (string, error) { return "", nil }
	g := provider.Group{}
	if err := applyGroupPairs(&g, []string{"first-token=60"}, none, false); err != nil || g.FirstToken != 60 {
		t.Fatalf("60: %v %v", err, g.FirstToken)
	}
	if err := applyGroupPairs(&g, []string{"first-token=wait"}, none, false); err != nil || g.FirstToken != provider.FirstTokenWait {
		t.Fatalf("wait: %v %v", err, g.FirstToken)
	}
	if err := applyGroupPairs(&g, []string{"first-token=0"}, none, false); err != nil || g.FirstToken != 0 {
		t.Fatalf("0: %v %v", err, g.FirstToken)
	}
	if err := applyGroupPairs(&g, []string{"first-token="}, none, false); err != nil || g.FirstToken != 0 {
		t.Fatalf("empty: %v %v", err, g.FirstToken)
	}
	g.FirstToken = 60
	if err := applyGroupPairs(&g, []string{"first-token=601"}, none, false); err == nil || !strings.Contains(err.Error(), "first-token=") || g.FirstToken != 60 {
		t.Fatalf("601: %v %v", err, g.FirstToken)
	}
	if err := applyGroupPairs(&g, []string{"first-token=abc"}, none, false); err == nil || g.FirstToken != 60 {
		t.Fatalf("abc: %v %v", err, g.FirstToken)
	}
}
