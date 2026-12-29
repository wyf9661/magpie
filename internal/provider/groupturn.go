package provider

import (
	"fmt"
	"strings"
)

// MaxMemberTurnHold is the maximum number of future user turns a group member
// may retain after answering. The bound keeps a malformed group from becoming
// an accidental session-wide affinity.
const MaxMemberTurnHold = 8

// MemberTurnHold returns the number of future user turns reserved for id after
// the member answers. Zero means Stays: Turn routes afresh normally.
func (g Group) MemberTurnHold(id string) int {
	return max(g.TurnHolds[id], 0)
}

// SetMemberTurnHold sets a member-scoped future-turn hold. Zero or less clears
// the entry; the group itself remains Stays: Turn rather than Session.
func (g *Group) SetMemberTurnHold(id string, turns int) {
	if g.TurnHolds == nil {
		g.TurnHolds = map[string]int{}
	}
	if turns <= 0 {
		delete(g.TurnHolds, id)
		if len(g.TurnHolds) == 0 {
			g.TurnHolds = nil
		}
		return
	}
	g.TurnHolds[id] = turns
}

// cleanTurnHolds keeps member-scoped holds attached to the current member
// spelling. A temporarily missing provider/model is retained by cleanMember's
// conservative fallback so a directory recovery does not erase the policy.
func cleanTurnHolds(entries []Entry, g *Group) error {
	if len(g.TurnHolds) == 0 {
		g.TurnHolds = nil
		return nil
	}
	out := make(map[string]int, len(g.TurnHolds))
	for raw, turns := range g.TurnHolds {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if turns < 0 || turns > MaxMemberTurnHold {
			return fmt.Errorf("%s: a member turn hold is 1 to %d", id, MaxMemberTurnHold)
		}
		id = cleanMember(entries, id)
		if turns > 0 {
			out[id] = max(out[id], turns)
		}
	}
	if len(out) == 0 {
		g.TurnHolds = nil
	} else {
		g.TurnHolds = out
	}
	return nil
}

// renameTurnHolds follows the same member renames as weights and caps.
func (g *Group) renameTurnHolds(to func(string) string) {
	if g.TurnHolds == nil {
		return
	}
	g.TurnHolds = renamedWeights(g.TurnHolds, to)
	if g.TurnHolds == nil {
		// Preserve a caller's explicit empty map so SaveGroup can distinguish
		// "clear the holds" from "the field was omitted".
		g.TurnHolds = map[string]int{}
	}
}
