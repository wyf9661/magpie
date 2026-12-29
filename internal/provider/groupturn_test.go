package provider

import "testing"

func TestSaveGroupClearsExplicitEmptyTurnHolds(t *testing.T) {
	fastHome(t)
	if err := SaveGroup(Group{
		ID: "held", Name: "Held", Members: []string{"oa/gpt-6.1-sol", "rl/gpt-6.1-sol"},
		TurnHolds: map[string]int{"oa/gpt-6.1-sol": 2},
	}); err != nil {
		t.Fatal(err)
	}
	saved, _, ok := FindGroup(GroupPrefix + "held")
	if !ok || saved.MemberTurnHold("oa/gpt-6.1-sol") != 2 {
		t.Fatalf("initial turn holds: ok=%v holds=%v", ok, saved.TurnHolds)
	}

	// The CLI uses a non-nil empty map to distinguish an explicit clear from
	// an omitted field. SaveGroup must preserve that distinction while
	// cleaning the draft and must not restore the old persisted map.
	saved.TurnHolds = map[string]int{}
	if err := SaveGroup(saved); err != nil {
		t.Fatal(err)
	}
	cleared, _, ok := FindGroup(GroupPrefix + "held")
	if !ok || len(cleared.TurnHolds) != 0 || cleared.MemberTurnHold("oa/gpt-6.1-sol") != 0 {
		t.Fatalf("explicit empty turn holds were restored: ok=%v holds=%v", ok, cleared.TurnHolds)
	}
}
