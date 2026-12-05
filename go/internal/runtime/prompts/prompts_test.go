package prompts

import "testing"

func TestAllEmbeddedPromptsNonEmpty(t *testing.T) {
	all := All()
	if len(all) != 8 {
		t.Fatalf("expected 8 embedded prompts, got %d", len(all))
	}
	getters := map[string]string{
		"foundation/baseline.md":       Baseline(),
		"foundation/guard.md":          Guard(),
		"scheduling/base.md":           SchedulingBase(),
		"runtime/submit-output.md":     SubmitOutput(),
		"runtime/delegation.md":        Delegation(),
		"runtime/task-board.md":        TaskBoard(),
		"compaction/selective-plan.md": SelectivePlan(),
		"interaction/ask-user.md":      AskUser(),
	}
	for name, text := range getters {
		if text == "" {
			t.Fatalf("embedded prompt %q is empty", name)
		}
		if all[name] != text {
			t.Fatalf("All()[%q] does not match typed getter", name)
		}
	}

	// Ensure All() returns a fresh map (mutating caller map does not corrupt internal state).
	all["foundation/baseline.md"] = "mutated"
	if Baseline() == "mutated" {
		t.Fatal("All() returned aliased map")
	}
}
