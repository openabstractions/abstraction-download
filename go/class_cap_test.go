package download

import (
	"fmt"
	"testing"
)

// An app's interactive jobs beyond four read as normal: its running ones
// count first, then its waiting ones in the store's order. Another app's
// jobs and a class the runtime raised are outside its four, and each capped
// job writes one log line however often it is looked at [DL-R52].
func TestInteractiveCapPerApp(t *testing.T) {
	var logged []string
	r := &Runner{Classes: &Classes{}, Logf: func(f string, a ...any) { logged = append(logged, fmt.Sprintf(f, a...)) }}
	active := []activeJob{
		{view: candidate{id: "run1", app: "a", class: ClassInteractive}},
		{view: candidate{id: "run2", app: "a", class: ClassInteractive}},
		{view: candidate{id: "paused", app: "a", class: ClassInteractive}, paused: true},
	}
	r.Classes.Raise("raised")
	look := func() []candidate {
		cands := []candidate{
			{id: "w1", app: "a", class: ClassInteractive},
			{id: "w2", app: "a", class: ClassInteractive},
			{id: "raised", app: "a", class: ClassInteractive},
			{id: "w3", app: "a", class: ClassInteractive},
			{id: "other", app: "b", class: ClassInteractive},
			{id: "bg", app: "a", class: ClassBackground},
		}
		r.capInteractive(cands, active)
		return cands
	}
	look()
	cands := look()
	want := map[string]Class{"w1": ClassInteractive, "w2": ClassInteractive, "raised": ClassInteractive, "w3": ClassNormal, "other": ClassInteractive, "bg": ClassBackground}
	for _, c := range cands {
		if c.class != want[c.id] {
			t.Errorf("%s reads %s, want %s", c.id, c.class, want[c.id])
		}
	}
	if len(logged) != 1 {
		t.Fatalf("log lines %q, want one for w3", logged)
	}
	// One of the four ends: the waiting fifth reads interactive again.
	active = active[1:]
	for _, c := range look() {
		if c.id == "w3" && c.class != ClassInteractive {
			t.Fatalf("w3 stayed capped after one of the four ended")
		}
	}
}
