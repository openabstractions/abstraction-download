package download

import (
	"slices"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
	job "github.com/openabstractions/abstraction-job/go"
)

// TestABoxTakesOnlyItsOwnBoxsBytes: a job an OA box submitted takes another
// job's proven bytes only when its own box fetched them, open provenance
// included, and never fills from the archive: naming a digest gives a box no
// file another owner fetched (box admission ruling §3).
func TestABoxTakesOnlyItsOwnBoxsBytes(t *testing.T) {
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	owners := map[string]identity.Subject{}
	r := NewRunner(store, "asker")
	r.OwnerOf = func(id string) identity.Subject { return owners[id] }
	open := func(locator string) Source { return Source{Scheme: "https", Locator: locator} }
	app := identity.Subject{Account: "1", Program: `C:\Tools\app.exe`}
	boxA := identity.Subject{Account: "1", Program: "box:node-app/0123456789abcdef"}
	boxB := identity.Subject{Account: "1", Program: "box:node-app/fedcba9876543210"}
	ask := func(owner identity.Subject, body []byte, sources ...Source) []string {
		rec := asking(t, store, body, sources)
		owners[rec.ID] = owner
		return offered(t, r, rec)
	}
	public := []byte("a public base model another app fetched")
	o := finishedWith(t, store, public, []Source{open("https://hub.example/base")}, []byte(`{"sources":[0]}`))
	owners[o] = app
	if got := ask(boxA, public, open("https://elsewhere.example/base")); len(got) != 0 {
		t.Fatalf("a box took another owner's bytes by their digest: %v", got)
	}
	if got := ask(app, public, open("https://elsewhere.example/base")); !slices.Equal(got, []string{o}) {
		t.Fatalf("an app outside a box lost open provenance: %v", got)
	}
	own := []byte("bytes box A fetched")
	a := finishedWith(t, store, own, []Source{open("https://hub.example/a")}, []byte(`{"sources":[0]}`))
	owners[a] = boxA
	if got := ask(boxB, own, open("https://hub.example/a")); len(got) != 0 {
		t.Fatalf("another box of the app took box A's bytes: %v", got)
	}
	if got := ask(boxA, own, open("https://mirror.example/a")); !slices.Equal(got, []string{a}) {
		t.Fatalf("box A lost its own bytes: %v", got)
	}
	rec := asking(t, store, own, []Source{open("https://hub.example/a")})
	owners[rec.ID] = boxA
	if !r.boxOwned(rec.ID) || r.boxOwned(o) {
		t.Fatal("the runner does not tell a box's job from an app's")
	}
}
