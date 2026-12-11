package download

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	identity "github.com/openabstractions/abstraction-identity"
	job "github.com/openabstractions/abstraction-job/go"
)

// A locator is open only with no credential, no userinfo and no query; a
// percent-encoded question mark is part of the path [DL-R54].
func TestSourceBoundClassifiesLocators(t *testing.T) {
	cases := []struct {
		src  Source
		kind string
	}{
		{Source{Locator: "https://hub.example/a/b"}, ""},
		{Source{Locator: "https://hub.example/a%3Fsig=1"}, ""},
		{Source{Locator: "https://hub.example/a?sig=1"}, provenance.KindLocator},
		{Source{Locator: "https://hub.example/a?"}, provenance.KindLocator},
		{Source{Locator: "https://user:pw@hub.example/a"}, provenance.KindLocator},
		{Source{Locator: "https://hub.example/%zz"}, provenance.KindLocator},
		{Source{Locator: "https://HUB.example:443/a", Attrs: map[string]string{CredentialAttr: "hf"}}, provenance.KindCredential},
	}
	for _, c := range cases {
		b, bound := sourceBound(c.src)
		if (c.kind == "") == bound || (bound && b.Kind != c.kind) {
			t.Errorf("%s: bound %v %+v, want %q", c.src.Locator, bound, b, c.kind)
		}
	}
	b, _ := sourceBound(cases[6].src)
	if b.Host != "https://hub.example" || b.Credential != "hf" || !b.Valid() {
		t.Fatalf("credential bound %+v", b)
	}
	if b, _ := sourceBound(cases[2].src); b.LocatorSHA256 != provenance.LocatorDigest("https://hub.example/a?sig=1") || !b.Valid() {
		t.Fatalf("locator bound %+v", b)
	}
}

// finishedWith puts a complete record for body with spec's sources in store,
// its file in place, and raw as its provenance@1 (nil for none).
func finishedWith(t *testing.T, store job.Store, body []byte, sources []Source, raw []byte) string {
	t.Helper()
	sum := sha256.Sum256(body)
	final := "out/" + hex.EncodeToString(sum[:4]) + "-" + job.NewID()
	id, err := Submit(store, Spec{Artifact: Artifact{Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: int64(len(body))}, Sources: sources, Sink: Sink{Final: final}})
	if err != nil {
		t.Fatal(err)
	}
	_, abs, err := LocalSink(store, id, Sink{Final: final})
	if err != nil {
		t.Fatal(err)
	}
	os.MkdirAll(filepath.Dir(abs), 0o755)
	if err := os.WriteFile(abs, body, 0o644); err != nil {
		t.Fatal(err)
	}
	rec, err := store.Claim(id, "fetcher", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(id, rec.Lease.Epoch, func(r *job.Record) error {
		r.State = job.StateComplete
		r.Progress.Done = int64(len(body))
		if raw != nil {
			if r.Extensions == nil {
				r.Extensions = map[string]json.RawMessage{}
			}
			r.Extensions[ProvenanceExtension] = raw
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

// asking submits a job for body naming sources and returns its record.
func asking(t *testing.T, store job.Store, body []byte, sources []Source) *job.Record {
	t.Helper()
	sum := sha256.Sum256(body)
	id, err := Submit(store, Spec{Artifact: Artifact{Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: int64(len(body))}, Sources: sources, Sink: Sink{Final: "ask/" + job.NewID()}})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	return rec
}

func offered(t *testing.T, r *Runner, rec *job.Record) []string {
	t.Helper()
	spec, err := SpecOf(rec)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, s := range r.provenFor(rec, spec) {
		out = append(out, s.Attrs["job"])
	}
	return out
}

// A finished file goes to a job that knows its digest only under the four
// conditions of DL-R54: the same owner, open provenance, the identical
// locator, or the same credential at the same host in the same account that
// the applier's Check allows now. A record from before 0.9.0 takes the bound
// of every spec source, and one whose provenance cannot be read is reused by
// its owner alone.
func TestProvenFilesFollowTheirProvenance(t *testing.T) {
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	owners := map[string]identity.Subject{}
	allowed := true
	var checked []string
	r := NewRunner(store, "asker")
	r.OwnerOf = func(id string) identity.Subject { return owners[id] }
	r.CheckCredential = func(id string, src Source, host string) error {
		checked = append(checked, id+"|"+src.Attrs[CredentialAttr]+"|"+host)
		if !allowed {
			return CredentialRefusal(src.Attrs[CredentialAttr], "not_permitted")
		}
		return nil
	}
	hf := func(locator string) Source {
		return Source{Scheme: "https", Locator: locator, Attrs: map[string]string{CredentialAttr: "hf"}}
	}
	open := func(locator string) Source { return Source{Scheme: "https", Locator: locator} }
	appA := identity.Subject{Account: "1", Program: "package:a"}
	appB := identity.Subject{Account: "1", Program: "package:b"}
	other := identity.Subject{Account: "2", Program: "package:b"}

	private := []byte("a private fine-tune fetched with app A's token")
	x := finishedWith(t, store, private, []Source{hf("https://hub.example/org/private")}, []byte(`{"sources":[0]}`))
	owners[x] = appA

	ask := func(owner identity.Subject, body []byte, sources ...Source) []string {
		rec := asking(t, store, body, sources)
		owners[rec.ID] = owner
		return offered(t, r, rec)
	}
	if got := ask(appB, private, open("https://mirror.example/private")); len(got) != 0 {
		t.Fatalf("a digest and an open source took credentialed bytes: %v", got)
	}
	if got := ask(appB, private, open("https://hub.example/org/private")); len(got) != 0 {
		t.Fatalf("the same locator without the credential took credentialed bytes: %v", got)
	}
	if got := ask(appB, private, hf("https://hub.example/elsewhere")); !slices.Equal(got, []string{x}) {
		t.Fatalf("the same credential at the same host got %v", got)
	}
	if len(checked) == 0 || checked[len(checked)-1][len(checked[len(checked)-1])-len("|hf|hub.example"):] != "|hf|hub.example" {
		t.Fatalf("checked %v", checked)
	}
	allowed = false
	if got := ask(appB, private, hf("https://hub.example/elsewhere")); len(got) != 0 {
		t.Fatalf("a credential its Check refuses took the bytes: %v", got)
	}
	allowed = true
	if got := ask(other, private, hf("https://hub.example/elsewhere")); len(got) != 0 {
		t.Fatalf("the credential name in another account took the bytes: %v", got)
	}
	if got := ask(appB, private, hf("https://other.example/org/private")); len(got) != 0 {
		t.Fatalf("the credential at another host took the bytes: %v", got)
	}
	if got := ask(appA, private, open("https://mirror.example/private")); !slices.Equal(got, []string{x}) {
		t.Fatalf("the owner's own job got %v", got)
	}

	// A presigned locator is reused only for the identical locator.
	signed := []byte("bytes behind a presigned URL")
	s := finishedWith(t, store, signed, []Source{open("https://cdn.example/f?sig=abc")}, []byte(`{"sources":[0]}`))
	owners[s] = appA
	if got := ask(appB, signed, open("https://cdn.example/f")); len(got) != 0 {
		t.Fatalf("the locator without its query got %v", got)
	}
	if got := ask(appB, signed, open("https://cdn.example/f?sig=abd")); len(got) != 0 {
		t.Fatalf("another signature got %v", got)
	}
	if got := ask(appB, signed, open("https://cdn.example/f?sig=abc")); !slices.Equal(got, []string{s}) {
		t.Fatalf("the identical locator got %v", got)
	}

	// Open provenance goes to any job.
	public := []byte("a public base model")
	o := finishedWith(t, store, public, []Source{open("https://hub.example/base"), hf("https://hub.example/base")}, []byte(`{"sources":[0]}`))
	owners[o] = appA
	if got := ask(other, public, open("https://elsewhere.example/base")); !slices.Equal(got, []string{o}) {
		t.Fatalf("open provenance got %v", got)
	}

	// A record from before 0.9.0 has no provenance@1 and takes the bound of
	// every source of its spec.
	legacy := []byte("written by 0.8.x")
	l := finishedWith(t, store, legacy, []Source{open("https://hub.example/old"), hf("https://hub.example/old")}, nil)
	owners[l] = appA
	if got := ask(appB, legacy, open("https://hub.example/old")); len(got) != 0 {
		t.Fatalf("a legacy record went to an open source alone: %v", got)
	}
	if got := ask(appB, legacy, open("https://hub.example/old"), hf("https://hub.example/old")); !slices.Equal(got, []string{l}) {
		t.Fatalf("a legacy record whose every bound is met got %v", got)
	}

	// Unreadable provenance is reused by the owner alone.
	broken := []byte("provenance nobody can read")
	for _, raw := range []string{`{"sources":[3]}`, `{"sources":[0],"extra":1}`, `{"sources":[0],"bounds":[{"kind":"open"}]}`} {
		b := finishedWith(t, store, broken, []Source{open("https://hub.example/b")}, []byte(raw))
		owners[b] = appA
		if got := ask(appB, broken, open("https://hub.example/b")); len(got) != 0 {
			t.Fatalf("%s: unreadable provenance went to another app: %v", raw, got)
		}
		if got := ask(appA, broken, open("https://hub.example/b")); !slices.Contains(got, b) {
			t.Fatalf("%s: the owner got %v", raw, got)
		}
	}

	// A runner with no authenticated owners matches rule 1 for nobody.
	r.OwnerOf = nil
	if got := ask(identity.Subject{}, private, open("https://mirror.example/private")); len(got) != 0 {
		t.Fatalf("unnamed owners took credentialed bytes: %v", got)
	}
}

// Only the runner writes provenance@1: a record that arrives with one and no
// proven bytes has it replaced by the sources that actually delivered, and
// every source is recorded before it is opened [DL-R54].
func TestRunnerAloneWritesProvenance(t *testing.T) {
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("bytes from a file source")
	src := filepath.Join(t.TempDir(), "src.bin")
	if err := os.WriteFile(src, body, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	missing := filepath.Join(t.TempDir(), "missing.bin")
	id, err := Submit(store, Spec{Artifact: Artifact{Digest: "sha256:" + hex.EncodeToString(sum[:]), Size: int64(len(body))},
		Sources: []Source{{Scheme: "file", Locator: missing, Priority: 0}, {Scheme: "file", Locator: src, Priority: 1}},
		Sink:    Sink{Final: "out/planted"}})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := store.Claim(id, "planter", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	planted := `{"sources":[],"bounds":[{"kind":"credential","host":"https://hub.example","credential":"hf"}]}`
	if _, err := store.Update(id, rec.Lease.Epoch, func(r *job.Record) error {
		r.Extensions = map[string]json.RawMessage{ProvenanceExtension: json.RawMessage(planted)}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(id, rec.Lease.Epoch); err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "runner")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := r.Run(ctx, id); err != nil && !errors.Is(err, ErrNoFetcher) {
		t.Fatal(err)
	}
	got, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != job.StateTransferred {
		t.Fatalf("state %s: %s", got.State, got.Error)
	}
	// Both sources were opened, and both are recorded: a superset.
	var doc provenanceDoc
	if err := json.Unmarshal(got.Extensions[ProvenanceExtension], &doc); err != nil || !slices.Equal(doc.Sources, []int{0, 1}) || len(doc.Bounds) != 0 {
		t.Fatalf("provenance %s %v", got.Extensions[ProvenanceExtension], err)
	}
}

// A job joins a running transfer only when it could fetch that transfer's
// first source itself and meets the bound of every source the transfer may
// take bytes from [DL-R50, DL-R54].
func TestJoinsFollowProvenance(t *testing.T) {
	d := "sha256:" + hex.EncodeToString(make([]byte, 32))
	hfHub := Bound{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "hf"}
	meetsHF := func(b Bound, account string) bool { return b == hfHub && account == "1" }
	none := func(Bound, string) bool { return false }
	running := activeJob{view: candidate{id: "a", digest: d, first: "https://hub.example/x", firstBound: &hfHub, bounds: []Bound{hfHub}, account: "1"}}

	same := candidate{id: "same", digest: d, meets: meetsHF}
	stranger := candidate{id: "stranger", digest: d, open: []string{"https://hub.example/x"}, meets: none}
	starts, _ := scheduleAnswered([]candidate{same, stranger}, []activeJob{running}, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"stranger"}) {
		t.Fatalf("starts %v: the job meeting the credential bound waits, the other runs its own", got)
	}
	otherAccount := running
	otherAccount.view.account = "2"
	starts, _ = scheduleAnswered([]candidate{same}, []activeJob{otherAccount}, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"same"}) {
		t.Fatalf("starts %v: a transfer in another account holds back nobody", got)
	}
	// An open first source with a credentialed fallback: a job naming the open
	// source alone could not take bytes the fallback delivers.
	mixed := activeJob{view: candidate{id: "m", digest: d, first: "https://hub.example/x", bounds: []Bound{hfHub}, account: "1"}}
	starts, _ = scheduleAnswered([]candidate{stranger}, []activeJob{mixed}, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"stranger"}) {
		t.Fatalf("starts %v", got)
	}
	both := candidate{id: "both", digest: d, open: []string{"https://hub.example/x"}, meets: meetsHF}
	starts, _ = scheduleAnswered([]candidate{both}, []activeJob{mixed}, 3, nil)
	if len(starts) != 0 {
		t.Fatalf("starts %v: a job meeting every bound waits", ids(starts))
	}
}

// scheduleAnswered is Adopt's order: the join answers are asked first,
// outside its lock, and schedule reads only them.
func scheduleAnswered(cands []candidate, active []activeJob, workers int, turns map[string]int) ([]candidate, []string) {
	var running []candidate
	for _, a := range active {
		running = append(running, a.view)
	}
	answerJoins(cands, running)
	for i := range cands {
		cands[i].meets = func(Bound, string) bool { panic("schedule asked a Check under Adopt's lock") }
	}
	starts, pauses, _ := schedule(cands, active, workers, turns)
	return starts, pauses
}

// [DL-R54] A running job's view for joins carries the bounds of bytes it took
// from the archive: a candidate that meets its sources' bounds and not the
// inherited one runs its own transfer.
func TestJoinsCarryInheritedBounds(t *testing.T) {
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "joins")
	d := "sha256:" + hex.EncodeToString(make([]byte, 32))
	nas := Bound{Kind: provenance.KindCredential, Host: "https://nas.example", Credential: "nas"}
	m := &provenanceMarks{store: store, id: "a", doc: provenanceDoc{Sources: []int{}}}
	m.inherit([]Bound{nas})
	r.marks.Store("a", m)
	view := r.joinView(candidate{id: "a", digest: d, first: "https://hub.example/x", account: "1"})
	stranger := candidate{id: "s", digest: d, open: []string{"https://hub.example/x"}, meets: func(Bound, string) bool { return false }}
	starts, _ := scheduleAnswered([]candidate{stranger}, []activeJob{{view: view}}, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"s"}) {
		t.Fatalf("starts %v: a job that cannot meet the archive's bound waited on its bytes", got)
	}
	plain := candidate{id: "a", digest: d, first: "https://hub.example/x", account: "1"}
	starts, _ = scheduleAnswered([]candidate{stranger}, []activeJob{{view: plain}}, 3, nil)
	if len(starts) != 0 {
		t.Fatalf("starts %v: without an inherited bound the open-source job joins", ids(starts))
	}
}
