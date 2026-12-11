package download

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	identity "github.com/openabstractions/abstraction-identity"
	job "github.com/openabstractions/abstraction-job/go"
)

// [DL-R54] The strictest provenance a delegated job takes keeps the bounds it
// inherited before, such as a same-owner copy of credentialed bytes, and an
// unreadable value stays unreadable.
func TestStrictestProvenanceKeepsInheritedBounds(t *testing.T) {
	spec := Spec{
		Artifact: Artifact{Digest: "sha256:" + string(bytes.Repeat([]byte("a"), 64)), Size: 1},
		Sources:  []Source{{Scheme: "https", Locator: "https://mirror.example/x"}},
		Sink:     Sink{Final: "final.bin"},
	}
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	inherited := Bound{Kind: provenance.KindCredential, Host: "https://huggingface.co", Credential: "hf"}
	kept, err := json.Marshal(provenanceDoc{Sources: []int{0}, Bounds: []Bound{inherited}})
	if err != nil {
		t.Fatal(err)
	}
	rec := &job.Record{Kind: Kind, Spec: raw, Extensions: map[string]json.RawMessage{ProvenanceExtension: kept}}
	if err := strictestProvenance(rec); err != nil {
		t.Fatal(err)
	}
	var doc provenanceDoc
	if err := json.Unmarshal(rec.Extensions[ProvenanceExtension], &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Sources) != 1 || len(doc.Bounds) != 1 || doc.Bounds[0] != inherited {
		t.Fatalf("strictest provenance %s dropped the inherited bound", rec.Extensions[ProvenanceExtension])
	}

	unreadable := json.RawMessage(`{"sources":[7]}`)
	rec.Extensions[ProvenanceExtension] = unreadable
	if err := strictestProvenance(rec); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rec.Extensions[ProvenanceExtension], unreadable) {
		t.Fatalf("an unreadable provenance became %s", rec.Extensions[ProvenanceExtension])
	}
}

// A join decision waits at most joinCheckBudget for a credential Check: a
// slow Check reads as not met, and its answer counts on a later pass.
func TestASlowCheckDoesNotHoldAJoinDecision(t *testing.T) {
	release := make(chan struct{})
	r := &Runner{}
	r.OwnerOf = func(string) identity.Subject { return identity.Subject{Account: "1", Program: "a"} }
	r.CheckCredential = func(string, Source, string) error { <-release; return nil }
	spec := Spec{Sources: []Source{{Scheme: "https", Locator: "https://huggingface.co/m", Attrs: map[string]string{CredentialAttr: "hf"}}}}
	b := Bound{Kind: provenance.KindCredential, Host: "https://huggingface.co", Credential: "hf"}
	meets := r.joinMeets("job", spec)

	began := time.Now()
	if meets(b, "1") {
		t.Fatal("a Check still running met the bound")
	}
	if took := time.Since(began); took > 3*joinCheckBudget {
		t.Fatalf("the decision waited %s for a slow Check", took)
	}
	close(release)
	deadline := time.Now().Add(5 * time.Second)
	for !meets(b, "1") {
		if time.Now().After(deadline) {
			t.Fatal("the Check's answer never counted")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A runner that names owners matches no unknown account with another.
func TestUnknownAccountsMeetNoBound(t *testing.T) {
	r := &Runner{}
	r.OwnerOf = func(string) identity.Subject { return identity.Subject{} }
	r.CheckCredential = func(string, Source, string) error { return nil }
	spec := Spec{Sources: []Source{{Scheme: "https", Locator: "https://huggingface.co/m", Attrs: map[string]string{CredentialAttr: "hf"}}}}
	b := Bound{Kind: provenance.KindCredential, Host: "https://huggingface.co", Credential: "hf"}
	if r.meets("job", spec, b, "", true) {
		t.Fatal("an unknown account met a bound of bytes fetched under an unknown account")
	}
	r.OwnerOf = func(string) identity.Subject { return identity.Subject{Account: "1"} }
	if !r.meets("job", spec, b, "1", true) {
		t.Fatal("the same known account did not meet its bound")
	}
}

// Two processes making the account key at once keep one key, and a read that
// fails for another reason makes no new key.
func TestTheAccountKeyIsMadeOnce(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "download-account.key")
	first := bytes.Repeat([]byte{1}, accountKeyBytes)
	second := bytes.Repeat([]byte{2}, accountKeyBytes)
	if placed, err := writeAccountKey(path, first, false); err != nil || !placed {
		t.Fatalf("first key: %v %v", placed, err)
	}
	if placed, err := writeAccountKey(path, second, false); err != nil || placed {
		t.Fatalf("a second process replaced the key: %v %v", placed, err)
	}
	got, err := loadAccountKey(path)
	if err != nil || !bytes.Equal(got, first) {
		t.Fatalf("loaded %x %v, want the first key", got, err)
	}

	// A path that cannot be read as a file is no missing key.
	folder := filepath.Join(dir, "folder.key")
	if err := os.Mkdir(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := loadAccountKey(folder); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an unreadable key path answered %v", err)
	}
	if st, err := os.Stat(folder); err != nil || !st.IsDir() {
		t.Fatal("an unreadable key path was replaced")
	}
}
