package download

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	identity "github.com/openabstractions/abstraction-identity"
	job "github.com/openabstractions/abstraction-job/go"
)

// [DL-R54] A delegate may fetch from any source of its job, with the
// credential each names. The bytes it delivers take every source's bound,
// whatever an earlier local attempt marked: another app naming only the
// digest and an open source fetches for itself.
func TestDelegatedBytesTakeEverySourcesBound(t *testing.T) {
	body, digest := payload(t, 16<<10)
	r, store, fd, root := newDelegatingRunner(t, body)
	owners := map[string]identity.Subject{}
	r.OwnerOf = func(id string) identity.Subject { return owners[id] }
	r.CheckCredential = func(string, Source, string) error { return nil }
	id := submit(t, store, root, digest, int64(len(body)),
		Source{Scheme: "https", Locator: "https://mirror.example/x"},
		Source{Scheme: "https", Locator: "https://hub.example/private", Priority: 1, Attrs: map[string]string{CredentialAttr: "hf"}})
	owners[id] = identity.Subject{Account: "1", Program: "package:a"}

	// An earlier local attempt marked only the open source before it failed.
	rec, err := store.Claim(id, "earlier", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(id, rec.Lease.Epoch, func(rr *job.Record) error {
		rr.Extensions = map[string]json.RawMessage{ProvenanceExtension: json.RawMessage(`{"sources":[0]}`)}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(id, rec.Lease.Epoch); err != nil {
		t.Fatal(err)
	}

	if err := r.Delegate(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	fd.advance(fd.handleOf(t, store, id), int64(len(body)), DelegateTransferred)
	if err := r.Reconcile(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	done, err := store.Load(id)
	if err != nil || done.State != job.StateTransferred {
		t.Fatalf("delegated job %+v %v", done, err)
	}
	var doc provenanceDoc
	if err := json.Unmarshal(done.Extensions[ProvenanceExtension], &doc); err != nil || len(doc.Sources) != 2 {
		t.Fatalf("delegated provenance %s %v", done.Extensions[ProvenanceExtension], err)
	}

	asker := asking(t, store, body, []Source{{Scheme: "https", Locator: "https://mirror.example/x"}})
	owners[asker.ID] = identity.Subject{Account: "1", Program: "package:b"}
	if got := offered(t, r, asker); len(got) != 0 {
		t.Fatalf("another app naming only an open source took delegated credentialed bytes: %v", got)
	}
}

// A lookup of a job's owner or account that fails answers empty and is asked
// again next time; what a runner kept about a job goes when its run ends
// (DL-R53, DL-R54).
func TestFailedOwnerLookupsAreAskedAgain(t *testing.T) {
	body, digest := payload(t, 4<<10)
	srv := serveOnce(t, body)
	r, store, root := newRunner(t)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "http", Locator: srv.URL + "/p.bin"})
	var owner identity.Subject
	account := ""
	r.OwnerOf = func(string) identity.Subject { return owner }
	r.AccountOf = func(string) string { return account }
	if got := r.ownerOf(id); got.Program != "" {
		t.Fatalf("owner %+v", got)
	}
	if got := r.accountOf(id); got != "" {
		t.Fatalf("account %q", got)
	}
	owner, account = identity.Subject{Account: "1", Program: "package:a"}, "1"
	if got := r.ownerOf(id); got != owner {
		t.Fatalf("a failed owner lookup was kept: %+v", got)
	}
	if got := r.accountOf(id); got != "1" {
		t.Fatalf("a failed account lookup was kept: %q", got)
	}
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if _, kept := r.owners.Load(id); kept {
		t.Fatal("the owner outlived the run")
	}
	if _, kept := r.accounts.Load(id); kept {
		t.Fatal("the account outlived the run")
	}
}

// An archive credential bound names the account whose credential fetched
// the bytes by a tag under that account's key, over the entry's digest; a
// job whose account has no key stamps nothing (DL-R54).
func TestKeptBoundsNameTheirAccount(t *testing.T) {
	const digest = "sha256:" + "ab0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd"
	r := NewRunner(nil, "stamp")
	owners := map[string]identity.Subject{"a": {AccountKind: "windows", Account: "S-1", Program: "package:a"}}
	r.OwnerOf = func(id string) identity.Subject { return owners[id] }
	keys := map[string][]byte{"S-1": bytes.Repeat([]byte{1}, 32), "S-2": bytes.Repeat([]byte{2}, 32)}
	r.AccountKey = func(o identity.Subject) ([]byte, bool) { k, ok := keys[o.Account]; return k, ok }
	hf := Bound{Kind: "credential", Host: "https://hub.example", Credential: "hf"}
	got := r.stampAccount("a", digest, []Bound{hf})
	if len(got) != 1 || got[0].Account == "" || got[0].Account != r.accountTag("a", digest) {
		t.Fatalf("stamped %+v", got)
	}
	if got := r.stampAccount("nobody", digest, []Bound{hf}); got[0].Account != "" {
		t.Fatalf("an ownerless job stamped %+v", got)
	}
	spec := Spec{Artifact: Artifact{Digest: digest}, Sources: []Source{{Scheme: "https", Locator: "https://hub.example/x", Attrs: map[string]string{CredentialAttr: "hf"}}}}
	owners["b"] = identity.Subject{AccountKind: "windows", Account: "S-2", Program: "package:b"}
	owners["c"] = identity.Subject{AccountKind: "windows", Account: "S-1", Program: "package:c"}
	stamped := r.stampAccount("a", digest, []Bound{hf})
	if r.meetsAll("b", spec, stamped, "", false) {
		t.Fatal("another account met an archive credential bound")
	}
	if !r.meetsAll("c", spec, stamped, "", false) {
		t.Fatal("the same account did not meet the archive credential bound")
	}
	if r.meetsAll("c", spec, []Bound{hf}, "", false) {
		t.Fatal("an archive credential bound naming no account was met")
	}
	// The tag is over the entry's digest: a bound kept for one entry meets
	// no job asking for another.
	other := spec
	other.Artifact.Digest = "sha256:" + strings.Repeat("cd", 32)
	if r.meetsAll("c", other, stamped, "", false) {
		t.Fatal("a tag kept for one entry met a job for another")
	}
}

// [DL-R54, amendment §2] One account identifier under two keys, as one uid
// on two machines, meets neither's bound; one account's two entries carry
// different tags; the tag is fixed for a key and a digest.
func TestAccountTagsLinkNoAccountOrEntry(t *testing.T) {
	one, two := bytes.Repeat([]byte{7}, 32), bytes.Repeat([]byte{8}, 32)
	x, y := "sha256:"+strings.Repeat("11", 32), "sha256:"+strings.Repeat("22", 32)
	if provenance.AccountTag(one, x) == provenance.AccountTag(two, x) {
		t.Fatal("one uid under two keys gave one tag")
	}
	if provenance.AccountTag(one, x) == provenance.AccountTag(one, y) {
		t.Fatal("one account's two entries share a tag")
	}
	if got := provenance.AccountTag(one, x); got != provenance.AccountTag(one, strings.ToUpper(x[7:])) || len(got) != 64 {
		t.Fatalf("tag %q", got)
	}
	if provenance.AccountTag(nil, x) != "" || provenance.AccountTag(one, "sha256:zz") != "" {
		t.Fatal("a missing key or a malformed digest gave a tag")
	}

	r := NewRunner(nil, "uid")
	owner := identity.Subject{AccountKind: "posix", Account: "1000", Program: "/usr/bin/app"}
	r.OwnerOf = func(string) identity.Subject { return owner }
	key := one
	r.AccountKey = func(identity.Subject) ([]byte, bool) { return key, true }
	hf := Bound{Kind: "credential", Host: "https://hub.example", Credential: "hf"}
	spec := Spec{Artifact: Artifact{Digest: x}, Sources: []Source{{Scheme: "https", Locator: "https://hub.example/x", Attrs: map[string]string{CredentialAttr: "hf"}}}}
	kept := r.stampAccount("job", x, []Bound{hf})
	if !r.meetsAll("job", spec, kept, "", false) {
		t.Fatal("the fetching account did not meet its own bound")
	}
	key = two // uid 1000 on another machine
	if r.meetsAll("job", spec, kept, "", false) {
		t.Fatal("uid 1000 under another machine's key met the bound")
	}
}
