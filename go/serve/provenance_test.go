package serve

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	archive "github.com/openabstractions/abstraction-download/go/archive"
	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	identity "github.com/openabstractions/abstraction-identity"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// gatedOrigin serves body over https. Paths under /private answer 401
// without an Authorization header. It counts every request by path.
type gatedOrigin struct {
	mu   sync.Mutex
	hits map[string]int
	url  string
}

func newGatedOrigin(t *testing.T, body []byte) *gatedOrigin {
	t.Helper()
	o := &gatedOrigin{hits: map[string]int{}}
	srv := newTrustedTLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.mu.Lock()
		o.hits[r.URL.Path]++
		o.mu.Unlock()
		if strings.HasPrefix(r.URL.Path, "/private") && r.Header.Get("Authorization") == "" {
			http.Error(w, "token required", http.StatusUnauthorized)
			return
		}
		http.ServeContent(w, r, "model.bin", time.Unix(1, 0), bytes.NewReader(body))
	}))
	o.url = srv.URL
	return o
}

func (o *gatedOrigin) count(path string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.hits[path]
}

// provenanceService is the download service on its own job store, run one
// job at a time so a test can change the applier between them.
type provenanceService struct {
	t      *testing.T
	root   string
	p      *acceptanceprovider.Provider
	body   []byte
	digest string
}

func newProvenanceService(t *testing.T, e HTTPExecution, body []byte) *provenanceService {
	t.Helper()
	fastService(t)
	root := t.TempDir()
	p, err := acceptanceprovider.OpenWithExecutor(root, "owner", e)
	if err != nil {
		t.Fatal(err)
	}
	return &provenanceService{t: t, root: root, p: p, body: body, digest: fmt.Sprintf("sha256:%x", sha256.Sum256(body))}
}

// submit admits a download of the service's body by binding, naming
// sources; a source "cred:<url>" names the credential hf.
func (s *provenanceService) submit(b acceptanceprovider.Binding, key string, sources ...string) (api.RequestIdentity, string) {
	s.t.Helper()
	window, err := s.p.BindBinding(b).GetHistoryWindow()
	if err != nil {
		s.t.Fatal(err)
	}
	var list []request.Source
	required := []string{}
	for _, src := range sources {
		credential := ""
		if rest, ok := strings.CutPrefix(src, "cred:"); ok {
			src, credential = rest, "hf"
			required = []string{CredentialGuarantee}
		}
		list = append(list, request.Source{Scheme: strings.SplitN(src, ":", 2)[0], Locator: src, Credential: credential})
	}
	id := api.RequestIdentity{Key: key, HistoryEpoch: window.HistoryEpoch}
	spec := request.Encode(&request.Request{Artifact: request.Artifact{Digest: s.digest, Size: int64(len(s.body))}, Sources: list})
	v, err := s.p.BindBinding(b).Submit(api.Submission{Identity: id, Kind: download.Kind, Spec: spec, RequiredGuarantees: required})
	if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted {
		s.t.Fatalf("submit %s: %+v %v", key, v, err)
	}
	return id, v.Receipt.OperationID
}

// run executes until the job is complete with the service's bytes, then
// stops the executor.
func (s *provenanceService) run(b acceptanceprovider.Binding, id api.RequestIdentity) {
	s.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.p.Execute(ctx) }()
	defer func() { cancel(); <-done }()
	waitFor(s.t, id.Key+" to complete", 20*time.Second, func() bool {
		v, err := s.p.BindOperationsBinding(b).ObserveWork(id)
		if err != nil || v.Snapshot == nil {
			s.t.Fatalf("observe %s: %+v %v", id.Key, v, err)
		}
		if f := v.Snapshot.Failure; f != nil && v.Snapshot.State == api.WorkStateFailed {
			s.t.Fatalf("%s failed: %s", id.Key, f.Message)
		}
		return v.Snapshot.State == api.WorkStateComplete
	})
	var got []byte
	for {
		read, err := s.p.BindOperationsBinding(b).ReadResult(id, int64(len(got)), 65536)
		if err != nil || read.Chunk == nil {
			s.t.Fatalf("result of %s at %d: %+v %v", id.Key, len(got), read, err)
		}
		got = append(got, read.Chunk.Data...)
		if read.Chunk.EOF {
			break
		}
	}
	if !bytes.Equal(got, s.body) {
		s.t.Fatalf("result of %s differs", id.Key)
	}
}

func (s *provenanceService) fetch(b acceptanceprovider.Binding, key string, sources ...string) string {
	s.t.Helper()
	id, op := s.submit(b, key, sources...)
	s.run(b, id)
	return op
}

// App B, knowing only the digest of a file app A fetched with its token,
// makes the origin send it again; B naming the same credential at that host
// reuses it, until the applier's Check refuses B; a presigned locator is
// reused only for the identical locator; a record from before 0.9.0 takes
// the bound of every source it names [DL-R54].
func TestServiceReusesBytesOnlyUnderTheirProvenance(t *testing.T) {
	body := testBody(300<<10 + 7)
	origin := newGatedOrigin(t, body)
	applier := &switchApplier{check: "applied", apply: "applied"}
	s := newProvenanceService(t, HTTPExecution{Credentials: applier}, body)
	appA, appB := appBinding(t, "app-a"), appBinding(t, "app-b")

	a := s.fetch(appA, "a-private", "cred:"+origin.url+"/private/a")
	if origin.count("/private/a") == 0 {
		t.Fatal("app A fetched nothing")
	}
	rec := record(t, s.root, a)
	var doc struct{ Sources []int }
	if err := json.Unmarshal(rec.Extensions[download.ProvenanceExtension], &doc); err != nil || len(doc.Sources) != 1 || doc.Sources[0] != 0 {
		t.Fatalf("provenance %s %v", rec.Extensions[download.ProvenanceExtension], err)
	}

	// The same credential at the same host: reused, after a Check for B.
	s.fetch(appB, "b-credential", "cred:"+origin.url+"/private/b")
	if n := origin.count("/private/b"); n != 0 {
		t.Fatalf("app B naming the credential went to the origin %d times", n)
	}
	applier.mu.Lock()
	quiet := strings.Join(applier.quietChecked, ",")
	asking := 0
	for _, c := range applier.subjectChecked {
		if strings.Contains(c, appB.Subject.Program+"|hf|") {
			asking++
		}
	}
	applier.mu.Unlock()
	if !strings.Contains(quiet, appB.Subject.Program+"|hf|127.0.0.1") {
		t.Fatalf("no quiet Check for app B at reuse: %s", quiet)
	}
	// Admission asked once; reuse at execution asks nobody (DL-K4).
	if asking != 1 {
		t.Fatalf("app B's credential was checked asking %d times; admission alone may ask", asking)
	}

	// Revoked after admission: app C's request fetches again. B's copy
	// carries A's bound with it, and B alone takes it as its owner.
	appC, appD := appBinding(t, "app-c"), appBinding(t, "app-d")
	id, _ := s.submit(appC, "c-revoked", "cred:"+origin.url+"/private/c")
	applier.set("revoked", "applied")
	s.run(appC, id)
	if origin.count("/private/c") == 0 {
		t.Fatal("a job whose credential Check refuses reused credentialed bytes")
	}
	applier.set("applied", "applied")

	// The digest and an open source: the origin sends the bytes again.
	s.fetch(appD, "d-digest", origin.url+"/public/d")
	if origin.count("/public/d") == 0 {
		t.Fatal("app D took app A's credentialed bytes knowing only their digest")
	}

	// A presigned locator: only the identical locator reuses. Each probe runs
	// on its own store, so no copy an earlier probe proved serves it.
	signedBody := testBody(200<<10 + 3)
	signed := newGatedOrigin(t, signedBody)
	q := newProvenanceService(t, HTTPExecution{}, signedBody)
	q.fetch(appA, "signed", signed.url+"/signed?sig=abc")
	q.fetch(appB, "unsigned", signed.url+"/signed")
	if n := signed.count("/signed"); n < 2 {
		t.Fatalf("the locator without its query reused presigned bytes (%d requests)", n)
	}
	q = newProvenanceService(t, HTTPExecution{}, signedBody)
	q.fetch(appA, "signed", signed.url+"/signed?sig=abc")
	before := signed.count("/signed")
	q.fetch(appB, "identical", signed.url+"/signed?sig=abc")
	if signed.count("/signed") != before {
		t.Fatal("the identical presigned locator fetched again")
	}
}

// A finished record from before 0.9.0 carries no provenance@1 and takes the
// bound of every source it names: an open source that delivered first no
// longer opens it to every app [DL-R54].
func TestServiceTreatsALegacyRecordByItsStrictestSource(t *testing.T) {
	body := testBody(250<<10 + 11)
	origin := newGatedOrigin(t, body)
	applier := &switchApplier{check: "applied", apply: "applied"}
	s := newProvenanceService(t, HTTPExecution{Credentials: applier}, body)
	appA, appB := appBinding(t, "app-a"), appBinding(t, "app-b")
	a := s.fetch(appA, "a", origin.url+"/public/a", "cred:"+origin.url+"/private/a")
	if origin.count("/private/a") != 0 {
		t.Fatal("the credentialed fallback was opened")
	}
	var recorded struct{ Sources []int }
	if err := json.Unmarshal(record(t, s.root, a).Extensions[download.ProvenanceExtension], &recorded); err != nil || len(recorded.Sources) != 1 || recorded.Sources[0] != 0 {
		t.Fatalf("the open source alone delivered: %+v %v", recorded, err)
	}
	// As 0.8.x wrote it, without provenance@1.
	path := filepath.Join(s.root, "jobs", a+".json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	if err := dec.Decode(&doc); err != nil {
		t.Fatal(err)
	}
	delete(doc["extensions"].(map[string]any), download.ProvenanceExtension)
	if raw, err = json.MarshalIndent(doc, "", "  "); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	// App B with an open source of its own: the strictest bound, the
	// credential, is not met, and the origin sends the bytes again.
	s.fetch(appB, "b", origin.url+"/public/b")
	if origin.count("/public/b") == 0 {
		t.Fatal("a legacy record went to an app that meets only its open source")
	}
}

// An archive entry is filled into a download only when the download meets
// the bounds its sidecar names. Without a sidecar it is open, and with one
// that cannot be read it serves no download [DL-R54].
func TestServiceFillsFromTheArchiveUnderTheEntrysProvenance(t *testing.T) {
	body := testBody(2<<20 + 9)
	sum := sha256.Sum256(body)
	sha := hex.EncodeToString(sum[:])
	entry := archiveFolder(t, body, sha)
	origin := newGatedOrigin(t, body)
	host, err := url.Parse(origin.url)
	if err != nil {
		t.Fatal(err)
	}
	applier := &switchApplier{check: "applied", apply: "applied"}
	app := appBinding(t, "app-b")
	// A credential bound in the archive names the account whose credential
	// fetched the bytes; one naming another account, or none, serves no job.
	bound := func(account string) string {
		if account == "" {
			return fmt.Sprintf(`{"bounds":[{"kind":"credential","host":"https://%s","credential":"hf"}]}`, host.Host)
		}
		return fmt.Sprintf(`{"bounds":[{"kind":"credential","host":"https://%s","credential":"hf","account":"%s"}]}`, host.Host, account)
	}
	// The runtime's own account keeps its key with its state; the archive
	// bound names it by a tag over this entry's digest [DL-R54].
	keyFile := filepath.Join(t.TempDir(), download.AccountKeyName)
	download.UseAccountKey(keyFile, app.Subject.AccountKind, app.Subject.Account)
	t.Cleanup(func() { download.UseAccountKey("", "", "") })
	key, ok := download.LocalAccountKey(identity.Subject{AccountKind: app.Subject.AccountKind, Account: app.Subject.Account})
	if !ok {
		t.Fatal("the runtime's account has no key")
	}
	if _, ok := download.LocalAccountKey(identity.Subject{AccountKind: app.Subject.AccountKind, Account: app.Subject.Account + "-other"}); ok {
		t.Fatal("another account was given the runtime account's key")
	}
	sidecar := bound(provenance.AccountTag(key, sha))
	try := func(key, source string) {
		t.Helper()
		s := newProvenanceService(t, HTTPExecution{Credentials: applier, Archive: archive.Service{}}, body)
		s.fetch(app, key, source)
	}
	if err := os.WriteFile(entry+".source", []byte(sidecar), 0o600); err != nil {
		t.Fatal(err)
	}
	try("open", origin.url+"/public/open")
	if origin.count("/public/open") == 0 {
		t.Fatal("a download that does not name the credential was filled from a credentialed entry")
	}
	try("credential", "cred:"+origin.url+"/private/credential")
	if n := origin.count("/private/credential"); n != 0 {
		t.Fatalf("the download naming the credential went to the origin %d times", n)
	}
	// No tag, and this account's identifier under another machine's key.
	for _, other := range []string{"", provenance.AccountTag(bytes.Repeat([]byte{9}, 32), sha)} {
		if err := os.WriteFile(entry+".source", []byte(bound(other)), 0o600); err != nil {
			t.Fatal(err)
		}
		key := "account-" + fmt.Sprint(len(other))
		if other == "" {
			key = "account-none"
		}
		try(key, "cred:"+origin.url+"/private/"+key)
		if origin.count("/private/"+key) == 0 {
			t.Fatalf("a credential bound of account %q filled another account's download", other)
		}
	}
	if err := os.Remove(entry + ".source"); err != nil {
		t.Fatal(err)
	}
	try("no-sidecar", origin.url+"/public/no-sidecar")
	if n := origin.count("/public/no-sidecar"); n != 0 {
		t.Fatalf("an entry without a sidecar is open, and the origin was asked %d times", n)
	}
	if err := os.WriteFile(entry+".source", []byte(`{"bounds":[{"kind":"credential"}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	try("corrupt", "cred:"+origin.url+"/private/corrupt")
	if origin.count("/private/corrupt") == 0 {
		t.Fatal("an entry with an unreadable sidecar served a download")
	}

	// A lost key: the restarted runtime makes a new one, and the bound
	// tagged under the old key serves no download.
	if err := os.WriteFile(entry+".source", []byte(sidecar), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, []byte("not a key"), 0o600); err != nil {
		t.Fatal(err)
	}
	download.UseAccountKey(keyFile, app.Subject.AccountKind, app.Subject.Account)
	fresh, ok := download.LocalAccountKey(identity.Subject{AccountKind: app.Subject.AccountKind, Account: app.Subject.Account})
	if !ok || bytes.Equal(fresh, key) {
		t.Fatal("a lost key was not replaced")
	}
	if kept, err := os.ReadFile(keyFile); err != nil || !strings.Contains(string(kept), hex.EncodeToString(fresh)) {
		t.Fatalf("the new key was not kept: %v", err)
	}
	try("lost-key", "cred:"+origin.url+"/private/lost-key")
	if origin.count("/private/lost-key") == 0 {
		t.Fatal("a bound tagged under a lost key served a download")
	}
}
