package serve

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// holdOrigin serves a distinct body per path over https and answers the first
// request to a path in refuse with that status and a Retry-After of a minute,
// longer than a request waits in place [DL-R49].
type holdOrigin struct {
	bodies map[string][]byte
	refuse map[string]int

	mu       sync.Mutex
	requests []holdRequest
}

type holdRequest struct {
	path string
	auth string
	at   time.Time
}

func (o *holdOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	o.requests = append(o.requests, holdRequest{path: r.URL.Path, auth: r.Header.Get("Authorization"), at: time.Now()})
	status, refuse := o.refuse[r.URL.Path]
	if refuse {
		delete(o.refuse, r.URL.Path)
	}
	body, ok := o.bodies[r.URL.Path]
	o.mu.Unlock()
	if refuse {
		w.Header().Set("Retry-After", "60")
		w.WriteHeader(status)
		return
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.Write(body)
}

// asked is how many requests reached path.
func (o *holdOrigin) asked(path string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, r := range o.requests {
		if r.path == path {
			n++
		}
	}
	return n
}

func (o *holdOrigin) refused(path string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	_, waiting := o.refuse[path]
	return !waiting
}

// holdRequestOf is a request for body at locator, naming credential when it
// is not empty.
func holdRequestOf(body []byte, locator, credential string) []byte {
	return request.Encode(&request.Request{
		Artifact: request.Artifact{Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), Size: int64(len(body))},
		Sources:  []request.Source{{Scheme: "https", Locator: locator, Credential: credential}},
	})
}

// submitHold submits raw as app, with the credentials guarantee when it names
// a credential.
func submitHold(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, key string, raw []byte, credentialed bool) api.RequestIdentity {
	t.Helper()
	bound := p.BindBinding(app)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	id := api.RequestIdentity{Key: key, HistoryEpoch: window.HistoryEpoch}
	s := api.Submission{Identity: id, Kind: download.Kind, Spec: raw}
	if credentialed {
		s.RequiredGuarantees = []string{CredentialGuarantee}
	}
	v, err := bound.Submit(s)
	if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted {
		t.Fatalf("submit %s: %+v %v", key, v, err)
	}
	return id
}

// freshHostWaits gives the test its own host-wait file and leaves the
// process holding nothing afterwards.
func freshHostWaits(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, download.HostWaitsName)
	download.UseHostWaits(path)
	t.Cleanup(func() {
		download.UseHostWaits(filepath.Join(dir, "cleared.json"))
		download.UseHostWaits("")
	})
	return path
}

func holdProvider(t *testing.T, root string) *acceptanceprovider.Provider {
	t.Helper()
	applier := &switchApplier{check: "applied", apply: "applied"}
	p, err := acceptanceprovider.OpenWithExecutor(root, "holds-owner", HTTPExecution{NetworkCost: noCostSource, Credentials: applier})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func completeAs(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, id api.RequestIdentity, what string) {
	t.Helper()
	// The origin's Retry-After is a minute: a download the hold wrongly
	// stopped completes only after it, so the wait ends 10 s before.
	waitFor(t, what, min(testWait(t), 50*time.Second), func() bool { return stateAs(t, p, app, id).State == api.WorkStateComplete })
}

// stillUnasked fails when path is asked during the next few seconds.
func stillUnasked(t *testing.T, o *holdOrigin, path, why string) {
	t.Helper()
	end := time.Now().Add(2 * time.Second)
	for time.Now().Before(end) {
		if n := o.asked(path); n != 0 {
			t.Fatalf("%s: %s was asked %d times", why, path, n)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// App A's credentialed 429 holds that credential at that host: app B's
// anonymous download there runs at once, and A's next download naming the
// same credential there is not started [DL-R53].
func TestHTTPExecutionCredentialHoldLeavesAnonymousRunning(t *testing.T) {
	fastService(t)
	freshHostWaits(t)
	origin := &holdOrigin{bodies: map[string][]byte{"/a": testBody(40 << 10), "/a2": testBody(41 << 10), "/b": testBody(42 << 10)}, refuse: map[string]int{"/a": http.StatusTooManyRequests}}
	server := newTrustedTLSServer(t, origin)
	p := holdProvider(t, t.TempDir())
	a, b := appBinding(t, "app-a.exe"), appBinding(t, "app-b.exe")
	submitHold(t, p, a, "a", holdRequestOf(origin.bodies["/a"], server.URL+"/a", "hf"), true)
	execute(t, p)
	waitFor(t, "the credentialed 429", testWait(t), func() bool { return origin.refused("/a") })
	anonymous := submitHold(t, p, b, "b", holdRequestOf(origin.bodies["/b"], server.URL+"/b", ""), false)
	submitHold(t, p, a, "a2", holdRequestOf(origin.bodies["/a2"], server.URL+"/a2", "hf"), true)
	completeAs(t, p, b, anonymous, "app B's anonymous download")
	if !bytes.Equal(resultAs(t, p, b, anonymous), origin.bodies["/b"]) {
		t.Fatal("app B read bytes that differ from the origin's")
	}
	stillUnasked(t, origin, "/a2", "a download naming the held credential")
	if n := origin.asked("/a"); n != 1 {
		t.Fatalf("the held credential's own download was asked %d times", n)
	}
}

// An anonymous 429 holds every anonymous request to that host and leaves a
// download naming a credential running there [DL-R53].
func TestHTTPExecutionAnonymousHoldLeavesCredentialRunning(t *testing.T) {
	fastService(t)
	freshHostWaits(t)
	origin := &holdOrigin{bodies: map[string][]byte{"/b": testBody(40 << 10), "/b2": testBody(41 << 10), "/a": testBody(42 << 10)}, refuse: map[string]int{"/b": http.StatusTooManyRequests}}
	server := newTrustedTLSServer(t, origin)
	p := holdProvider(t, t.TempDir())
	a, b := appBinding(t, "app-a.exe"), appBinding(t, "app-b.exe")
	submitHold(t, p, b, "b", holdRequestOf(origin.bodies["/b"], server.URL+"/b", ""), false)
	execute(t, p)
	waitFor(t, "the anonymous 429", testWait(t), func() bool { return origin.refused("/b") })
	credentialed := submitHold(t, p, a, "a", holdRequestOf(origin.bodies["/a"], server.URL+"/a", "hf"), true)
	submitHold(t, p, a, "b2", holdRequestOf(origin.bodies["/b2"], server.URL+"/b2", ""), false)
	completeAs(t, p, a, credentialed, "app A's credentialed download")
	stillUnasked(t, origin, "/b2", "another app's anonymous download")
}

// A 503 with Retry-After holds the whole host: anonymous and credentialed
// requests alike [DL-R53].
func TestHTTPExecutionServiceUnavailableHoldsTheHost(t *testing.T) {
	fastService(t)
	freshHostWaits(t)
	origin := &holdOrigin{bodies: map[string][]byte{"/x": testBody(40 << 10), "/y": testBody(41 << 10), "/a": testBody(42 << 10)}, refuse: map[string]int{"/x": http.StatusServiceUnavailable}}
	server := newTrustedTLSServer(t, origin)
	p := holdProvider(t, t.TempDir())
	a, b := appBinding(t, "app-a.exe"), appBinding(t, "app-b.exe")
	submitHold(t, p, b, "x", holdRequestOf(origin.bodies["/x"], server.URL+"/x", ""), false)
	execute(t, p)
	waitFor(t, "the 503", testWait(t), func() bool { return origin.refused("/x") })
	submitHold(t, p, a, "a", holdRequestOf(origin.bodies["/a"], server.URL+"/a", "hf"), true)
	submitHold(t, p, b, "y", holdRequestOf(origin.bodies["/y"], server.URL+"/y", ""), false)
	stillUnasked(t, origin, "/a", "a credentialed download during the host's 503")
	stillUnasked(t, origin, "/y", "an anonymous download during the host's 503")
}

// A host's Retry-After outlives the runtime: the file keeps the held key and
// no secret, a restarted execution reads it and sends that key nothing
// before its time, and the other keys at the host still run [DL-R53].
func TestHTTPExecutionHostWaitSurvivesRestart(t *testing.T) {
	fastService(t)
	path := freshHostWaits(t)
	origin := &holdOrigin{bodies: map[string][]byte{"/a": testBody(40 << 10), "/a2": testBody(41 << 10), "/b": testBody(42 << 10)}, refuse: map[string]int{"/a": http.StatusTooManyRequests}}
	server := newTrustedTLSServer(t, origin)
	a, b := appBinding(t, "app-a.exe"), appBinding(t, "app-b.exe")

	// The first runtime meets the 429 and stops.
	first := holdProvider(t, t.TempDir())
	submitHold(t, first, a, "a", holdRequestOf(origin.bodies["/a"], server.URL+"/a", "hf"), true)
	t.Run("first runtime", func(t *testing.T) {
		execute(t, first)
		waitFor(t, "the credentialed 429", testWait(t), func() bool { return origin.refused("/a") })
		waitFor(t, "the hold on disk", testWait(t), func() bool {
			raw, err := os.ReadFile(path)
			return err == nil && strings.Contains(string(raw), `"credential":"hf"`)
		})
	})
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "secret") || strings.Contains(string(raw), "Bearer") {
		t.Fatalf("the host-wait file holds a secret: %s", raw)
	}
	if !strings.Contains(string(raw), `"account":"`+a.Subject.Account+`"`) {
		t.Fatalf("the host-wait file does not name the credential's account: %s", raw)
	}

	// A restarted runtime starts with nothing in memory and reads the file.
	download.UseHostWaits(filepath.Join(t.TempDir(), "empty.json"))
	download.UseHostWaits(path)
	second := holdProvider(t, t.TempDir())
	execute(t, second)
	submitHold(t, second, a, "a2", holdRequestOf(origin.bodies["/a2"], server.URL+"/a2", "hf"), true)
	anonymous := submitHold(t, second, b, "b", holdRequestOf(origin.bodies["/b"], server.URL+"/b", ""), false)
	completeAs(t, second, b, anonymous, "an anonymous download after the restart")
	stillUnasked(t, origin, "/a2", "the held credential after a restart")
}

// A corrupt host-wait file holds nothing, and downloads run [DL-R53].
func TestHTTPExecutionCorruptHostWaitsFailOpen(t *testing.T) {
	fastService(t)
	path := freshHostWaits(t)
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	download.UseHostWaits(path)
	origin := &holdOrigin{bodies: map[string][]byte{"/b": testBody(40 << 10)}}
	server := newTrustedTLSServer(t, origin)
	p := holdProvider(t, t.TempDir())
	b := appBinding(t, "app-b.exe")
	id := submitHold(t, p, b, "b", holdRequestOf(origin.bodies["/b"], server.URL+"/b", ""), false)
	execute(t, p)
	completeAs(t, p, b, id, "a download beside a corrupt host-wait file")
}
