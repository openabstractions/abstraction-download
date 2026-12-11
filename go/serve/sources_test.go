package serve

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	archive "github.com/openabstractions/abstraction-download/go/archive"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// useSourceRecords gives the process a records file holding rates, each
// measured at. An empty map starts it empty.
func useSourceRecords(t *testing.T, at time.Time, rates map[string]float64) {
	t.Helper()
	path := filepath.Join(t.TempDir(), download.SourceRecordsName)
	if len(rates) > 0 {
		type rec struct {
			Source string    `json:"source"`
			Rate   float64   `json:"rate"`
			At     time.Time `json:"at"`
		}
		var list []rec
		for k, v := range rates {
			list = append(list, rec{Source: k, Rate: v, At: at})
		}
		raw, err := json.Marshal(map[string]any{"version": 1, "sources": list})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	download.UseSourceRecords(path)
	t.Cleanup(func() { download.UseSourceRecords("") })
}

// ownService is the download service on a fresh job store, with the
// archive and with oa as OA's own program.
func ownService(t *testing.T, oa acceptanceprovider.Binding, modelMember ...func(context.Context, string, download.Artifact) (download.ModelArchiveMember, error)) *acceptanceprovider.Provider {
	t.Helper()
	e := HTTPExecution{Archive: archive.Service{}, OwnRequest: func(_, program string) bool { return program == oa.Subject.Program }}
	if len(modelMember) != 0 {
		e.ClassifyModelMember = modelMember[0]
	}
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "owner", e)
	if err != nil {
		t.Fatal(err)
	}
	execute(t, p)
	return p
}

func completeBytes(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, key string, raw, body []byte) {
	t.Helper()
	id, _ := submitAs(t, p, app, key, raw)
	waitFor(t, key+" to complete", 30*time.Second, func() bool {
		return stateAs(t, p, app, id).State == api.WorkStateComplete
	})
	if !bytes.Equal(resultAs(t, p, app, id), body) {
		t.Fatalf("%s: the result differs", key)
	}
}

// OA's own download takes the archive first while nothing says it is slower
// and goes to the origin first once the records measure the archive clearly
// below it; an app's download checks the archive first whatever the records
// say; a record older than an hour is not believed. A throttled origin is
// measured as it serves, and the archive is measured as it copies [DL-R56,
// DL-R44, DL-S15].
func TestHTTPExecutionPrefersTheArchiveWhenFaster(t *testing.T) {
	fastService(t)
	oa, app := appBinding(t, "openabstractions"), appBinding(t, "app")
	archived := testBody(2<<20 + 3)
	plain := testBody(768<<10 + 1)
	sum := sha256.Sum256(archived)
	archiveFolder(t, archived, hex.EncodeToString(sum[:]))
	origin := &line{rate: 1 << 20, bodies: map[string][]byte{"/archived": archived, "/plain": plain}}
	srv := httptest.NewServer(origin)
	t.Cleanup(srv.Close)
	host := "http://" + strings.TrimPrefix(srv.URL, "http://")

	// Unmeasured: OA's own job takes the archive, and the archive is
	// measured.
	useSourceRecords(t, time.Now(), nil)
	completeBytes(t, ownService(t, oa), oa, "own-unmeasured", requestOf(t, archived, srv.URL+"/archived"), archived)
	if n := origin.total("/archived"); n != 0 {
		t.Fatalf("an unmeasured archive was passed over: the origin sent %d bytes", n)
	}
	// The origin is measured as it serves a file the archive lacks. The
	// archive copied at disk speed and the origin at 1 MiB/s, and OA's next
	// job takes the archive again.
	completeBytes(t, ownService(t, oa), app, "plain", requestOf(t, plain, srv.URL+"/plain"), plain)
	completeBytes(t, ownService(t, oa), oa, "own-measured", requestOf(t, archived, srv.URL+"/archived"), archived)
	if n := origin.total("/archived"); n != 0 {
		t.Fatalf("a faster archive was passed over: the origin sent %d bytes", n)
	}

	// The records say the archive, keyed "archive" in download-sources.json,
	// is far slower than this origin.
	slow := map[string]float64{"archive": 64 << 10, host: 64 << 20}
	useSourceRecords(t, time.Now(), slow)
	completeBytes(t, ownService(t, oa), oa, "own-slow-archive", requestOf(t, archived, srv.URL+"/archived"), archived)
	if n := origin.total("/archived"); n != len(archived) {
		t.Fatalf("OA's own job did not go to the faster origin first: it sent %d of %d bytes", n, len(archived))
	}
	// An app's job keeps the archive first [DL-R44].
	useSourceRecords(t, time.Now(), slow)
	completeBytes(t, ownService(t, oa), app, "app-slow-archive", requestOf(t, archived, srv.URL+"/archived"), archived)
	if n := origin.total("/archived"); n != len(archived) {
		t.Fatalf("an app's job went to its origin ahead of the archive: %d bytes", n)
	}
	// Records older than an hour are not believed: the archive is tried
	// again.
	useSourceRecords(t, time.Now().Add(-2*time.Hour), slow)
	completeBytes(t, ownService(t, oa), oa, "own-aged", requestOf(t, archived, srv.URL+"/archived"), archived)
	if n := origin.total("/archived"); n != len(archived) {
		t.Fatalf("an aged record still passed the archive over: %d bytes", n)
	}
}

func TestConfirmedModelChecksSlowArchiveBeforeAnySource(t *testing.T) {
	fastService(t)
	oa := appBinding(t, "openabstractions")
	model := testBody(1 << 20)
	modelDigest := sha256.Sum256(model)
	entry := archiveFolder(t, model, hex.EncodeToString(modelDigest[:]))
	other := testBody(60 << 20)
	otherDigest := sha256.Sum256(other)
	if err := os.WriteFile(filepath.Join(filepath.Dir(entry), hex.EncodeToString(otherDigest[:])), other, 0o600); err != nil {
		t.Fatal(err)
	}
	origin := &line{rate: 64 << 20, bodies: map[string][]byte{"/model": model, "/ordinary": other}}
	var modelRequests, ordinaryProbes atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/model":
			modelRequests.Add(1)
		case r.URL.Path == "/ordinary" && r.Header.Get("Range") == "bytes=0-0":
			ordinaryProbes.Add(1)
		}
		origin.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	rates := map[string]float64{"archive": 64 << 10, srv.URL: 64 << 20}
	member := func(_ context.Context, _ string, artifact download.Artifact) (download.ModelArchiveMember, error) {
		if artifact.Digest == "sha256:"+hex.EncodeToString(modelDigest[:]) {
			return download.ModelArchivePinned, nil
		}
		return download.ModelArchiveUnconfirmed, nil
	}

	useSourceRecords(t, time.Now(), rates)
	completeBytes(t, ownService(t, oa, member), oa, "model", requestOf(t, model, srv.URL+"/model"), model)
	if n := modelRequests.Load(); n != 0 {
		t.Fatalf("the model reached the origin %d times", n)
	}

	useSourceRecords(t, time.Now(), rates)
	completeBytes(t, ownService(t, oa, member), oa, "ordinary", requestOf(t, other, srv.URL+"/ordinary"), other)
	probes := int(ordinaryProbes.Load())
	if probes != 1 {
		t.Fatalf("the ordinary transfer made %d one-byte range probes, want 1", probes)
	}
	if sent := origin.total("/ordinary") - probes; sent != len(other) {
		t.Fatalf("the ordinary transfer sent %d payload bytes from the faster origin, want %d", sent, len(other))
	}
}

// OA's own request lists the file without its credential first and with it
// second: a public file lands open, with the credential never applied, and
// a private one answers 401 anonymously and is fetched with it [DL-S15,
// DL-R54].
func TestOwnRequestsNameTheCredentialAfterTheAnonymousSource(t *testing.T) {
	oa := appBinding(t, "openabstractions")
	own := func(_, program string) bool { return program == oa.Subject.Program }
	for _, c := range []struct {
		path    string
		sources []int
	}{
		{"/public/model.bin", []int{0}},
		{"/private/model.bin", []int{0, 1}},
	} {
		body := testBody(200<<10 + len(c.path))
		origin := newGatedOrigin(t, body)
		applier := &switchApplier{check: "applied", apply: "applied"}
		s := newProvenanceService(t, HTTPExecution{Credentials: applier, OwnRequest: own}, body)
		op := s.fetch(oa, c.path, origin.url+c.path, "cred:"+origin.url+c.path)
		var doc struct{ Sources []int }
		raw := record(t, s.root, op).Extensions[download.ProvenanceExtension]
		if err := json.Unmarshal(raw, &doc); err != nil || !slices.Equal(doc.Sources, c.sources) {
			t.Fatalf("%s: provenance %s, want sources %v (%v)", c.path, raw, c.sources, err)
		}
		applier.mu.Lock()
		applied := len(applier.appliedScopes) + len(applier.subjectApplied)
		applier.mu.Unlock()
		if public := strings.HasPrefix(c.path, "/public"); public != (applied == 0) {
			t.Fatalf("%s: the credential was applied %d times", c.path, applied)
		}
		if want := map[bool]int{true: 1, false: 2}[strings.HasPrefix(c.path, "/public")]; origin.count(c.path) != want {
			t.Fatalf("%s: the origin was asked %d times, want %d", c.path, origin.count(c.path), want)
		}
		fmt.Fprintf(os.Stderr, "%s: provenance %s\n", c.path, raw)
	}
}
