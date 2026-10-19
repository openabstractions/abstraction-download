package serve

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// classExtension is the submission extension an app sends to set a class.
func classExtension(class string) map[string]api.Raw {
	return map[string]api.Raw{request.SubmitExtensions[0]: api.Raw(fmt.Sprintf(`{"class":%q}`, class))}
}

// submitWith submits a download as app with these extensions.
func submitWith(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, key string, raw []byte, extensions map[string]api.Raw) (api.RequestIdentity, string) {
	t.Helper()
	bound := p.BindBinding(app)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	id := api.RequestIdentity{Key: key, HistoryEpoch: window.HistoryEpoch}
	v, err := bound.SubmitWithExtensions(api.SubmissionWithExtensions{Submission: api.Submission{Identity: id, Kind: download.Kind, Spec: raw}, Extensions: extensions})
	if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted {
		t.Fatalf("submit %s: %+v %v", key, v, err)
	}
	return id, v.Receipt.OperationID
}

// lines collects what the provider and the service write to the log.
type lines struct {
	mu   sync.Mutex
	text []string
}

func (l *lines) add(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.text = append(l.text, err.Error())
}

func (l *lines) matching(part string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, s := range l.text {
		if strings.Contains(s, part) {
			out = append(out, s)
		}
	}
	return out
}

// An app sets its download's class in the submission. The record carries
// schedule@1 named in content and never critical; an undeclared key and the
// job layer's and the runner's own keys never reach it, and one log line names
// what was dropped. The app's interactive download then pauses its running
// background one and takes the line [DL-R52, JOB-A20].
func TestHTTPExecutionAppSetsItsClassAtSubmission(t *testing.T) {
	const rate = 4 << 20
	big, small := testBody(16<<20), testBody(8<<20)
	origin := &line{rate: rate, bodies: map[string][]byte{"/big": big, "/small": small}}
	server := newTestServer(t, origin)
	lineShareService(t)
	root := t.TempDir()
	logged := &lines{}
	execution := HTTPExecution{NetworkCost: noCostSource, OnError: logged.add}
	p, err := acceptanceprovider.OpenWithExecutor(root, "submit-class-owner", execution)
	if err != nil {
		t.Fatal(err)
	}
	p.SetErrorReporter(logged.add)
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	extensions := classExtension("background")
	for _, foreign := range []string{"example.com/other@1", request.ProvenanceExtensions[0], request.WaitingExtensions[0], job.FeatureParent, job.FeatureAfter, job.FeatureGroup} {
		extensions[foreign] = `{"source":0}`
	}
	bg, bgOperation := submitWith(t, p, app, "big", requestOf(t, big, server+"/big"), extensions)
	rec, err := store.Load(bgOperation)
	if err != nil {
		t.Fatal(err)
	}
	if download.ClassOf(rec) != download.ClassBackground || !slices.Contains(rec.Content, download.ScheduleExtension) || slices.Contains(rec.Critical, download.ScheduleExtension) {
		t.Fatalf("record content %v critical %v extensions %v", rec.Content, rec.Critical, rec.Extensions)
	}
	if len(rec.Extensions) != 1 {
		t.Fatalf("undeclared extensions reached the record: %v", rec.Extensions)
	}
	if rec.ParentID() != "" || rec.GroupID() != "" || rec.Dependencies() != nil {
		t.Fatal("a submission extension set a job relation")
	}
	if dropped := logged.matching("undeclared extensions were dropped"); len(dropped) != 1 {
		t.Fatalf("log lines for the dropped keys: %q", dropped)
	}
	execute(t, p)
	waitFor(t, "the background download under way", 20*time.Second, func() bool { return origin.total("/big") >= 2<<20 })
	fg, _ := submitWith(t, p, app, "small", requestOf(t, small, server+"/small"), classExtension("interactive"))
	started := time.Now()
	waitFor(t, "the interactive download", 30*time.Second, func() bool {
		return stateAs(t, p, app, fg).State.String() == "complete"
	})
	got := origin.sent("/small", started.Add(time.Second), started.Add(2*time.Second))
	if got < rate*8/10 {
		t.Fatalf("the interactive download got %d bytes in its second second, %.0f%% of the line", got, 100*float64(got)/rate)
	}
	if leaked := origin.sent("/big", started.Add(time.Second), started.Add(2*time.Second)); leaked > rate/10 {
		t.Fatalf("the background download still took %d bytes while the interactive one ran", leaked)
	}
	waitFor(t, "the background download after it", 30*time.Second, func() bool {
		return stateAs(t, p, app, bg).State.String() == "complete"
	})
	if !bytes.Equal(resultAs(t, p, app, bg), big) || !bytes.Equal(resultAs(t, p, app, fg), small) {
		t.Fatal("results differ from the origin's bytes")
	}
}

// An app holds at most four interactive downloads at once. Its fifth reads as
// normal with one log line, the four run as interactive, and once they end a
// new interactive download of the same app is no longer capped [DL-R52].
func TestHTTPExecutionFifthInteractiveRunsAsNormal(t *testing.T) {
	bodies := map[string][]byte{}
	for i := range 6 {
		bodies[fmt.Sprintf("/f%d", i)] = testBody(1<<20 + i)
	}
	origin := &line{rate: 4 << 20, bodies: bodies}
	server := newTestServer(t, origin)
	fastService(t)
	logged := &lines{}
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "cap-owner", HTTPExecution{NetworkCost: noCostSource, OnError: logged.add})
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	var ids []api.RequestIdentity
	var operations []string
	for i := range 5 {
		id, operation := submitWith(t, p, app, fmt.Sprintf("f%d", i), requestOf(t, bodies[fmt.Sprintf("/f%d", i)], fmt.Sprintf("%s/f%d", server, i)), classExtension("interactive"))
		ids, operations = append(ids, id), append(operations, operation)
		// Operation ids order by their millisecond, which is the store's order.
		time.Sleep(3 * time.Millisecond)
	}
	execute(t, p)
	waitFor(t, "five downloads", 30*time.Second, func() bool {
		for _, id := range ids {
			if stateAs(t, p, app, id).State.String() != "complete" {
				return false
			}
		}
		return true
	})
	capped := logged.matching("reads as normal")
	if len(capped) != 1 || !strings.Contains(capped[0], operations[4]) {
		t.Fatalf("capped lines %q, want one naming the fifth download %s", capped, operations[4])
	}
	sixth, sixthOperation := submitWith(t, p, app, "f5", requestOf(t, bodies["/f5"], server+"/f5"), classExtension("interactive"))
	waitFor(t, "a later interactive download", 30*time.Second, func() bool {
		return stateAs(t, p, app, sixth).State.String() == "complete"
	})
	for _, s := range logged.matching("reads as normal") {
		if strings.Contains(s, sixthOperation) {
			t.Fatalf("an interactive download after the four ended was capped: %s", s)
		}
	}
	for i, id := range ids {
		if !bytes.Equal(resultAs(t, p, app, id), bodies[fmt.Sprintf("/f%d", i)]) {
			t.Fatalf("download %d differs from the origin's bytes", i)
		}
	}
}

// A submission outside the JOB-A20 bounds is invalid and journals nothing:
// the same identity with valid extensions is then accepted.
func TestSubmissionExtensionBoundsRefuseAsInvalid(t *testing.T) {
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "bounds-owner", HTTPExecution{NetworkCost: noCostSource})
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	bound := p.BindBinding(app)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	raw := requestOf(t, []byte("x"), "http://example.com/x")
	nine := map[string]api.Raw{}
	for i := range 9 {
		nine[fmt.Sprintf("example.com/k%d@1", i)] = "1"
	}
	long, _ := json.Marshal(strings.Repeat("a", 1024))
	for name, extensions := range map[string]map[string]api.Raw{
		"nine keys":      nine,
		"empty key":      {"": "1"},
		"long key":       {strings.Repeat("k", 129): "1"},
		"control in key": {"a\x01b": "1"},
		"long value":     {request.SubmitExtensions[0]: api.Raw(long)},
		"not json":       {request.SubmitExtensions[0]: "{"},
	} {
		id := api.RequestIdentity{Key: name, HistoryEpoch: window.HistoryEpoch}
		v, err := bound.SubmitWithExtensions(api.SubmissionWithExtensions{Submission: api.Submission{Identity: id, Kind: download.Kind, Spec: raw}, Extensions: extensions})
		if err != nil || v.Outcome != api.AcceptanceOutcomeInvalid {
			t.Fatalf("%s: %+v %v", name, v, err)
		}
		v, err = bound.SubmitWithExtensions(api.SubmissionWithExtensions{Submission: api.Submission{Identity: id, Kind: download.Kind, Spec: raw}, Extensions: classExtension("interactive")})
		if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted {
			t.Fatalf("%s left a journal behind: %+v %v", name, v, err)
		}
	}
}

func newTestServer(t *testing.T, h http.Handler) string {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s.URL
}
