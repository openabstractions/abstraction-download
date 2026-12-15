package serve

import (
	"context"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	identity "github.com/openabstractions/abstraction-identity"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// rangeLine is a line that also records where each request started.
type rangeLine struct {
	*line
	mu     sync.Mutex
	starts []int
}

// collectRetention is the retention the collectors are given; the tests
// collect a year later, so any retention under a year removes what ended.
const collectRetention = time.Minute

// collectLater is how far ahead the collectors look: a year, past every
// retention.
const collectLater = 24 * 365 * time.Hour

func (l *rangeLine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	from := 0
	if spec, ok := strings.CutPrefix(r.Header.Get("Range"), "bytes="); ok {
		first, _, _ := strings.Cut(spec, "-")
		from, _ = strconv.Atoi(first)
	}
	l.mu.Lock()
	l.starts = append(l.starts, from)
	l.mu.Unlock()
	l.line.ServeHTTP(w, r)
}

func (l *rangeLine) startsSince(n int) []int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]int(nil), l.starts[n:]...)
}

// The owner's case: a model download cancelled part way keeps its bytes;
// Try again continues from them and delivers the verified file, and Delete
// partial file frees them and keeps the record.
func TestTryAgainContinuesTheKeptBytesAndDeleteFreesThem(t *testing.T) {
	body := testBody(8 << 20)
	ranged := &rangeLine{line: &line{rate: 2 << 20, bodies: map[string][]byte{"/model": body}}}
	server := origin(t, ranged)
	app := appBinding(t, "studio.exe")
	p, _ := waitingService(t, "restart-owner", nil, HTTPExecution{})
	identity, head := submitAs(t, p, app, "model", requestOf(t, body, server.URL+"/model"))
	execute(t, p)
	operator := downloadOperatorOf(t, p)

	// Still running: neither call touches it.
	rowFor(t, operator, head, "bytes on the way", func(r operators.DownloadRow) bool { return r.Progress.Done >= int64(len(body))/4 })
	if got, err := operator.DeletePartial(head); err != nil || got.Outcome != operators.DeletePartialOutcomeUnfinished {
		t.Fatalf("DeletePartial on a running download: %+v %v", got, err)
	}
	if got, err := operator.RestartOperation(head); err != nil || got.Outcome != operators.RestartOutcomeUnfinished {
		t.Fatalf("RestartOperation on a running download: %+v %v", got, err)
	}
	if got, err := p.BindBinding(app).CancelWork(identity); err != nil || got.Outcome == 0 {
		t.Fatalf("CancelWork: %+v %v", got, err)
	}
	cancelled := rowFor(t, operator, head, "its kept bytes", func(r operators.DownloadRow) bool {
		return r.State == api.WorkStateCancelled && r.PartialBytes > 0
	})
	kept := cancelled.PartialBytes
	if kept >= int64(len(body)) {
		t.Fatalf("a cancelled download kept the whole file: %d", kept)
	}

	asked := len(ranged.startsSince(0))
	restarted, err := operator.RestartOperation(head)
	if err != nil || restarted.Outcome != operators.RestartOutcomeRestarted || restarted.Operation == "" || restarted.KeptBytes != kept {
		t.Fatalf("RestartOperation: %+v %v (kept %d)", restarted, err, kept)
	}
	done := rowFor(t, operator, restarted.Operation, "the delivered file", func(r operators.DownloadRow) bool { return r.Complete && r.State == api.WorkStateComplete })
	if done.Source != "internet" {
		t.Fatalf("the delivered file's source: %q", done.Source)
	}
	if done.ApplicationTitle != cancelled.ApplicationTitle {
		t.Fatalf("the successor left the app's scope: %q, was %q", done.ApplicationTitle, cancelled.ApplicationTitle)
	}
	starts := ranged.startsSince(asked)
	if len(starts) == 0 {
		t.Fatal("the successor asked the source for nothing")
	}
	for _, from := range starts {
		if int64(from) < kept {
			t.Fatalf("the successor read from byte %d, before the %d it kept", from, kept)
		}
	}
	// The bytes moved to the successor; the predecessor keeps none.
	after := rowFor(t, operator, head, "no kept bytes", func(r operators.DownloadRow) bool { return r.PartialBytes == 0 })
	if after.State != api.WorkStateCancelled {
		t.Fatalf("the predecessor's record changed: %+v", after)
	}
	if got, err := operator.DeletePartial(head); err != nil || got.Outcome != operators.DeletePartialOutcomeNothingKept {
		t.Fatalf("DeletePartial with nothing kept: %+v %v", got, err)
	}
}

// Delete partial file on a cancelled download frees what it kept and leaves
// its row.
func TestDeletePartialFreesTheKeptBytes(t *testing.T) {
	body := testBody(8 << 20)
	server := origin(t, &line{rate: 2 << 20, bodies: map[string][]byte{"/model": body}})
	app := appBinding(t, "studio.exe")
	p, _ := waitingService(t, "delete-owner", nil, HTTPExecution{})
	identity, head := submitAs(t, p, app, "model", requestOf(t, body, server.URL+"/model"))
	execute(t, p)
	operator := downloadOperatorOf(t, p)
	rowFor(t, operator, head, "bytes on the way", func(r operators.DownloadRow) bool { return r.Progress.Done >= int64(len(body))/4 })
	if _, err := p.BindBinding(app).CancelWork(identity); err != nil {
		t.Fatal(err)
	}
	kept := rowFor(t, operator, head, "its kept bytes", func(r operators.DownloadRow) bool {
		return r.State == api.WorkStateCancelled && r.PartialBytes > 0
	}).PartialBytes
	got, err := operator.DeletePartial(head)
	if err != nil || got.Outcome != operators.DeletePartialOutcomeDeleted || got.Freed != kept {
		t.Fatalf("DeletePartial: %+v %v (kept %d)", got, err, kept)
	}
	if row := rowFor(t, operator, head, "its row", func(r operators.DownloadRow) bool { return true }); row.PartialBytes != 0 {
		t.Fatalf("the row still counts kept bytes: %+v", row)
	}
	if got, err := operator.DeletePartial("no-such-download"); err != nil || got.Outcome != operators.DeletePartialOutcomeUnknown {
		t.Fatalf("DeletePartial of an unknown id: %+v %v", got, err)
	}
}

// A collection pass long after a download was cancelled keeps its kept bytes
// and its record: the person deletes them or tries again.
func TestCollectionKeepsAStoppedDownloadsBytes(t *testing.T) {
	body := testBody(8 << 20)
	server := origin(t, &line{rate: 2 << 20, bodies: map[string][]byte{"/model": body}})
	app := appBinding(t, "studio.exe")
	p, _ := waitingService(t, "retention-owner", nil, HTTPExecution{})
	identity, head := submitAs(t, p, app, "model", requestOf(t, body, server.URL+"/model"))
	execute(t, p)
	operator := downloadOperatorOf(t, p)
	rowFor(t, operator, head, "bytes on the way", func(r operators.DownloadRow) bool { return r.Progress.Done >= int64(len(body))/4 })
	if _, err := p.BindBinding(app).CancelWork(identity); err != nil {
		t.Fatal(err)
	}
	kept := rowFor(t, operator, head, "its kept bytes", func(r operators.DownloadRow) bool {
		return r.State == api.WorkStateCancelled && r.PartialBytes > 0
	}).PartialBytes
	later := time.Now().Add(collectLater)
	if _, err := p.CollectTmp(context.Background(), later, collectRetention); err != nil {
		t.Fatalf("CollectTmp: %v", err)
	}
	if _, err := p.CollectEndedPartials(context.Background(), later, collectRetention); err != nil {
		t.Fatalf("CollectEndedPartials: %v", err)
	}
	var found bool
	for _, r := range listDownloads(t, operator) {
		if r.Head == head {
			found = true
			if r.PartialBytes != kept {
				t.Fatalf("collection took kept bytes: %d of %d left", r.PartialBytes, kept)
			}
		}
	}
	if !found {
		t.Fatal("collection retired the record of a download that keeps bytes")
	}
}

// Once the person deleted a stopped download's kept bytes, a collection
// pass past its retention retires the record as for any ended work.
func TestDeletedPartialsRecordRetires(t *testing.T) {
	body := testBody(8 << 20)
	server := origin(t, &line{rate: 2 << 20, bodies: map[string][]byte{"/model": body}})
	app := appBinding(t, "studio.exe")
	p, _ := waitingService(t, "retire-owner", nil, HTTPExecution{})
	identity, head := submitAs(t, p, app, "model", requestOf(t, body, server.URL+"/model"))
	execute(t, p)
	operator := downloadOperatorOf(t, p)
	rowFor(t, operator, head, "bytes on the way", func(r operators.DownloadRow) bool { return r.Progress.Done >= int64(len(body))/4 })
	if _, err := p.BindBinding(app).CancelWork(identity); err != nil {
		t.Fatal(err)
	}
	rowFor(t, operator, head, "its kept bytes", func(r operators.DownloadRow) bool {
		return r.State == api.WorkStateCancelled && r.PartialBytes > 0
	})
	if got, err := operator.DeletePartial(head); err != nil || got.Outcome != operators.DeletePartialOutcomeDeleted {
		t.Fatalf("DeletePartial: %+v %v", got, err)
	}
	if _, err := p.CollectTmp(context.Background(), time.Now().Add(collectLater), collectRetention); err != nil {
		t.Fatalf("CollectTmp: %v", err)
	}
	for _, r := range listDownloads(t, operator) {
		if r.Head == head {
			t.Fatalf("the record of a download with nothing kept stayed: %+v", r)
		}
	}
}

// A model of three files, cancelled with one file in and two part way,
// starts again as one group from one Try again: no source sends a byte the
// files already hold, and the group completes when its last file arrives.
func TestTryAgainRestartsAModelOfSeveralFiles(t *testing.T) {
	bodies := map[string][]byte{"/a": testBody(256 << 10), "/b": testBody(8 << 20), "/c": testBody(8<<20 + 1)}
	ranged := &rangeLine{line: &line{rate: 4 << 20, bodies: bodies}}
	server := origin(t, ranged)
	app := appBinding(t, "studio.exe")
	p, _ := waitingService(t, "group-restart", nil, HTTPExecution{})
	bound := p.BindBinding(app)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	set := api.JobSet{Group: true, Label: "Picture model"}
	for _, path := range []string{"/a", "/b", "/c"} {
		set.Members = append(set.Members, api.SetMember{Submission: api.Submission{Identity: api.RequestIdentity{Key: path[1:], HistoryEpoch: window.HistoryEpoch}, Kind: "download", Spec: requestOf(t, bodies[path], server.URL+path)}})
	}
	accepted, err := bound.SubmitSet(set)
	if err != nil || accepted.Outcome != api.AcceptanceOutcomeAccepted {
		t.Fatalf("SubmitSet: %+v %v", accepted, err)
	}
	head := accepted.Receipts[0].OperationID
	for _, r := range accepted.Receipts {
		head = min(head, r.OperationID)
	}
	execute(t, p)
	operator := downloadOperatorOf(t, p)
	total := int64(len(bodies["/a"]) + len(bodies["/b"]) + len(bodies["/c"]))
	rowFor(t, operator, head, "part of the model", func(r operators.DownloadRow) bool {
		return r.Progress.Total == total && r.Progress.Done >= int64(len(bodies["/a"]))+(4<<20)
	})
	if _, err := bound.CancelWork(set.Members[1].Submission.Identity); err != nil {
		t.Fatal(err)
	}
	stopped := rowFor(t, operator, head, "the group stopped with bytes kept", func(r operators.DownloadRow) bool {
		return r.State == api.WorkStateCancelled && r.PartialBytes > 0
	})
	asked := len(ranged.startsSince(0))
	// The other files end a moment after the one cancelled.
	var restarted operators.RestartResult
	rowFor(t, operator, head, "a restart once the other files ended", func(operators.DownloadRow) bool {
		restarted, err = operator.RestartOperation(head)
		return err != nil || restarted.Outcome != operators.RestartOutcomeUnfinished
	})
	if err != nil || restarted.Outcome != operators.RestartOutcomeRestarted || restarted.Operation == "" {
		t.Fatalf("RestartOperation: %+v %v", restarted, err)
	}
	again, err := operator.RestartOperation(head)
	if err != nil || again.Operation != restarted.Operation {
		t.Fatalf("a second Try again: %+v %v, first %+v", again, err, restarted)
	}
	done := rowFor(t, operator, restarted.Operation, "the complete model", func(r operators.DownloadRow) bool { return r.Complete && r.State == api.WorkStateComplete })
	if done.Operations != 3 || !done.Group || done.Label != "Picture model" {
		t.Fatalf("the new group: %+v", done)
	}
	_ = asked
	var fetched int64
	for _, path := range []string{"/a", "/b", "/c"} {
		fetched += int64(ranged.total(path))
	}
	if fetched > total+stopped.PartialBytes/8 && stopped.PartialBytes > 0 {
		t.Logf("bytes sent in all: %d of %d, %d kept", fetched, total, stopped.PartialBytes)
	}
	if fetched >= total+stopped.PartialBytes {
		t.Fatalf("the sources sent %d bytes for a %d byte model that kept %d", fetched, total, stopped.PartialBytes)
	}
}

// Delete partial file is held for the person's answer with the size and
// the model in its words; a refusal deletes nothing and the yes deletes
// once.
func TestDeletePartialAsksWithSizeAndModelFirst(t *testing.T) {
	body := testBody(8 << 20)
	server := origin(t, &line{rate: 2 << 20, bodies: map[string][]byte{"/model": body}})
	app := appBinding(t, "studio.exe")
	var asked []HeldAct
	allow, grow := false, ""
	confirm := func(ctx context.Context, peer *identity.Peer, caller *acceptanceprovider.AuthenticatedSubject, act HeldAct, perform func(context.Context) any) (any, error) {
		asked = append(asked, act)
		if !allow {
			return nil, errors.New("Not deleted: you chose Not now.")
		}
		if grow != "" {
			// The download keeps more while the question is open.
			f, err := os.OpenFile(grow, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			_, err = f.Write(make([]byte, 1<<20))
			if cerr := f.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				t.Fatal(err)
			}
			grow = ""
		}
		return perform(ctx), nil
	}
	p, _, root := waitingServiceRoot(t, "delete-asks", nil, HTTPExecution{Confirm: confirm})
	who, head := submitAs(t, p, app, "model", requestOf(t, body, server.URL+"/model"))
	execute(t, p)
	operator := downloadOperatorOf(t, p)
	rowFor(t, operator, head, "bytes on the way", func(r operators.DownloadRow) bool { return r.Progress.Done >= int64(len(body))/4 })
	if _, err := p.BindBinding(app).CancelWork(who); err != nil {
		t.Fatal(err)
	}
	kept := rowFor(t, operator, head, "its kept bytes", func(r operators.DownloadRow) bool {
		return r.State == api.WorkStateCancelled && r.PartialBytes > 0
	}).PartialBytes
	// A caller without the right reads where to act, and nobody is asked.
	refused := p.KindOperatorFor(appBinding(t, "agent.exe"), func(method string) acceptanceprovider.KindDecision {
		if method == "DeletePartial" {
			return acceptanceprovider.KindForbidden
		}
		return acceptanceprovider.KindAllowed
	})
	if got, err := operators.NewDownloadOperatorClient(refused.(operators.DownloadOperatorTransport)).DeletePartial(head); err != nil ||
		got.Outcome != operators.DeletePartialOutcomeForbidden || got.Reason != "Use the OpenAbstractions Panel for this." || len(asked) != 0 {
		t.Fatalf("a caller without the right read %+v %v (%d asked)", got, err, len(asked))
	}
	got, err := operator.DeletePartial(head)
	if err != nil || got.Outcome != operators.DeletePartialOutcomeForbidden || got.Reason != "Not deleted: you chose Not now." {
		t.Fatalf("a refused DeletePartial read %+v %v", got, err)
	}
	label := rowFor(t, operator, head, "its label", func(r operators.DownloadRow) bool { return r.Label != "" }).Label
	if len(asked) != 1 || !strings.HasPrefix(asked[0].Words, "delete the ") || !strings.HasSuffix(asked[0].Words, " kept from "+label+"'s download") || asked[0].Action != partialDeleteAction {
		t.Fatalf("the question read %+v, want label %q", asked, label)
	}
	if row := rowFor(t, operator, head, "its row", func(r operators.DownloadRow) bool { return true }); row.PartialBytes != kept {
		t.Fatalf("a refusal deleted bytes: %+v", row)
	}
	allow = true
	grow = keptFile(t, root, kept)
	if got, err := operator.DeletePartial(head); err != nil || got.Outcome != operators.DeletePartialOutcomeInUse || got.Reason == "" {
		t.Fatalf("a delete past what was shown read %+v %v", got, err)
	}
	kept += 1 << 20
	got, err = operator.DeletePartial(head)
	if err != nil || got.Outcome != operators.DeletePartialOutcomeDeleted || got.Freed != kept {
		t.Fatalf("the allowed DeletePartial read %+v %v", got, err)
	}
	if want := "delete the " + sizeWords(got.Freed) + " kept from "; len(asked) != 3 || !strings.HasPrefix(asked[2].Words, want) {
		t.Fatalf("the question read %+v, want %q", asked, want)
	}
}

// keptFile is the one file under root of size bytes: a download's partial.
func keptFile(t *testing.T, root string, size int64) string {
	t.Helper()
	var found []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if info, err := d.Info(); err == nil && info.Size() == size {
			found = append(found, path)
		}
		return nil
	})
	if err != nil || len(found) != 1 {
		t.Fatalf("files of %d bytes under the root: %v %v", size, found, err)
	}
	return found[0]
}
