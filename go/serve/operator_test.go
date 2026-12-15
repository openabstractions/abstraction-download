package serve

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// The download operator is reached through its generated client, over the
// provider's own dispatch of abstraction.download/operator@1, for a caller
// whose every call the decision allows (DL-O1).
func downloadOperatorOf(t *testing.T, p *acceptanceprovider.Provider) *operators.DownloadOperatorClient {
	t.Helper()
	served := p.KindOperatorFor(appBinding(t, "panel.exe"), func(string) acceptanceprovider.KindDecision { return acceptanceprovider.KindAllowed })
	if served == nil || served.ServiceContract() != operatorContract {
		t.Fatalf("the download execution serves no operator: %v", served)
	}
	return operators.NewDownloadOperatorClient(served.(operators.DownloadOperatorTransport))
}

func listDownloads(t *testing.T, operator *operators.DownloadOperatorClient) []operators.DownloadRow {
	t.Helper()
	var rows []operators.DownloadRow
	cursor := ""
	for range 64 {
		page, err := operator.ListDownloads(cursor, 64)
		if err != nil || page.Outcome != api.InventoryOutcomePage {
			t.Fatalf("ListDownloads: %+v %v", page, err)
		}
		rows = append(rows, page.Rows...)
		if page.Complete {
			return rows
		}
		cursor = page.Next
	}
	t.Fatal("ListDownloads did not complete")
	return nil
}

// rowFor waits until the row headed by head satisfies check, and returns it.
func rowFor(t *testing.T, operator *operators.DownloadOperatorClient, head string, what string, check func(operators.DownloadRow) bool) operators.DownloadRow {
	t.Helper()
	end := time.Now().Add(20 * time.Second)
	var last operators.DownloadRow
	for time.Now().Before(end) {
		for _, r := range listDownloads(t, operator) {
			if r.Head == head {
				if last = r; check(r) {
					return r
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("the row of %s never showed %s: %+v", head, what, last)
	return last
}

// App A submits a labelled three-file group and app B one download. The
// operator lists two rows, each naming its app, the group as one row with
// its rolled-up progress and rate, and no row carries a host, locator, path,
// account or subject (DL-O2).
func TestListDownloadsNamesTheAppAndFoldsGroups(t *testing.T) {
	bodies := map[string][]byte{"/m1": testBody(4 << 20), "/m2": testBody(4<<20 + 1), "/m3": testBody(4<<20 + 2), "/b": testBody(4<<20 + 3)}
	line := &line{rate: 2 << 20, bodies: bodies}
	server := origin(t, line)
	a, b := appBinding(t, "studio.exe"), appBinding(t, "fetcher.exe")
	titles := func(program string) (string, bool) {
		if program == a.Subject.Program {
			return "Picture Studio", true
		}
		return "", false
	}
	p, _ := waitingService(t, "rows-owner", nil, HTTPExecution{AppTitle: titles})
	bound := p.BindBinding(a)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	set := api.JobSet{Group: true, Label: "Picture model"}
	for _, path := range []string{"/m1", "/m2", "/m3"} {
		set.Members = append(set.Members, api.SetMember{Submission: api.Submission{Identity: api.RequestIdentity{Key: path[1:], HistoryEpoch: window.HistoryEpoch}, Kind: download.Kind, Spec: requestOf(t, bodies[path], server.URL+path)}})
	}
	accepted, err := bound.SubmitSet(set)
	if err != nil || accepted.Outcome != api.AcceptanceOutcomeAccepted {
		t.Fatalf("SubmitSet: %+v %v", accepted, err)
	}
	head := accepted.Receipts[0].OperationID
	for _, r := range accepted.Receipts {
		head = min(head, r.OperationID)
	}
	_, single := submitAs(t, p, b, "b", requestOf(t, bodies["/b"], server.URL+"/b"))
	execute(t, p)
	operator := downloadOperatorOf(t, p)
	want := int64(len(bodies["/m1"]) + len(bodies["/m2"]) + len(bodies["/m3"]))
	// Progress rolls up bytes once every member knows its total, and counts
	// members before then (JOB-Y7).
	group := rowFor(t, operator, head, "a rate and its bytes", func(r operators.DownloadRow) bool { return r.BytesPerSecond > 0 && r.Progress.Total == want })
	other := rowFor(t, operator, single, "its app", func(r operators.DownloadRow) bool { return r.ApplicationTitle != "" })
	if rows := listDownloads(t, operator); len(rows) != 2 {
		t.Fatalf("%d rows for two units", len(rows))
	}
	if group.ApplicationTitle != "Picture Studio" || !group.Group || group.Operations != 3 || group.Label != "Picture model" {
		t.Fatalf("the group's row: %+v", group)
	}
	if other.ApplicationTitle != "fetcher" || other.Group || other.Operations != 1 || other.ScheduleClass != "normal" {
		t.Fatalf("app B's row: %+v", other)
	}
	host := strings.TrimPrefix(server.URL, "http://")
	for _, r := range []operators.DownloadRow{group, other} {
		raw, _ := json.Marshal(r)
		text := string(raw)
		for _, secret := range []string{host, "127.0.0.1", "/m1", a.Subject.Program, b.Subject.Program, a.Subject.Account, filepath.Dir(a.Subject.Program)} {
			if secret != "" && strings.Contains(text, secret) {
				t.Fatalf("a row carries %q: %s", secret, text)
			}
		}
	}
}

// ObserveWork, the snapshot an app reads, says pool:ahead with no count;
// the person's operator reads the count and its plain words (DL-R60, DL-O2).
func TestPoolAheadCountStaysWithTheOperator(t *testing.T) {
	bodies := map[string][]byte{"/a": testBody(8 << 20), "/b": testBody(8<<20 + 1), "/c": testBody(8<<20 + 2)}
	line := &line{rate: 1 << 20, bodies: bodies}
	server := origin(t, line)
	p, _ := waitingService(t, "ahead-count-owner", func(r *download.Runner) { r.Workers = 1 }, HTTPExecution{})
	app := appBinding(t, "app.exe")
	submitAs(t, p, app, "a", requestOf(t, bodies["/a"], server.URL+"/a"))
	b, _ := submitAs(t, p, app, "b", requestOf(t, bodies["/b"], server.URL+"/b"))
	c, cOperation := submitAs(t, p, app, "c", requestOf(t, bodies["/c"], server.URL+"/c"))
	execute(t, p)
	waitFor(t, "the first download under way", 20*time.Second, func() bool { return line.total("/a") > 0 })
	waitWord(t, p, app, b, "pool:ahead")
	waitWord(t, p, app, c, "pool:ahead")
	row := rowFor(t, downloadOperatorOf(t, p), cOperation, "its count", func(r operators.DownloadRow) bool { return r.Waiting == "pool:ahead:2" })
	if row.Reason != "2 downloads ahead" {
		t.Fatalf("the row's reason reads %q", row.Reason)
	}
}

// A raise lifts an app's fifth interactive download past its four and ahead
// of another app's waiting work; the raise outlives a restart until the
// record carries it; and a submission naming raised@1 is dropped with one
// log line (DL-O3, DL-R52).
func TestRaiseLiftsPastTheAppsFour(t *testing.T) {
	bodies := map[string][]byte{"/b1": testBody(8 << 20), "/a5": testBody(1 << 20)}
	for i := 1; i <= 4; i++ {
		bodies[fmt.Sprintf("/a%d", i)] = testBody(i<<22 + i)
	}
	// A's second to fourth wait at their first byte, so a1's end frees the
	// one slot the scheduler gives: the raised a5 takes it, and app B's
	// waiting download starts only once a5 is done. The order holds however
	// slowly a loaded machine starts each job.
	held := map[string]*lineHold{}
	for i := 2; i <= 4; i++ {
		path := fmt.Sprintf("/a%d", i)
		held[path] = newLineHold(path, 0)
	}
	line := &line{rate: 4 << 20, bodies: bodies, heldAtStart: held}
	server := origin(t, line)
	t.Cleanup(func() {
		for _, h := range held {
			h.open()
		}
	})
	raises := &download.Raises{Path: filepath.Join(t.TempDir(), download.RaisesName)}
	logged := &lines{}
	p, _, root := waitingServiceRoot(t, "raise-owner", func(r *download.Runner) { r.Workers = 4 }, HTTPExecution{Raises: raises, OnError: logged.add})
	p.SetErrorReporter(logged.add)
	a, b := appBinding(t, "app-a.exe"), appBinding(t, "app-b.exe")
	submitAs(t, p, b, "b1", requestOf(t, bodies["/b1"], server.URL+"/b1"))
	for i := 1; i <= 4; i++ {
		path := fmt.Sprintf("/a%d", i)
		submitWith(t, p, a, path[1:], requestOf(t, bodies[path], server.URL+path), classExtension("interactive"))
	}
	fifth := classExtension("interactive")
	fifth[download.RaiseExtension] = api.Raw(`{"class":"interactive"}`)
	_, a5 := submitWith(t, p, a, "a5", requestOf(t, bodies["/a5"], server.URL+"/a5"), fifth)
	if rec := record(t, root, a5); download.Raised(rec) {
		t.Fatal("a submission set raised@1")
	}
	if dropped := logged.matching("undeclared extensions were dropped"); len(dropped) != 1 {
		t.Fatalf("log lines for the dropped raise: %q", dropped)
	}
	operator := downloadOperatorOf(t, p)
	if v, err := operator.RaiseOperation(a5); err != nil || v.Outcome != api.OperatorIntentOutcomeRequested {
		t.Fatalf("raise: %+v %v", v, err)
	}
	// The raise is kept beside the download state until the record
	// carries it: a runtime started now reads it.
	if !(&download.Raises{Path: raises.Path}).Has(a5) {
		t.Fatal("the raise is not kept across a restart")
	}
	row := rowFor(t, operator, a5, "the raise", func(r operators.DownloadRow) bool { return r.Raised && r.ScheduleClass == "interactive" })
	if row.Paused {
		t.Fatalf("a raise changed intent: %+v", row)
	}
	execute(t, p)
	waitFor(t, "the raised download", 30*time.Second, func() bool { return line.total("/a5") == len(bodies["/a5"]) })
	first := func(path string) time.Time {
		line.mu.Lock()
		defer line.mu.Unlock()
		for _, r := range line.requests {
			if r.path == path {
				return r.at
			}
		}
		return time.Time{}
	}
	if b1 := first("/b1"); !b1.IsZero() && b1.Before(first("/a5")) {
		t.Fatalf("app B's waiting download took the free slot %s before the raised one", first("/a5").Sub(b1))
	}
	for _, h := range held {
		h.open()
	}
	waitFor(t, "the record to carry the raise", 20*time.Second, func() bool {
		return download.Raised(record(t, root, a5)) && !(&download.Raises{Path: raises.Path}).Has(a5)
	})
}

// A download a host the person's local network rule refuses reads the
// rule's word and DL-G8's plain reason (DL-O2).
func TestEgressRefusalRowNamesTheRule(t *testing.T) {
	// The source redirects to an address on the local network, which the
	// redirect's hop refuses (DL-G3, DL-G5).
	server := origin(t, http.RedirectHandler("http://10.255.255.1/local", http.StatusFound))
	p, _ := waitingService(t, "refusal-owner", nil, HTTPExecution{})
	app := appBinding(t, "app.exe")
	body := []byte("local")
	raw := request.Encode(&request.Request{
		Artifact: request.Artifact{Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), Size: int64(len(body))},
		Sources:  []request.Source{{Scheme: "http", Locator: server.URL + "/file"}},
	})
	_, operation := submitAs(t, p, app, "local", raw)
	execute(t, p)
	row := rowFor(t, downloadOperatorOf(t, p), operation, "its refusal", func(r operators.DownloadRow) bool { return r.Refusal != "" })
	if row.Refusal != "local_network" || row.Failure == nil || row.Failure.Message != "Refused: address is on your local network" {
		t.Fatalf("the refused row: %+v %+v", row, row.Failure)
	}
}

// An app the directory does not name reads its file's base name, with one
// log line per program; OA's own installed programs read OpenAbstractions,
// and any other program with OA's file name reads its file name; a subject
// with no program reads "Another program" (DL-O2).
func TestDownloadRowTitleFallsBack(t *testing.T) {
	logged := &lines{}
	own := func(account, program string) bool {
		return account == "account" && strings.HasSuffix(program, "openabstractions.exe")
	}
	e := HTTPExecution{OnError: logged.add, OwnRequest: own, AppTitle: func(program string) (string, bool) {
		return "Registered\x07 App", strings.HasSuffix(program, "registered.exe")
	}}
	dir := t.TempDir()
	subject := func(name string) *acceptanceprovider.AuthenticatedSubject {
		return &acceptanceprovider.AuthenticatedSubject{Account: "account", Program: filepath.Join(dir, name)}
	}
	for _, c := range []struct {
		subject *acceptanceprovider.AuthenticatedSubject
		want    string
	}{
		{subject("registered.exe"), "Registered App"},
		{subject("openabstractions.exe"), "OpenAbstractions"},
		{subject("Some Tool.exe"), "Some Tool"},
		{subject("Some Tool.exe"), "Some Tool"},
		{&acceptanceprovider.AuthenticatedSubject{Account: "other", Program: filepath.Join(dir, "openabstractions.exe")}, "openabstractions"},
		{nil, "Another program"},
		{&acceptanceprovider.AuthenticatedSubject{Account: "account", Program: "Claude_pzs8sxrjxfjjc"}, "Another program"},
		{&acceptanceprovider.AuthenticatedSubject{Account: "account", Program: "remote:" + strings.Repeat("ab", 32)}, "Another program"},
		{&acceptanceprovider.AuthenticatedSubject{Account: "account"}, "Another program"},
	} {
		if got := e.appTitle(c.subject); got != c.want {
			t.Fatalf("title of %+v: %q, want %q", c.subject, got, c.want)
		}
	}
	if fell := logged.matching(`reads "Some Tool"`); len(fell) != 1 {
		t.Fatalf("fallback log lines: %q", fell)
	}
	for _, l := range logged.matching("download operator") {
		if strings.Contains(l, dir) || strings.Contains(l, string(os.PathSeparator)+"Some") {
			t.Fatalf("a log line carries the program's path: %q", l)
		}
	}
}

// The raise outranks every class, and a job the runtime keeps raised reads
// raised before its record carries it (DL-O3, DL-R46).
func TestRaiseOutranksTheRecordsClass(t *testing.T) {
	rec := &job.Record{ID: "r1"}
	download.SetClass(rec, download.ClassBackground)
	raises := &download.Raises{}
	classes := &download.Classes{}
	classes.Set("r1", download.ClassBackground)
	if download.EffectiveClass(rec, raises, classes) != download.ClassBackground {
		t.Fatal("an unraised job lost its class")
	}
	if err := raises.Raise("r1"); err != nil {
		t.Fatal(err)
	}
	if !raises.IsRaised(rec) || download.EffectiveClass(rec, raises, classes) != download.ClassInteractive {
		t.Fatal("a raise does not outrank the record's and the runtime's class")
	}
	if download.EffectiveClass(&job.Record{ID: "r2", Extensions: map[string]json.RawMessage{download.RaiseExtension: json.RawMessage(`{"class":"interactive"}`)}}, nil, nil) != download.ClassInteractive {
		t.Fatal("a record's own raise is not read")
	}
}

// A row's failure is closed text: an egress refusal reads DL-G8's reason,
// the person's refused host and a credential refusal read a fixed sentence,
// and any other failure reads its cause in words. No host, locator, note or
// credential name reaches it (DL-O2).
func TestRowFailureIsClosedText(t *testing.T) {
	for _, c := range []struct {
		message, refusal, want string
		cause                  api.FailureCause
	}{
		{"download attempt failed: Refused: address is on your local network", "local_network", "Refused: address is on your local network", api.FailureCauseRefused},
		{"download attempt failed: refused: secret.example: my note about secret.example", "refused_host", "Refused: you refused downloads from this host", api.FailureCauseRefused},
		{"download attempt failed: credential:insecure_transport:hf-private", "credential", "Refused: a credential travels only over https", api.FailureCauseCredential},
		{"download attempt failed: credential:not_permitted:hf-private", "", "download attempt failed: credential", api.FailureCauseCredential},
		{"https://secret.example/file?sig=1 answered 404", "", "download attempt failed: not found", api.FailureCause("not_found")},
		{"context canceled\njob: lease has expired", "", "The final check took longer than OpenAbstractions allowed; trying again", api.FailureCause("other")},
		{"not enough disk space: this download needs 2.0 GiB and the disk has 1.0 GiB free; OpenAbstractions keeps 1.0 GiB free", "", "Needs 2.0 GiB more free space on this disk to finish.", ""},
		{"not enough disk space: this download needs 33.5 GiB and the disk C: has 33.3 GiB free; OpenAbstractions keeps 1.0 GiB free", "", "Needs 1.2 GiB more free space on C: to finish.", ""},
	} {
		got := rowFailure(&api.WorkFailure{Message: c.message, Cause: c.cause}, c.refusal)
		if got.Message != c.want {
			t.Errorf("failure %q (%s): %q, want %q", c.message, c.refusal, got.Message, c.want)
		}
		for _, secret := range []string{"secret.example", "hf-private", "my note", "sig="} {
			if strings.Contains(got.Message, secret) {
				t.Errorf("a row's failure carries %q: %q", secret, got.Message)
			}
		}
	}
	if rowFailure(nil, "scheme") != nil {
		t.Fatal("no failure became one")
	}
}

// A derived label names the source's host, which a row never carries; the
// row reads the file's name, for a group's head as for one download (DL-O2).
func TestRowLabelDropsTheDerivedHost(t *testing.T) {
	derived := "huggingface.co" + LabelSeparator + "model.safetensors"
	node := func(label string, isDerived bool) acceptanceprovider.KindNode {
		return acceptanceprovider.KindNode{Snapshot: api.OperationSnapshot{Label: label, LabelDerived: isDerived}}
	}
	for _, c := range []struct {
		unit api.WorkUnit
		head acceptanceprovider.KindNode
		want string
	}{
		{api.WorkUnit{Label: derived}, node(derived, true), "model.safetensors"},
		{api.WorkUnit{Label: derived, Group: true}, node(derived, true), "model.safetensors"},
		{api.WorkUnit{Label: "Picture model", Group: true}, node(derived, true), "Picture model"},
		{api.WorkUnit{Label: "huggingface.co"}, node("huggingface.co", true), ""},
		{api.WorkUnit{Label: "My file"}, node("My file", false), "My file"},
	} {
		if got := rowLabel(acceptanceprovider.KindUnit{Unit: c.unit, Nodes: []acceptanceprovider.KindNode{c.head}}); got != c.want {
			t.Errorf("label of %+v: %q, want %q", c.unit, got, c.want)
		}
	}
}

// A full raise store forgets the raises of jobs that ended before it
// refuses a new one (DL-O3).
func TestFullRaiseStoreForgetsEndedJobs(t *testing.T) {
	raises := &download.Raises{Path: filepath.Join(t.TempDir(), download.RaisesName)}
	for i := range 4096 {
		if err := raises.Raise(fmt.Sprintf("old-%d", i)); err != nil && !errors.Is(err, download.ErrRaiseNotKept) {
			t.Fatalf("raise %d: %v", i, err)
		}
	}
	if err := raises.Raise("new"); err == nil {
		t.Fatal("a full store took a raise with no live check")
	}
	raises.SetLive(func(id string) bool { return id == "old-7" })
	if err := raises.Raise("new"); err != nil && !errors.Is(err, download.ErrRaiseNotKept) || !raises.Has("new") || !raises.Has("old-7") || raises.Has("old-8") {
		t.Fatalf("a full store kept ended jobs: %v", err)
	}
}

// Once every byte is in, a row names its step: waiting for space while the
// disk floor holds it, otherwise checking.
func TestFinishWaitingNamesTheStepOnceBytesAreIn(t *testing.T) {
	unit := func(done int64, failure string) acceptanceprovider.KindUnit {
		var u acceptanceprovider.KindUnit
		u.Unit.Progress = api.WorkProgress{Done: done, Total: 100}
		if failure != "" {
			u.Unit.Failure = &api.WorkFailure{Message: failure}
		}
		return u
	}
	for _, c := range []struct {
		u    acceptanceprovider.KindUnit
		live bool
		want string
	}{
		{unit(50, ""), true, ""},
		{unit(100, ""), true, download.WaitDelivery},
		{unit(100, "not enough disk space: this download needs 1 B"), true, download.WaitDiskSpace},
		{unit(100, ""), false, ""},
	} {
		if got := finishWaiting(c.u, c.live); got != c.want {
			t.Errorf("finishWaiting(%+v) = %q, want %q", c.u.Unit.Progress, got, c.want)
		}
	}
	if download.WaitingReason(download.WaitDelivery, time.Now()) != "Checking" || download.WaitingReason(download.WaitDiskSpace, time.Now()) != "Waiting for space" {
		t.Fatal("the finish words read plainly")
	}
}
