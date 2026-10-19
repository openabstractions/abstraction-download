package serve

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	"github.com/openabstractions/abstraction-download/go/netcost"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
	watch "github.com/openabstractions/abstraction-watch/go"
)

// The old service ticked once a second. This bound spans that tick and the
// native directory settle window without waiting for Job's 60 s safety tick.
const quietDownloadSweep = 1150 * time.Millisecond

type executionProbeStore struct {
	*job.FileStore
	orphans     chan struct{}
	failReads   atomic.Int32
	failOrphans atomic.Bool
}

func (s *executionProbeStore) Orphans() ([]*job.Record, error) {
	if s.failOrphans.Swap(false) {
		return nil, errFixtureAdoption
	}
	result, err := s.FileStore.Orphans()
	select {
	case s.orphans <- struct{}{}:
	default:
	}
	return result, err
}

var (
	errFixtureRead     = errors.New("test: one Job list read refused")
	errFixtureAdoption = errors.New("test: one Job orphan read refused")
)

func (s *executionProbeStore) List() ([]*job.Record, error) {
	if remaining := s.failReads.Load(); remaining > 0 && s.failReads.CompareAndSwap(remaining, remaining-1) {
		return nil, errFixtureRead
	}
	return s.FileStore.List()
}

func TestHTTPExecutionQuietNativeWatchAndRecovery(t *testing.T) {
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Submit(job.Record{Kind: download.Kind, State: job.StateTransferred, Spec: []byte(`{"sink":{"final":"../refused"}}`)}); err != nil {
		t.Fatal(err)
	}
	observation := store.WatchChanges()
	defer observation.Close()
	if observation.Mechanism() != watch.Native {
		t.Fatal("the fixture must use a native Job watch")
	}
	probe := &executionProbeStore{FileStore: store, orphans: make(chan struct{}, 20)}
	fake := netcost.NewFake(netcost.Unmetered)
	defer fake.Close()
	reports := make(chan error, 10)
	execution := withFakeCost(fake)
	execution.OnError = func(err error) { reports <- err }
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- execution.Serve(ctx, probe) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	})

	// An idle Adopt has one initial Orphans read and one final check. Neither
	// raw watcher reads nor the receipt's initial network value are a sweep.
	awaitDownloadSweep(t, probe)
	assertDownloadQuiet(t, probe)

	// Write through the independently opened filesystem so this relies on the
	// actual OS notification, with no Job in-process write announcement.
	const id = "paused-external-download"
	fixture, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.Submit(job.Record{ID: id, Kind: download.Kind, Spec: []byte("{}"), Intent: &job.Intent{Want: job.WantPause}}); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(fixture.Root(), "jobs", id+".json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(store.Root(), "jobs", id+".json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-observation.Changes():
	case <-time.After(testWait(t)):
		t.Fatal("the native Job directory owner did not signal the external write")
	}
	awaitDownloadSweep(t, probe)
	assertDownloadQuiet(t, probe)

	// Unavailability outlasts the first recovery read. The store eventually
	// answers without another Job write and causes one recovery sweep.
	probe.failReads.Store(3)
	if _, err := store.Submit(job.Record{Kind: "fixture-unrelated", Spec: []byte("{}")}); err != nil {
		t.Fatal(err)
	}
	select {
	case report := <-reports:
		if !errors.Is(report, errFixtureRead) {
			t.Fatal(report)
		}
	case <-time.After(testWait(t)):
		t.Fatal("the watch never read the injected failure")
	}
	awaitDownloadSweep(t, probe)
	assertDownloadQuiet(t, probe)
	if remaining := probe.failReads.Load(); remaining != 0 {
		t.Fatalf("recovery stopped with %d injected read failures still armed", remaining)
	}

	fake.Set(netcost.Metered)
	awaitDownloadSweep(t, probe)
	assertDownloadQuiet(t, probe)
}

func TestHTTPExecutionSuppressesOwnNoopDelegateWrites(t *testing.T) {
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	probe := &executionProbeStore{FileStore: store, orphans: make(chan struct{}, 20)}
	fake := netcost.NewFake(netcost.Metered)
	defer fake.Close()
	const id = "waiting-unmetered"
	prepared, _, err := (HTTPExecution{}).PrepareScoped("", id, download.Kind,
		unmeteredRequest([]byte("fixture"), "http://127.0.0.1/artifact"), []string{NetworkCostGuarantee})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Submit(job.Record{ID: id, Kind: download.Kind, Spec: prepared, Extensions: map[string]json.RawMessage{
		download.WaitingExtension: json.RawMessage(fmt.Sprintf("%q", download.WaitingNetworkMetered)),
	}}); err != nil {
		t.Fatal(err)
	}
	delegate := &ledgerDelegate{system: "https-only"}
	configureRunner = func(r *download.Runner) { r.Delegators = download.NewDelegators(delegate) }
	defer func() { configureRunner = func(*download.Runner) {} }()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- withFakeCost(fake).Serve(ctx, probe) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	// The Delegation selection reads one Orphans before Adopt's two. Its
	// claim/release writes must not schedule another pass for unchanged work.
	limit := time.NewTimer(testWait(t))
	defer limit.Stop()
	for range 3 {
		select {
		case <-probe.orphans:
		case <-limit.C:
			t.Fatal("startup sweep did not attempt delegation and adoption")
		}
	}
	assertDownloadQuiet(t, probe)
	rec, err := store.Load(id)
	if err != nil || rec.Lease.Epoch != 1 || rec.Lease.Owner != "" || rec.State != job.StatePending || delegate.starts != 0 {
		t.Fatalf("expected one no-op claim and release for the waiting job: job=%+v starts=%d err=%v", rec, delegate.starts, err)
	}
}

func awaitDownloadSweep(t *testing.T, probe *executionProbeStore) {
	t.Helper()
	limit := time.NewTimer(testWait(t))
	defer limit.Stop()
	for i := 0; i < 2; i++ {
		select {
		case <-probe.orphans:
		case <-limit.C:
			t.Fatal("the real Download adoption sweep did not run")
		}
	}
}

func assertDownloadQuiet(t *testing.T, probe *executionProbeStore) {
	t.Helper()
	select {
	case <-probe.orphans:
		t.Fatal("Download ran an extra adoption sweep")
	case <-time.After(quietDownloadSweep):
	}
}

func TestHTTPExecutionAdoptsAtLeaseExpiryWithoutWrite(t *testing.T) {
	const fixtureLease = 2 * time.Second
	body := testBody(32768)
	source := &rangeSource{body: body}
	server := httptest.NewServer(source)
	defer server.Close()
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	spec := download.Spec{
		Artifact: download.Artifact{Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), Size: int64(len(body))},
		Sources:  []download.Source{{Scheme: "http", Locator: server.URL + "/artifact"}},
		Sink:     download.Sink{Final: "result.bin"},
	}
	id, err := download.Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := store.Claim(id, "predecessor", fixtureLease)
	if err != nil {
		t.Fatal(err)
	}
	fake := netcost.NewFake(netcost.Unmetered)
	defer fake.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	reports := make(chan error, 10)
	execution := withFakeCost(fake)
	execution.OnError = func(err error) { reports <- err }
	go func() { done <- execution.Serve(ctx, store) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	waitFor(t, "the expired lease to be taken over and its result delivered", testWait(t), func() bool {
		rec, err := store.Load(id)
		return err == nil && rec.State == job.StateComplete && rec.Lease.Epoch == lease.Lease.Epoch+2
	})
	if got := source.log(); len(got) != 1 {
		t.Fatalf("expected one transfer after the predecessor's recorded deadline, got %v", got)
	}
	select {
	case err := <-reports:
		t.Fatal(err)
	default:
	}
}

func TestHTTPExecutionRetriesRunnableWorkAfterTransientOrphanRead(t *testing.T) {
	body := testBody(32768)
	source := &rangeSource{body: body}
	server := origin(t, source)
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id, err := download.Submit(store, download.Spec{
		Artifact: download.Artifact{Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), Size: int64(len(body))},
		Sources:  []download.Source{{Scheme: "http", Locator: server.URL + "/artifact"}},
		Sink:     download.Sink{Final: "result.bin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	probe := &executionProbeStore{FileStore: store}
	probe.failOrphans.Store(true)
	fake := netcost.NewFake(netcost.Unmetered)
	defer fake.Close()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	reports := make(chan error, 10)
	execution := withFakeCost(fake)
	execution.OnError = func(err error) { reports <- err }
	go func() { done <- execution.Serve(ctx, probe) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case report := <-reports:
		if !errors.Is(report, errFixtureAdoption) {
			t.Fatal(report)
		}
	case <-time.After(testWait(t)):
		t.Fatal("the sweep did not report the failed orphan read")
	}
	// The failed sweep made no durable write. A pending record's retry must
	// run from the recovery deadline, with its stored List answer unchanged.
	waitFor(t, "the unchanged pending download to recover", testWait(t), func() bool {
		rec, err := store.Load(id)
		return err == nil && rec.State == job.StateComplete
	})
	if got := source.log(); len(got) != 1 {
		t.Fatalf("expected one transfer after the recovery deadline, got %v", got)
	}
}

type heldGroupPublication struct {
	HTTPExecution
	started chan struct{}
	release chan struct{}
}

func (g heldGroupPublication) PublishMember(ctx context.Context, _ *job.Record) error {
	select {
	case g.started <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.release:
		return nil
	}
}

func TestHTTPExecutionWaitsForAuthoritativeGroupCommit(t *testing.T) {
	body := testBody(32768)
	source := &rangeSource{body: body}
	server := origin(t, source)
	root := t.TempDir()
	fake := netcost.NewFake(netcost.Unmetered)
	defer fake.Close()
	publisher := heldGroupPublication{HTTPExecution: withFakeCost(fake), started: make(chan struct{}, 1), release: make(chan struct{})}
	p, err := acceptanceprovider.OpenWithExecutor(root, "group-owner", publisher)
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "group-app.exe")
	bound := p.BindBinding(app)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	member := api.Submission{Identity: api.RequestIdentity{Key: "member-a", HistoryEpoch: window.HistoryEpoch},
		Kind: download.Kind, Spec: requestOf(t, body, server.URL+"/group-a")}
	other := member
	other.Identity.Key = "member-b"
	other.Spec = requestOf(t, body, server.URL+"/group-b")
	group, err := bound.SubmitSet(api.JobSet{Group: true, Members: []api.SetMember{{Submission: member}, {Submission: other}}})
	if err != nil || group.Outcome != api.AcceptanceOutcomeAccepted || len(group.Receipts) != 2 {
		t.Fatalf("group submission: %+v %v", group, err)
	}
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	for _, receipt := range group.Receipts {
		record, err := store.Claim(receipt.OperationID, "finished-worker", testWait(t))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := store.Update(record.ID, record.Lease.Epoch, func(r *job.Record) error {
			r.State = job.StateComplete
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	dependent := api.Submission{Identity: api.RequestIdentity{Key: "dependent", HistoryEpoch: window.HistoryEpoch},
		Kind: download.Kind, Spec: requestOf(t, body, server.URL+"/dependent")}
	accepted, err := bound.SubmitSet(api.JobSet{Members: []api.SetMember{{Submission: dependent, After: []string{group.Receipts[0].OperationID}}}})
	if err != nil || accepted.Outcome != api.AcceptanceOutcomeAccepted || len(accepted.Receipts) != 1 {
		t.Fatalf("dependent submission: %+v %v", accepted, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- p.Execute(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-publisher.started:
	case <-time.After(testWait(t)):
		t.Fatal("the acceptance owner did not reach staged group publication")
	}
	path := filepath.Join(root, "jobs", group.Receipts[0].OperationID+".json")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// Leave enough time for the startup sweep and an active dependency
	// check. Raw Job rows are already terminal but the authority is blocked.
	<-time.After(quietDownloadSweep)
	if snapshot := stateAs(t, p, app, dependent.Identity); snapshot.Waiting != "dependency" || len(source.log()) != 0 {
		t.Fatalf("dependent work became visible before the group committed: %+v", snapshot)
	}
	close(publisher.release)
	waitFor(t, "the dependent transfer after the group-only commit", testWait(t), func() bool {
		return stateAs(t, p, app, dependent.Identity).State == api.WorkStateComplete
	})
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) || len(source.log()) != 1 {
		t.Fatalf("authoritative commit did not leave the prerequisite Job bytes unchanged: %v", err)
	}
}
