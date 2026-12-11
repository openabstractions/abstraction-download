package download

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/sinkcheck"
	job "github.com/openabstractions/abstraction-job/go"
)

// placementRoot is the folder a placement test works in: OA_TEST_REFLINK_DIR
// when it names one on a volume that shares blocks (ReFS, Dev Drive, btrfs,
// XFS, APFS), and the test's own temporary folder otherwise.
func placementRoot(t *testing.T) string {
	t.Helper()
	base := os.Getenv("OA_TEST_REFLINK_DIR")
	if base == "" {
		return t.TempDir()
	}
	root, err := os.MkdirTemp(base, "placement-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(root) })
	return root
}

// volumeClones reports whether reuse can share blocks from a held file here.
func volumeClones(t *testing.T, dir string) bool {
	t.Helper()
	src := filepath.Join(dir, "probe.src")
	if err := os.WriteFile(src, []byte("probe"), 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, "probe.dst")
	stage, cloned, err := snapshotStoreFile(t.Context(), src, dst, 5, nil, func() {})
	if err != nil {
		t.Fatalf("a held snapshot failed: %v", err)
	}
	if err := stage.close(); err != nil {
		t.Fatal(err)
	}
	return cloned
}

// A second job for bytes the store already proved gets them by reflink on a
// volume that shares blocks, and by copy everywhere else. The destination is
// a file of its own in both cases: writing it leaves the proven copy intact
// [DL-QUEUE-CONTROLS].
func TestProvenCopyIsPlacedByReflinkOrCopied(t *testing.T) {
	root := placementRoot(t)
	store, err := job.NewFileStore(filepath.Join(root, "store"))
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "test-runner")
	var mu sync.Mutex
	var lines []string
	r.Logf = func(format string, args ...any) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, fmt.Sprintf(format, args...))
	}
	reflinks := volumeClones(t, root)
	t.Logf("volume at %s shares blocks: %v", root, reflinks)

	// Three 64 KiB clusters and a tail, so a clone rounds its last range.
	body, digest := payload(t, 3*65536+123)
	src := filepath.Join(root, "src.bin")
	if err := os.WriteFile(src, body, 0o644); err != nil {
		t.Fatal(err)
	}
	first, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "file", Locator: src}},
		Sink:     Sink{Final: "out/first.bin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), first); err != nil {
		t.Fatalf("first job: %v", err)
	}
	second, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "https", Locator: "https://example.invalid/second.bin"}},
		Sink:     Sink{Final: "out/second.bin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), second); err != nil {
		t.Fatalf("second job, whose only own source is unreachable: %v", err)
	}

	firstFinal, secondFinal := finalOf(t, store, first), finalOf(t, store, second)
	if got, err := os.ReadFile(secondFinal); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("placed bytes differ: %v", err)
	}
	rec, err := store.Load(second)
	if err != nil || rec.State != job.StateTransferred || rec.Progress.Done != int64(len(body)) {
		t.Fatalf("second job record: %+v, %v", rec, err)
	}
	mu.Lock()
	placed := false
	for _, l := range lines {
		if strings.Contains(l, second) && strings.Contains(l, "placed by reflink") {
			placed = true
		}
	}
	mu.Unlock()
	if placed != reflinks {
		t.Fatalf("placed by reflink %v on a volume whose clone support is %v: %q", placed, reflinks, lines)
	}

	a, err := os.Stat(firstFinal)
	if err != nil {
		t.Fatal(err)
	}
	b, err := os.Stat(secondFinal)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(a, b) {
		t.Fatal("the destination is a hardlink of the proven copy")
	}
	w, err := os.OpenFile(secondFinal, os.O_WRONLY, 0)
	if err != nil {
		t.Fatalf("the placed destination is not writable as a file of its own: %v", err)
	}
	if _, err := w.WriteAt([]byte("overwritten"), 0); err != nil {
		w.Close()
		t.Fatal(err)
	}
	w.Close()
	if got, err := os.ReadFile(firstFinal); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("writing the destination changed the proven copy: %v", err)
	}
}

func TestChangedStoreCopyFallsBackToNextSource(t *testing.T) {
	t.Run("stream", func(t *testing.T) {
		testChangedStoreCopyFallsBack(t, 64<<10)
	})
	t.Run("ranges", func(t *testing.T) {
		testChangedStoreCopyFallsBack(t, minParallel+1)
	})
}

func testChangedStoreCopyFallsBack(t *testing.T, size int) {
	t.Helper()
	root := t.TempDir()
	store, err := job.NewFileStore(filepath.Join(root, "store"))
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "test-runner")
	r.Connections = 2
	body, digest := payload(t, size)
	src := filepath.Join(root, "source.bin")
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	submit := func(name string) string {
		t.Helper()
		id, err := Submit(store, Spec{
			Artifact: Artifact{Size: int64(len(body)), Digest: digest},
			Sources:  []Source{{Scheme: "file", Locator: src}},
			Sink:     Sink{Final: name},
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	first := submit("first.bin")
	if err := r.Run(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(finalOf(t, store, first), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, err = file.WriteAt([]byte{body[0] ^ 0xff}, 0)
	if err := errors.Join(err, file.Close()); err != nil {
		t.Fatal(err)
	}
	second := submit("second.bin")
	if err := r.Run(t.Context(), second); err != nil {
		t.Fatalf("the next source should deliver the verified bytes: %v", err)
	}
	if got, err := os.ReadFile(finalOf(t, store, second)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the replacement did not match the requested digest: %v", err)
	}
}

func TestStoreSnapshotProofFollowsStagedBytes(t *testing.T) {
	root := t.TempDir()
	body, digest := payload(t, 2<<20)
	src := filepath.Join(root, "source.bin")
	stage := filepath.Join(root, "staged.bin")
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	writer, err := os.OpenFile(src, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	changed := false
	const offset = 1 << 20
	heldStage, cloned, err := snapshotStoreFile(t.Context(), src, stage, int64(len(body)), nil, func() {
		if changed {
			return
		}
		changed = true
		// This runs after the first ordinary copy chunk, or after the
		// filesystem made an independent reflink snapshot.
		if _, err := writer.WriteAt([]byte{body[offset] ^ 0xff}, offset); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer heldStage.close()
	_, stagedDigest, err := hashFile(t.Context(), stage, nil)
	if err != nil || !changed || sameDigest(stagedDigest, digest) != cloned {
		t.Fatalf("staged digest %q, cloned %v, source changed %v: %v", stagedDigest, cloned, changed, err)
	}
}

func TestFencedStoreSnapshotLeavesCheckpointAndPartial(t *testing.T) {
	r, store, root := newRunner(t)
	body, digest := payload(t, 64<<10)
	src := filepath.Join(root, "source.bin")
	partial := filepath.Join(root, "partial.bin")
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	prefix := body[:1024]
	if err := os.WriteFile(partial, prefix, 0o600); err != nil {
		t.Fatal(err)
	}
	spec := Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "https", Locator: "https://example.invalid/source"}},
		Sink:     Sink{Partial: partial, Final: filepath.Join(root, "final.bin")},
	}
	id, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	held, err := store.Claim(id, "test-runner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	epoch := held.Lease.Epoch
	held, err = store.Update(id, epoch, func(rec *job.Record) error {
		rec.Progress.Done = int64(len(prefix))
		return setCheckpoint(rec, Checkpoint{VerifiedPrefix: int64(len(prefix))})
	})
	if err != nil {
		t.Fatal(err)
	}
	r.Store = refusingRenew{Store: store, why: job.ErrStaleEpoch}
	r.startMarks(held, spec, epoch)
	stage, err := r.placeProven(t.Context(), held, spec, epoch, partial, []Source{{Scheme: "file", Locator: src, proven: true}})
	if err != nil || stage == nil {
		t.Fatalf("could not verify the attempt's stage: %v", err)
	}
	_, err = r.deliverReuse(t.Context(), id, epoch, stage, spec.Sink.Final, nil, nil)
	if !errors.Is(err, job.ErrStaleEpoch) {
		t.Fatalf("wanted the delivery fence, got %v", err)
	}
	if err := stage.close(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, prefix) {
		t.Fatalf("verified prefix changed: %v", err)
	}
	after, err := store.Load(id)
	if err != nil || after.Progress.Done != int64(len(prefix)) {
		t.Fatalf("checkpoint changed: %+v, %v", after, err)
	}
	checkpoint, err := CheckpointOf(after)
	if err != nil || checkpoint.VerifiedPrefix != int64(len(prefix)) {
		t.Fatalf("verified prefix checkpoint changed: %+v, %v", checkpoint, err)
	}
	if _, err := os.Lstat(reuseStage(partial, id, epoch)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the fenced attempt left a snapshot: %v", err)
	}
}

type observingReuseRenewal struct {
	job.Store
	renewals *atomic.Int64
}

func (s observingReuseRenewal) Renew(id string, epoch int64, ttl time.Duration) (*job.Record, error) {
	record, err := s.Store.Renew(id, epoch, ttl)
	if err == nil {
		s.renewals.Add(1)
	}
	return record, err
}

func TestReuseFinalCheckPrecedesRenewal(t *testing.T) {
	for _, mode := range []string{"proof-lost", "copy-fallback", "fallback-proof-lost"} {
		t.Run(mode, func(t *testing.T) {
			r, store, root := newRunner(t)
			body, digest := payload(t, 4096)
			prefix := body[:1024]
			source := filepath.Join(root, "source.bin")
			partial := filepath.Join(root, "partial.bin")
			final := filepath.Join(root, "final.bin")
			oldDestination := []byte("previous destination")
			for path, data := range map[string][]byte{source: body, partial: prefix, final: oldDestination} {
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			id, err := Submit(store, Spec{
				Artifact: Artifact{Digest: digest, Size: int64(len(body))},
				Sources:  []Source{{Scheme: "https", Locator: "https://example.invalid/artifact"}},
				Sink:     Sink{Partial: partial, Final: final},
			})
			if err != nil {
				t.Fatal(err)
			}
			held, err := store.Claim(id, r.Owner, r.LeaseTTL)
			if err != nil {
				t.Fatal(err)
			}
			epoch := held.Lease.Epoch
			if _, err := store.Update(id, epoch, func(rec *job.Record) error {
				rec.Progress.Done = int64(len(prefix))
				return setCheckpoint(rec, Checkpoint{VerifiedPrefix: int64(len(prefix))})
			}); err != nil {
				t.Fatal(err)
			}
			stage, _, err := snapshotStoreFile(t.Context(), source, reuseStage(partial, id, epoch), int64(len(body)), nil, func() {})
			defer func() { r.closeReuseFile(id, stage) }()
			if err != nil {
				t.Fatal(err)
			}
			if err := stage.verify(t.Context(), digest, func() {}); err != nil {
				t.Fatal(err)
			}
			var renewals atomic.Int64
			r.Store = observingReuseRenewal{Store: store, renewals: &renewals}
			lost := errors.New("migration origin became unavailable before renewal")
			var checkedAt int64
			checks := 0
			checkSink := func() (bool, error) {
				checks++
				checkedAt = renewals.Load()
				if mode == "proof-lost" || mode == "fallback-proof-lost" && checks == 2 {
					return false, lost
				}
				return true, nil
			}
			renames := 0
			savedRename := renameFile
			t.Cleanup(func() { renameFile = savedRename })
			renameFile = func(from, to string) error {
				renames++
				if checkedAt+1 != renewals.Load() {
					t.Error("rename did not renew after the folder check")
					return lost
				}
				if mode == "proof-lost" {
					return lost
				}
				if from == stage.path {
					return errors.New("fixture cannot rename the original across volumes")
				}
				if filepath.Dir(from) != filepath.Dir(final) || !strings.HasSuffix(from, ".delivering") || to != final {
					t.Errorf("unexpected fallback placement %q to %q", from, to)
					return errors.New("unexpected fallback placement")
				}
				return savedRename(from, to)
			}
			_, err = r.deliverReuse(t.Context(), id, epoch, stage, final, nil, checkSink)
			wantDestination := oldDestination
			switch mode {
			case "proof-lost":
				if !errors.Is(err, lost) || renames != 0 || checks != 1 || renewals.Load() != 0 {
					t.Fatalf("lost proof: %d checks, %d rename attempts, error %v", checks, renames, err)
				}
			case "fallback-proof-lost":
				if !errors.Is(err, lost) || renames != 1 || checks != 2 || renewals.Load() != checkedAt {
					t.Fatalf("lost fallback proof: %d checks, %d rename attempts, error %v", checks, renames, err)
				}
				copyPath := fmt.Sprintf("%s.%s.%d.delivering", final, id, epoch)
				if got, err := os.ReadFile(copyPath); err != nil || !bytes.Equal(got, body) {
					t.Fatalf("the refused fallback copy did not survive: %v", err)
				}
			case "copy-fallback":
				if err != nil || renames != 2 || checks != 2 {
					t.Fatalf("fallback: %d checks, %d rename attempts, error %v", checks, renames, err)
				}
				wantDestination = body
			}
			if mode != "copy-fallback" {
				stagePath := stage.path
				if err := stage.close(); err != nil {
					t.Fatal(err)
				}
				stage = nil
				if got, err := os.ReadFile(stagePath); err != nil || !bytes.Equal(got, body) {
					t.Fatalf("the refused stage did not survive: %v", err)
				}
			}
			if got, err := os.ReadFile(final); err != nil || !bytes.Equal(got, wantDestination) {
				t.Fatalf("destination differs: %v", err)
			}
			if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, prefix) {
				t.Fatalf("partial differs: %v", err)
			}
			rec, err := store.Load(id)
			if err != nil || rec.Progress.Done != int64(len(prefix)) || rec.State == job.StateTransferred {
				t.Fatalf("delivery changed the checkpoint or recorded completion: %+v %v", rec, err)
			}
		})
	}
}

type refusingReuseWake struct{}

func (refusingReuseWake) Hold(string, string) (job.Held, error) {
	return nil, errors.New("fixture does not take a platform wake hold")
}

func TestReuseWaitingSinkCheckCannotDeliverAfterLeaseTakeover(t *testing.T) {
	r, store, root := newRunner(t)
	r.Wake = refusingReuseWake{}
	body, digest := payload(t, 4096)
	source := filepath.Join(root, "source.bin")
	partial := filepath.Join(root, "partial.bin")
	final := filepath.Join(root, "final.bin")
	oldDestination := []byte("old destination")
	for path, data := range map[string][]byte{source: body, partial: body[:1024], final: oldDestination} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	id, err := Submit(store, Spec{
		Artifact: Artifact{Size: int64(len(body)), Digest: digest},
		Sources:  []Source{{Scheme: "file", Locator: source, Attrs: map[string]string{"store": "local"}}},
		Sink:     Sink{Partial: partial, Final: final},
	})
	if err != nil {
		t.Fatal(err)
	}
	submitted, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	recorded, err := SpecOf(submitted)
	if err != nil {
		t.Fatal(err)
	}
	// The check sees the persisted spelling, and placement sees the local sink.
	placedPartial, placedFinal, err := LocalSink(store, id, recorded.Sink)
	if err != nil || filepath.Clean(placedPartial) != partial || filepath.Clean(placedFinal) != final {
		t.Fatalf("the recorded sink resolves to %q and %q, want %q and %q: %v", placedPartial, placedFinal, partial, final, err)
	}
	// This bounds only the isolated runner/check handshake in the fixture.
	const promotionBudget = 15 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), promotionBudget)
	defer cancel()
	checking := make(chan int64, 1)
	checkFinished := make(chan struct{})
	checks := 0
	ctx = sinkcheck.WithLegacySinkCheck(ctx, func(ctx context.Context, jobID, checkPartial, checkFinal string) (bool, error) {
		if jobID != id || checkPartial != recorded.Sink.Partial || checkFinal != recorded.Sink.Final {
			return false, fmt.Errorf("the check received a different sink for %q: %q and %q", jobID, checkPartial, checkFinal)
		}
		checks++
		if checks == 1 {
			return true, nil
		}
		if checks != 2 {
			return false, errors.New("the check was invoked after its refused attempt")
		}
		held, err := store.Load(id)
		if err != nil {
			return false, err
		}
		checking <- held.Lease.Epoch
		select {
		case <-checkFinished:
			return true, nil
		case <-ctx.Done():
			return false, ctx.Err()
		}
	})
	savedRename := renameFile
	t.Cleanup(func() { renameFile = savedRename })
	renames := 0
	renameFile = func(_, _ string) error {
		renames++
		return errors.New("the retired holder attempted a rename")
	}
	finished := make(chan struct{})
	var runErr error
	go func() {
		defer close(finished)
		runErr = r.Run(ctx, id)
	}()
	defer func() {
		cancel()
		<-finished
	}()

	var oldEpoch int64
	select {
	case oldEpoch = <-checking:
	case <-finished:
		t.Fatalf("runner exited before its final sink check: %v", runErr)
	case <-ctx.Done():
		t.Fatal("runner did not reach its final sink check")
	}
	stage := reuseStage(placedPartial, id, oldEpoch)
	for path, data := range map[string][]byte{stage: body, partial: body[:1024], final: oldDestination} {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("the waiting check did not preserve %s: %v", path, err)
		}
	}
	if err := store.Release(id, oldEpoch); err != nil {
		t.Fatal(err)
	}
	successor, err := store.Claim(id, "takeover", r.LeaseTTL)
	if err != nil || successor.Lease.Epoch <= oldEpoch {
		t.Fatalf("the successor did not take the lease: %+v, %v", successor, err)
	}
	newPartial, newFinal := []byte("successor partial"), []byte("successor destination")
	for path, data := range map[string][]byte{partial: newPartial, final: newFinal} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	close(checkFinished)
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("runner did not return after the sink check")
	}
	if !errors.Is(runErr, job.ErrStaleEpoch) || checks != 2 || renames != 0 {
		t.Fatalf("old holder: %d checks, %d renames, error %v", checks, renames, runErr)
	}
	for path, data := range map[string][]byte{stage: body, partial: newPartial, final: newFinal} {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("lease refusal changed %s: %v", path, err)
		}
	}
	after, err := store.Load(id)
	if err != nil || after.Lease.Owner != successor.Lease.Owner || after.Lease.Epoch != successor.Lease.Epoch ||
		!after.Lease.ExpiresAt.Equal(successor.Lease.ExpiresAt.Time) || after.State != successor.State ||
		after.Progress.Done != successor.Progress.Done || after.Progress.Total != successor.Progress.Total {
		t.Fatalf("the old holder changed the successor's record: %+v, %v", after, err)
	}
}

func TestRecordedJobHintCannotSupplyAFileTheStoreNeverProved(t *testing.T) {
	testRefusedReuseHint(t, "job", DefaultFetchers())
}

func TestMarkedFileHintDoesNotGrantRuntimeFileAuthority(t *testing.T) {
	testRefusedReuseHint(t, "local", NewFetchers(ProvenFile{}))
}

func testRefusedReuseHint(t *testing.T, marker string, fetchers *Fetchers) {
	t.Helper()
	r, store, root := newRunner(t)
	r.Fetchers = fetchers
	body, digest := payload(t, 4096)
	source := filepath.Join(root, "recorded.bin")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	spec := Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources: []Source{{Scheme: "file", Locator: source,
			Attrs: map[string]string{"store": marker, "job": "not-proven"}}},
		Sink: Sink{Final: "result.bin"},
	}
	id, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), id); err == nil {
		t.Fatal("the unproven hint supplied file bytes")
	}
	if _, err := os.Lstat(finalOf(t, store, id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the unproven hint left a delivery: %v", err)
	}
	rec, err := store.Load(id)
	if err != nil || rec.Progress.Done != 0 || rec.State == job.StateTransferred {
		t.Fatalf("unproven hint changed transfer evidence: %+v, %v", rec, err)
	}
}

func TestCorruptReuseHintFallsThroughAndPreservesResumedPrefix(t *testing.T) {
	r, store, root := newRunner(t)
	body, digest := payload(t, 4096)
	correct := filepath.Join(root, "correct.bin")
	wrong := filepath.Join(root, "hint.bin")
	if err := os.WriteFile(correct, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wrong, bytes.Repeat([]byte{0xff}, len(body)), 0o600); err != nil {
		t.Fatal(err)
	}
	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources: []Source{
			{Scheme: "file", Locator: wrong, Attrs: map[string]string{"store": "local"}},
			{Scheme: "file", Locator: correct},
		},
		Sink: Sink{Final: "result.bin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.Claim(id, "first-attempt", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	partial := partialOf(t, store, id)
	prefix := body[:1024]
	if err := os.WriteFile(partial, prefix, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(id, first.Lease.Epoch, func(rec *job.Record) error {
		rec.Progress.Done = int64(len(prefix))
		return setCheckpoint(rec, Checkpoint{VerifiedPrefix: int64(len(prefix))})
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(id, first.Lease.Epoch); err != nil {
		t.Fatal(err)
	}
	observed := false
	r.Logf = func(format string, args ...any) {
		if !strings.Contains(fmt.Sprintf(format, args...), "skipped a reuse candidate") {
			return
		}
		observed = true
		if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, prefix) {
			t.Errorf("refused hint touched the partial: %v", err)
		}
		rec, err := store.Load(id)
		if err != nil || rec.Progress.Done != int64(len(prefix)) {
			t.Errorf("refused hint touched the checkpoint: %+v, %v", rec, err)
		}
	}
	if err := r.Run(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if !observed {
		t.Fatal("the corrupt snapshot was not refused through the staged path")
	}
	if got, err := os.ReadFile(finalOf(t, store, id)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("fallback bytes differ: %v", err)
	}
}

type replaceLeaseAfterReuse struct {
	*job.FileStore
	partial, stage string
	successor      []byte
	afterRenew     bool
	newEpoch       int64
}

func (s *replaceLeaseAfterReuse) Renew(id string, epoch int64, ttl time.Duration) (*job.Record, error) {
	if _, err := os.Stat(s.stage); err != nil || s.newEpoch != 0 {
		return s.FileStore.Renew(id, epoch, ttl)
	}
	var renewed *job.Record
	if s.afterRenew {
		var err error
		renewed, err = s.FileStore.Renew(id, epoch, ttl)
		if err != nil {
			return nil, err
		}
	}
	if err := s.FileStore.Release(id, epoch); err != nil {
		return nil, err
	}
	next, err := s.FileStore.Claim(id, "takeover", ttl)
	if err != nil {
		return nil, err
	}
	s.newEpoch = next.Lease.Epoch
	if err := os.WriteFile(s.partial, s.successor, 0o600); err != nil {
		return nil, err
	}
	if s.afterRenew {
		return renewed, nil
	}
	return s.FileStore.Renew(id, epoch, ttl)
}

func TestVerifiedReuseRenewsAgainBeforeDelivery(t *testing.T) {
	r, store, root := newRunner(t)
	body, digest := payload(t, 4096)
	source := filepath.Join(root, "source.bin")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "file", Locator: source, Attrs: map[string]string{"store": "local"}}},
		Sink:     Sink{Final: "result.bin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	partial := partialOf(t, store, id)
	successor := []byte("the next attempt's partial")
	swap := &replaceLeaseAfterReuse{FileStore: store.(*job.FileStore), partial: partial,
		stage: reuseStage(partial, id, 1), successor: successor}
	r.Store = swap
	if err := r.Run(t.Context(), id); !errors.Is(err, job.ErrStaleEpoch) || swap.newEpoch == 0 {
		t.Fatalf("previous owner reached delivery: epoch=%d, %v", swap.newEpoch, err)
	}
	if _, err := os.Lstat(finalOf(t, store, id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("previous owner published a destination: %v", err)
	}
	if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, successor) {
		t.Fatalf("the previous attempt changed the new holder's partial: %v", err)
	}
	if err := store.Release(id, swap.newEpoch); err != nil {
		t.Fatal(err)
	}
	runner := NewRunner(store, "takeover")
	if err := runner.Run(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(finalOf(t, store, id)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("successor delivered different bytes: %v", err)
	}
}

// A delivered file still comes from this attempt's verified stage if a
// successor claims the lease immediately after the final successful renew.
func TestLateReuseAfterRenewDeliversOnlyItsVerifiedStage(t *testing.T) {
	r, store, root := newRunner(t)
	body, digest := payload(t, 4096)
	source := filepath.Join(root, "source.bin")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	id, err := Submit(store, Spec{
		Artifact: Artifact{Size: int64(len(body)), Digest: digest},
		Sources:  []Source{{Scheme: "file", Locator: source, Attrs: map[string]string{"store": "local"}}},
		Sink:     Sink{Final: "result.bin"},
	})
	if err != nil {
		t.Fatal(err)
	}
	partial := partialOf(t, store, id)
	successor := []byte("unfinished bytes belonging to the next owner")
	swap := &replaceLeaseAfterReuse{FileStore: store.(*job.FileStore), partial: partial,
		stage: reuseStage(partial, id, 1), successor: successor, afterRenew: true}
	r.Store = swap
	if err := r.Run(t.Context(), id); !errors.Is(err, job.ErrStaleEpoch) || swap.newEpoch == 0 {
		t.Fatalf("late attempt did not report the lost record lease: epoch=%d, %v", swap.newEpoch, err)
	}
	if got, err := os.ReadFile(finalOf(t, store, id)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("delivered bytes do not match the held stage: %v", err)
	}
	if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, successor) {
		t.Fatalf("the late attempt changed the new holder's partial: %v", err)
	}
	rec, err := store.Load(id)
	if err != nil || rec.Lease.Epoch != swap.newEpoch || rec.State == job.StateTransferred {
		t.Fatalf("late attempt changed the successor's record: %+v %v", rec, err)
	}
}

func TestReuseKeepsLibraryPartialAndEarlierStage(t *testing.T) {
	r, store, root := newRunner(t)
	body, digest := payload(t, 4096)
	source, final := filepath.Join(root, "source.bin"), filepath.Join(root, "requested.bin")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	spec := Spec{
		Artifact: Artifact{Size: int64(len(body)), Digest: digest},
		Sources:  []Source{{Scheme: "file", Locator: source, Attrs: map[string]string{"store": "local"}}},
		Sink:     Sink{Final: final},
	}
	id, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	first, err := store.Claim(id, "first", r.LeaseTTL)
	if err != nil {
		t.Fatal(err)
	}
	partial := partialOf(t, store, id)
	old := reuseStage(partial, id, first.Lease.Epoch)
	keep := []byte("ordinary file next to the library destination")
	for _, path := range []string{partial, old} {
		if err := os.WriteFile(path, keep, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Release(id, first.Lease.Epoch); err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(final); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the requested output did not receive the verified bytes: %v", err)
	}
	for _, path := range []string{partial, old} {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, keep) {
			t.Fatalf("reuse changed an ordinary file at %s: %v", path, err)
		}
	}
}

func TestCleanReuseStagesOwnsOnlyEarlierPlainFilesAndRemovesSixteen(t *testing.T) {
	r, store, _ := newRunner(t)
	id, err := Submit(store, Spec{Sources: []Source{{Scheme: "file", Locator: filepath.Join(t.TempDir(), "unused.bin")}}, Sink: Sink{Final: "result.bin"}})
	if err != nil {
		t.Fatal(err)
	}
	partial := partialOf(t, store, id)
	const currentEpoch = 20
	for i := int64(1); i <= currentEpoch; i++ {
		rec, err := store.Claim(id, "fixture", r.LeaseTTL)
		if err != nil || rec.Lease.Epoch != i {
			t.Fatalf("fixture epoch %d: %+v %v", i, rec, err)
		}
		if i < currentEpoch {
			if err := store.Release(id, i); err != nil {
				t.Fatal(err)
			}
		}
	}
	for i := int64(1); i <= 18; i++ {
		if err := os.WriteFile(reuseStage(partial, id, i), nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	current := reuseStage(partial, id, currentEpoch)
	other := reuseStage(partial, "other-job", 1)
	alias := partial + "." + id + ".019.reuse"
	for _, path := range []string{current, other, alias} {
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	directory := reuseStage(partial, id, 19)
	if err := os.Mkdir(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	r.cleanReuseStages(t.Context(), id, partial, currentEpoch)
	remaining := 0
	for i := int64(1); i <= 18; i++ {
		if _, err := os.Lstat(reuseStage(partial, id, i)); err == nil {
			remaining++
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	if remaining != 2 {
		t.Fatalf("cleanup kept %d plain older stages, want 2", remaining)
	}
	for _, path := range []string{current, other, alias, directory} {
		if _, err := os.Lstat(path); err != nil {
			t.Fatalf("cleanup removed a different entry %s: %v", filepath.Base(path), err)
		}
	}
}

func TestStoreSnapshotCompletesResumedDownload(t *testing.T) {
	r, store, root := newRunner(t)
	body, digest := payload(t, 64<<10)
	src := filepath.Join(root, "source.bin")
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	spec := Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "file", Locator: src}},
		Sink:     Sink{Final: "first.bin"},
	}
	first, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	spec.Sources[0].Locator = filepath.Join(root, "gone.bin")
	spec.Sink.Final = "resumed.bin"
	resumed, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	prefix := body[:4096]
	if err := os.WriteFile(partialOf(t, store, resumed), prefix, 0o600); err != nil {
		t.Fatal(err)
	}
	held, err := store.Claim(resumed, "initial-runner", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	epoch := held.Lease.Epoch
	if _, err := store.Update(resumed, epoch, func(rec *job.Record) error {
		rec.Progress.Done = int64(len(prefix))
		return setCheckpoint(rec, Checkpoint{VerifiedPrefix: int64(len(prefix))})
	}); err != nil {
		t.Fatal(err)
	}
	orphan := reuseStage(partialOf(t, store, resumed), resumed, epoch)
	if err := os.WriteFile(orphan, []byte("unfinished staged copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(resumed, epoch); err != nil {
		t.Fatal(err)
	}
	if err := r.Run(t.Context(), resumed); err != nil {
		t.Fatalf("the store snapshot should complete the resumed download: %v", err)
	}
	if got, err := os.ReadFile(finalOf(t, store, resumed)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("resumed bytes differ: %v", err)
	}
	if _, err := os.Lstat(orphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the new lease did not clean its previous stage: %v", err)
	}
}

// A clone fails cleanly where blocks cannot be shared, and a successful one
// is a file of its own with the source's bytes.
func TestCloneIsAFileOfItsOwnOrRefused(t *testing.T) {
	root := placementRoot(t)
	body, _ := payload(t, 70000)
	src := filepath.Join(root, "src.bin")
	if err := os.WriteFile(src, body, 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(root, "dst.bin")
	err := cloneInto(src, dst)
	if err != nil {
		if !errors.Is(err, errNoClone) {
			t.Fatalf("clone: %v", err)
		}
		if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a refused clone left %s: %v", dst, err)
		}
		t.Logf("this volume shares no blocks; placement copies: %v", err)
		return
	}
	if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("clone bytes differ: %v", err)
	}
	if err := os.WriteFile(dst, []byte("changed"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(src); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("writing the clone changed its source: %v", err)
	}
	if err := cloneInto(src, dst); err == nil || errors.Is(err, errNoClone) {
		t.Fatalf("a clone onto an existing file: %v", err)
	}
}
