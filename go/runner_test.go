package download

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/sinkcheck"
	job "github.com/openabstractions/abstraction-job/go"
)

func payload(t *testing.T, n int) ([]byte, string) {
	t.Helper()
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return b, "sha256:" + hex.EncodeToString(sum[:])
}

func newRunner(t *testing.T) (*Runner, job.Store, string) {
	t.Helper()
	root := t.TempDir()
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "test-runner")
	r.PersistEvery = 4096 // exercise the persist path in small tests
	return r, store, root
}

type observingSinkUpdate struct {
	job.Store
	job.Scratch
	updated *atomic.Bool
}

func (s observingSinkUpdate) Update(id string, epoch int64, change func(*job.Record) error) (*job.Record, error) {
	record, err := s.Store.Update(id, epoch, change)
	if err == nil {
		s.updated.Store(true)
	}
	return record, err
}

func TestFirstSinkCheckFollowsTheRecordWrite(t *testing.T) {
	r, store, root := newRunner(t)
	source := filepath.Join(root, "source.bin")
	const partialName, finalName = "retained.part", "retained.bin"
	if err := os.WriteFile(source, []byte("new fixture bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{partialName, finalName} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	id, err := Submit(store, Spec{Sources: []Source{{Scheme: "file", Locator: source}},
		Sink: Sink{Partial: partialName, Final: finalName}})
	if err != nil {
		t.Fatal(err)
	}
	rec, err := store.Claim(id, r.Owner, r.LeaseTTL)
	if err != nil {
		t.Fatal(err)
	}
	epoch := rec.Lease.Epoch
	rec, err = store.Update(id, epoch, func(rr *job.Record) error {
		rr.Error = "failure from the previous attempt"
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	var updated atomic.Bool
	r.Store = observingSinkUpdate{Store: store, Scratch: store.(job.Scratch), updated: &updated}
	unavailable := errors.New("fixture migration origin unavailable")
	checks := 0
	ctx := sinkcheck.WithLegacySinkCheck(t.Context(), func(context.Context, string, string, string) (bool, error) {
		checks++
		if !updated.Load() {
			return true, nil
		}
		return false, unavailable
	})
	if err := r.run(ctx, rec, epoch); !errors.Is(err, unavailable) || !updated.Load() || checks != 1 {
		t.Fatalf("record updated %v, sink checks %d, outcome %v", updated.Load(), checks, err)
	}
	for _, name := range []string{partialName, finalName} {
		if got, err := os.ReadFile(filepath.Join(root, name)); err != nil || string(got) != name {
			t.Fatalf("retained file changed: %q, %v", got, err)
		}
	}
}

func TestManagedDownloadChecksRemainingBytesBeforeWriting(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprint(refused), func(t *testing.T) {
			r, store, root := newRunner(t)
			content, digest := payload(t, 4096)
			server := rangeServer(t, content)
			id := job.NewID()
			_, err := submitAs(store, id, Spec{
				Artifact: Artifact{Digest: digest, Size: int64(len(content))},
				Sources:  []Source{{Scheme: "https", Locator: server.URL}},
				Sink:     Sink{Partial: "work/" + id, Final: "results/" + id},
			})
			if err != nil {
				t.Fatal(err)
			}
			partial := partialOf(t, store, id)
			const prefix = 1024
			if err := os.MkdirAll(filepath.Dir(partial), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(partial, content[:prefix], 0600); err != nil {
				t.Fatal(err)
			}
			stageDeadOwner(t, store, id, prefix, prefix)
			checks := 0
			r.CheckWriteSpace = func(folder string, additional int64) error {
				checks++
				if folder != filepath.Join(root, "work") || additional != int64(len(content)-prefix) {
					t.Fatalf("reserve check for %s: %d additional bytes", folder, additional)
				}
				if refused {
					return Terminal(ErrRefused)
				}
				return nil
			}
			err = r.Run(t.Context(), id)
			if checks != 1 || refused != errors.Is(err, ErrRefused) || !refused && err != nil {
				t.Fatal(checks, err)
			}
			if refused {
				if current, err := os.ReadFile(partial); err != nil || string(current) != string(content[:prefix]) {
					t.Fatal("reserve refusal changed the partial", err)
				}
			} else if result, err := os.ReadFile(finalOf(t, store, id)); err != nil || string(result) != string(content) {
				t.Fatal("allowed download did not publish", err)
			}
		})
	}
}

func TestManagedDownloadStreamNeverWritesPastKnownSize(t *testing.T) {
	r, store, _ := newRunner(t)
	content, _ := payload(t, 8192)
	server := rangeServer(t, content)
	id := job.NewID()
	const size = 4096
	_, err := submitAs(store, id, Spec{
		Artifact: Artifact{Size: size},
		Sources:  []Source{{Scheme: "https", Locator: server.URL}},
		Sink:     Sink{Partial: "work/" + id, Final: "results/" + id},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.CheckWriteSpace = func(string, int64) error { return nil }
	if err := r.Run(t.Context(), id); !errors.Is(err, ErrOversize) {
		t.Fatal("expected a size refusal", err)
	}
	if info, err := os.Stat(partialOf(t, store, id)); !errors.Is(err, os.ErrNotExist) && (err != nil || info.Size() > size) {
		t.Fatal("oversize source wrote past the known limit", info, err)
	}
}

func submit(t *testing.T, store job.Store, root, digest string, size int64, sources ...Source) string {
	t.Helper()
	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: size},
		Sources:  sources,
		Sink:     Sink{Final: filepath.Join(root, "final.bin")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// partialOf reads the working file's path out of the job's own spec.
func partialOf(t *testing.T, store job.Store, id string) string {
	t.Helper()
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := SpecOf(rec)
	if err != nil {
		t.Fatal(err)
	}
	partial, _, err := LocalSink(store, id, spec.Sink)
	if err != nil {
		t.Fatal(err)
	}
	return partial
}

func finalOf(t *testing.T, store job.Store, id string) string {
	t.Helper()
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := SpecOf(rec)
	if err != nil {
		t.Fatal(err)
	}
	_, final, err := LocalSink(store, id, spec.Sink)
	if err != nil {
		t.Fatal(err)
	}
	return final
}

// rangeServer serves content and honours Range, like any sane file host.
func rangeServer(t *testing.T, body []byte) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "blob.bin", time.Unix(0, 0), strings.NewReader(string(body)))
	}))
	t.Cleanup(s.Close)
	return s
}

// stageDeadOwner leaves the job in the state a crashed owner leaves it in: a
// lease nobody will renew, and progress recorded up to verified.
//
// The lease is expired on demand rather than waited out. A recall with no grace
// moves ExpiresAt to now, which is the store's own way of ending a lease early
// and the only one that does not ask how fast this machine writes: the TTL below
// is never reached, so no number here asserts a speed. Claim replaces the whole
// lease, so the recall marker does not survive into whoever takes over next.
func stageDeadOwner(t *testing.T, store job.Store, id string, done, verified int64) {
	t.Helper()
	held, err := store.Claim(id, "dead-owner", time.Hour)
	if err != nil {
		t.Fatalf("stage claim: %v", err)
	}
	if _, err := store.Update(id, held.Lease.Epoch, func(rr *job.Record) error {
		rr.Progress.Done = done
		return rr.SetCheckpoint(Checkpoint{VerifiedPrefix: verified})
	}); err != nil {
		t.Fatalf("stage progress: %v", err)
	}
	if _, err := store.Recall(id, held.Lease.Epoch, "the owner is gone", "test", 0); err != nil {
		t.Fatalf("stage lapse: %v", err)
	}
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Lease.Held(time.Now()) {
		t.Fatalf("staging did not take: %s still holds the lease", rec.Lease.Owner)
	}
	cp, err := CheckpointOf(rec)
	if err != nil {
		t.Fatal(err)
	}
	if cp.VerifiedPrefix != verified {
		t.Fatalf("staging did not take: verified_prefix is %d, want %d", cp.VerifiedPrefix, verified)
	}
}

type leaseWatchingStore struct {
	job.Store
	ttl time.Duration
}

func (s *leaseWatchingStore) Claim(id, owner string, ttl time.Duration) (*job.Record, error) {
	s.ttl = ttl
	return s.Store.Claim(id, owner, ttl)
}

// Staging a crashed owner must end its lease, never sit through it. The
// comparison is the helper's own TTL against the helper's own elapsed time, so
// it says nothing about how fast this machine is: a helper that waits out its
// lease fails here on every machine, and one that expires it passes on every
// machine.
func TestStagingEndsItsLeaseRatherThanWaitingForIt(t *testing.T) {
	_, store, root := newRunner(t)
	body, digest := payload(t, 4<<10)
	id := submit(t, store, root, digest, int64(len(body)),
		Source{Scheme: "https", Locator: rangeServer(t, body).URL})
	watched := &leaseWatchingStore{Store: store}

	start := time.Now()
	stageDeadOwner(t, watched, id, 2<<10, 1<<10)
	if waited := time.Since(start); waited >= watched.ttl {
		t.Fatalf("staging spent %v of a %v lease: the lease was waited out, not ended", waited, watched.ttl)
	}
}

func TestFetchOverHTTP(t *testing.T) {
	body, digest := payload(t, 64<<10)
	srv := rangeServer(t, body)
	r, store, root := newRunner(t)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "https", Locator: srv.URL})

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("Run: %v", err)
	}
	rec, _ := store.Load(id)
	if rec.State != job.StateTransferred {
		t.Fatalf("state = %s, want transferred", rec.State)
	}
	got, err := os.ReadFile(finalOf(t, store, id))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(body) {
		t.Fatal("delivered bytes differ from the source")
	}
}

// TestFetchFromFileSource covers the NAS tier: a UNC path and a local path are
// the same thing to the operating system, which is why there is no SMB protocol
// implementation and should not be.
func TestFetchFromFileSource(t *testing.T) {
	body, digest := payload(t, 32<<10)
	r, store, root := newRunner(t)
	src := filepath.Join(root, "source.bin")
	if err := os.WriteFile(src, body, 0o644); err != nil {
		t.Fatal(err)
	}
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "file", Locator: src})

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got, _ := os.ReadFile(finalOf(t, store, id))
	if string(got) != string(body) {
		t.Fatal("delivered bytes differ from the source")
	}
}

// TestResumeFromPartial is the point of the whole layer. A previous owner left
// a half-written file and a record saying how much of it was proven; the new
// runner must ask only for the rest, and must still end up with a file whose
// digest matches — which it can only do if it rebuilt the hash over the prefix
// it inherited rather than assuming it.
func TestResumeFromPartial(t *testing.T) {
	body, digest := payload(t, 100<<10)
	half := int64(40 << 10)

	var rangeAsked string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rangeAsked = r.Header.Get("Range")
		http.ServeContent(w, r, "blob.bin", time.Unix(0, 0), strings.NewReader(string(body)))
	}))
	t.Cleanup(srv.Close)

	r, store, root := newRunner(t)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "https", Locator: srv.URL})

	// Stage what a dead owner would have left behind.
	if err := os.WriteFile(partialOf(t, store, id), body[:half], 0o644); err != nil {
		t.Fatal(err)
	}
	stageDeadOwner(t, store, id, half, half)

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if rangeAsked != "bytes="+strconv.FormatInt(half, 10)+"-" {
		t.Fatalf("Range header was %q; the runner did not resume", rangeAsked)
	}
	got, _ := os.ReadFile(finalOf(t, store, id))
	if string(got) != string(body) {
		t.Fatal("resumed file does not match the source")
	}
}

// TestResumeDiscardsUnprovenBytes: the record says 40 KiB were proven but 60 KiB
// are on disk. The extra 20 KiB were written by an owner that died before
// proving them, and nothing vouches for them — here they are deliberately
// garbage. A runner that trusted the file length would produce a file of exactly
// the right size containing corruption, which is the failure this project
// exists to refuse.
func TestResumeDiscardsUnprovenBytes(t *testing.T) {
	body, digest := payload(t, 100<<10)
	proven := int64(40 << 10)

	srv := rangeServer(t, body)
	r, store, root := newRunner(t)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "https", Locator: srv.URL})

	staged := append(append([]byte(nil), body[:proven]...), make([]byte, 20<<10)...) // 20 KiB of zeros
	if err := os.WriteFile(partialOf(t, store, id), staged, 0o644); err != nil {
		t.Fatal(err)
	}
	stageDeadOwner(t, store, id, int64(len(staged)), proven)

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got, _ := os.ReadFile(finalOf(t, store, id))
	if string(got) != string(body) {
		t.Fatal("the unproven tail was kept; the delivered file is corrupt")
	}
}

// TestPartialShorterThanRecord: the record claims more was proven than the file
// actually holds. The file is the floor — the claim is cut down to what is on
// disk, the hash is rebuilt over the bytes that are there, and the transfer
// carries on from them. The partial is never deleted, because deleting it is
// the 40 GB this layer exists not to fetch twice.
func TestPartialShorterThanRecord(t *testing.T) {
	body, digest := payload(t, 64<<10)
	var asked string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		asked = req.Header.Get("Range")
		http.ServeContent(w, req, "blob.bin", time.Unix(0, 0), strings.NewReader(string(body)))
	}))
	t.Cleanup(srv.Close)
	r, store, root := newRunner(t)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "https", Locator: srv.URL})

	if err := os.WriteFile(partialOf(t, store, id), body[:1000], 0o644); err != nil {
		t.Fatal(err)
	}
	stageDeadOwner(t, store, id, 50000, 50000) // a lie the file cannot back up

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got, _ := os.ReadFile(finalOf(t, store, id))
	if string(got) != string(body) {
		t.Fatal("the clamped resume delivered a file that does not match the source")
	}
	if asked != "bytes=1000-" {
		t.Fatalf("the resume asked for %q, want bytes=1000- — the bytes on disk were fetched again", asked)
	}
}

// TestRefusesWrongDigest: the transport succeeded, the length is right, and the
// bytes are wrong. Every tool measured in this project's G-track serves that
// file happily. This one must not.
func TestRefusesWrongDigest(t *testing.T) {
	body, _ := payload(t, 16<<10)
	_, otherDigest := payload(t, 16<<10)
	srv := rangeServer(t, body)
	r, store, root := newRunner(t)
	id := submit(t, store, root, otherDigest, int64(len(body)), Source{Scheme: "https", Locator: srv.URL})

	err := r.Run(context.Background(), id)
	if !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("Run = %v, want ErrDigestMismatch", err)
	}
	rec, _ := store.Load(id)
	if _, err := os.Stat(finalOf(t, store, id)); err == nil {
		t.Fatal("a file that failed verification was delivered anyway")
	}
	// The bad prefix must not survive to be resumed onto.
	if _, err := os.Stat(partialOf(t, store, id)); err == nil {
		t.Fatal("the failed partial was kept; the next runner would resume onto known-bad bytes")
	}
	if rec.Error == "" {
		t.Fatal("nothing recorded why the job failed")
	}
}

// TestRestartsWhenServerIgnoresRange: asked for bytes from N, the server sends
// the whole file from zero. Appending that to what is on disk yields a file of
// plausible length and impossible content. curl's -C - will do exactly this.
//
// The answer is not to fail — the response is a complete, valid artifact — but
// to throw the prefix away and take it from byte zero, which is what the
// delivered content proves happened.
func TestRestartsWhenServerIgnoresRange(t *testing.T) {
	body, digest := payload(t, 32<<10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK) // ignores Range entirely
		w.Write(body)
	}))
	t.Cleanup(srv.Close)

	r, store, root := newRunner(t)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "https", Locator: srv.URL})
	os.WriteFile(partialOf(t, store, id), body[:1000], 0o644)
	stageDeadOwner(t, store, id, 1000, 1000)

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got, err := os.ReadFile(finalOf(t, store, id))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(body) {
		t.Fatalf("delivered %d bytes that are not the artifact; the 200 was appended to the prefix", len(got))
	}
}

// TestFallsBackToNextSource: the first source is unreachable, the second is a
// local file. Multi-source is only possible because a job describes an artifact
// and a list of places to get it, rather than describing a URL.
func TestFallsBackToNextSource(t *testing.T) {
	body, digest := payload(t, 8<<10)
	r, store, root := newRunner(t)
	local := filepath.Join(root, "mirror.bin")
	os.WriteFile(local, body, 0o644)

	id := submit(t, store, root, digest, int64(len(body)),
		Source{Scheme: "https", Locator: "http://127.0.0.1:1/nothing-here", Priority: 0},
		Source{Scheme: "file", Locator: local, Priority: 1},
	)
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("Run: %v", err)
	}
	got, _ := os.ReadFile(finalOf(t, store, id))
	if string(got) != string(body) {
		t.Fatal("fallback source did not deliver the artifact")
	}
}

// TestRequiredCapabilityIsHonoured: a job that demands a fetcher which survives
// its own process must not be quietly served by one that does not. Bindings
// differ enormously and pretending otherwise lies to the caller on the tier most
// people actually run.
func TestRequiredCapabilityIsHonoured(t *testing.T) {
	body, digest := payload(t, 4<<10)
	srv := rangeServer(t, body)
	r, store, root := newRunner(t)

	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "https", Locator: srv.URL}},
		Sink:     Sink{Final: filepath.Join(root, "final.bin")},
	}, string(CapSurvivesProcessExit))
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(context.Background(), id); !errors.Is(err, ErrNoFetcher) {
		t.Fatalf("Run = %v, want ErrNoFetcher — the in-process HTTP fetcher does not survive process exit", err)
	}
}

// TestAdoptRescuesOrphans is the reclamation path a service runs on start: find
// the transfers that were in flight when the machine slept or the app closed,
// and finish them.
func TestAdoptRescuesOrphans(t *testing.T) {
	r, store, root := newRunner(t)
	for i := 0; i < 3; i++ {
		body, digest := payload(t, 4<<10)
		src := filepath.Join(root, fmt.Sprintf("src%d.bin", i))
		os.WriteFile(src, body, 0o644)
		id, err := Submit(store, Spec{
			Artifact: Artifact{Digest: digest, Size: int64(len(body))},
			Sources:  []Source{{Scheme: "file", Locator: src}},
			Sink:     Sink{Final: filepath.Join(root, fmt.Sprintf("final%d.bin", i))},
		})
		if err != nil {
			t.Fatal(err)
		}
		// Claimed by someone who then died: manufacture the abandoned state,
		// not a filesystem setup race against a 50ms claim.
		stageAbandonedProgress(t, store, id, "dead-owner", func(*job.Record) error { return nil })
	}

	n, err := r.Adopt(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("adopted %d orphans, want 3", n)
	}
}

// TestProgressIsVisibleToAnotherProcess: a reader holding no lease sees how far
// the transfer got. A callback could not do this — it is bound to the lifetime
// of the process that registered it, and that is the lifetime that fails.
func TestProgressIsVisibleToAnotherProcess(t *testing.T) {
	body, digest := payload(t, 256<<10)
	r, store, root := newRunner(t)
	src := filepath.Join(root, "big.bin")
	os.WriteFile(src, body, 0o644)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "file", Locator: src})

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	observer, err := job.NewFileStore(localRoot(store))
	if err != nil {
		t.Fatal(err)
	}
	rec, err := observer.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := CheckpointOf(rec)
	if err != nil {
		t.Fatal(err)
	}
	if cp.VerifiedPrefix != int64(len(body)) {
		t.Fatalf("observer saw verified_prefix %d, want %d", cp.VerifiedPrefix, len(body))
	}
}
