package serve

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	download "github.com/openabstractions/abstraction-download/go"
	archive "github.com/openabstractions/abstraction-download/go/archive"
	job "github.com/openabstractions/abstraction-job/go"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// roomyVolume answers every archive space probe with room to spare, so the
// test runs on a disk below the archive's free-space reserve.
func roomyVolume(string) (free, total int64, err error) { return 1 << 40, 1 << 41, nil }

// modelExecution is the runtime's composition for a person's chosen model
// download: the archive service, a confirmed model member and the Proven hook
// that wakes the chosen writer (serve/offer_chosen_keep.go).
func modelExecution() HTTPExecution {
	return HTTPExecution{
		Archive: archive.Service{},
		ClassifyModelMember: func(context.Context, string, download.Artifact) (download.ModelArchiveMember, error) {
			return download.ModelArchiveAcceptedOffer, nil
		},
		Proven: func(download.ProvenDelivery) { archive.ResumeWrites() },
	}
}

// TestHTTPExecutionArchiveCrashChild is the model download service a parent
// kills mid-transfer.
func TestHTTPExecutionArchiveCrashChild(t *testing.T) {
	root := os.Getenv("OA_SERVE_ARCHIVE_CRASH_ROOT")
	if root == "" {
		return
	}
	archive.UseState(os.Getenv("OA_SERVE_ARCHIVE_CRASH_STATE"))
	defer archive.UseVolumeSpace(roomyVolume)()
	defer archive.BindModelWrites()()
	configureRunner = fastRunner
	p, err := acceptanceprovider.OpenWithExecutor(root, "crash-owner", modelExecution())
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Execute(context.Background())
	t.Fatal("execution returned before the parent killed this process")
}

// o-7: a model download whose service is killed mid-transfer, with a NAS
// archive set, resumes on restart from its verified prefix. Leftovers of
// earlier crashes, a stray local archive stage and a differing partial copy on
// the NAS, are repaired. The NAS ends with exactly the verified bytes under
// their content name and no partial, and the local stage is released.
func TestModelDownloadCrashResumesAndKeepsTheArchiveExact(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns and kills a service process")
	}
	const size, hold = 1 << 20, 256 << 10
	body := testBody(size)
	sum := sha256.Sum256(body)
	sha := hex.EncodeToString(sum[:])
	source := &rangeSource{body: body, hold: hold, release: make(chan struct{})}
	server := httptest.NewServer(source)
	t.Cleanup(server.Close)

	state := filepath.Join(t.TempDir(), "state")
	archive.UseState(state)
	t.Cleanup(func() { archive.UseState("") })
	t.Cleanup(archive.UseVolumeSpace(roomyVolume))
	folder := filepath.Join(t.TempDir(), "nas", "archive")
	if err := os.MkdirAll(folder, 0o700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), testWait(t))
	defer cancel()
	if err := archive.SetFolder(ctx, folder); err != nil {
		t.Fatal(err)
	}

	root := t.TempDir()
	p, err := acceptanceprovider.OpenWithExecutor(root, "crash-owner", modelExecution())
	if err != nil {
		t.Fatal(err)
	}
	id, operation := submitDownload(t, p, "model-crash", 0, body, true, server.URL+"/model.gguf")
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	changes := store.WatchChanges()
	defer changes.Close()

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.CommandContext(ctx, exe, "-test.run=^TestHTTPExecutionArchiveCrashChild$")
	child.Env = append(os.Environ(), "OA_SERVE_ARCHIVE_CRASH_ROOT="+root, "OA_SERVE_ARCHIVE_CRASH_STATE="+state)
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan struct{})
	go func() {
		child.Wait()
		close(exited)
	}()
	t.Cleanup(func() {
		cancel()
		<-exited
	})
	waitForCrashRecord(t, ctx, store, changes, operation, "the child's durable checkpoint", exited, func(record *job.Record) bool {
		checkpoint, err := download.CheckpointOf(record)
		if err != nil {
			t.Fatal(err)
		}
		return checkpoint.VerifiedPrefix == hold && record.Lease.Owner != ""
	})
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	<-exited
	close(source.release)

	// Earlier crashes: one inside local archive staging, one inside the NAS copy.
	queue := filepath.Join(state, "downloads", "archive-out")
	stray := filepath.Join(queue, ".model-stage-crashed")
	if err := os.MkdirAll(stray, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stray, "verified"), body[:hold], 0o600); err != nil {
		t.Fatal(err)
	}
	entry := filepath.Join(folder, "sha256", sha)
	if err := os.MkdirAll(filepath.Dir(entry), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(entry+".partial", bytes.Repeat([]byte{0xAA}, hold), 0o600); err != nil {
		t.Fatal(err)
	}

	stop := archive.BindModelWrites()
	t.Cleanup(stop)
	configureRunner = fastRunner
	t.Cleanup(func() { configureRunner = func(*download.Runner) {} })
	archive.ResumeStagedModels(ctx)
	if _, err := os.Stat(stray); !os.IsNotExist(err) {
		t.Fatalf("restart left the crashed archive stage: %v", err)
	}
	recovered, err := acceptanceprovider.OpenWithExecutor(root, "crash-owner", modelExecution())
	if err != nil {
		t.Fatal(err)
	}
	execute(t, recovered)

	waitForCrashRecord(t, ctx, store, changes, operation, "the restarted service's terminal record", nil, func(record *job.Record) bool {
		return record.State.Terminal()
	})
	if s := observe(t, recovered, id); s.State.String() != "complete" {
		t.Fatalf("operation ended %s: %+v", s.State, s.Failure)
	}
	if got := readAll(t, recovered, id); !bytes.Equal(got, body) {
		t.Fatalf("result differs: %d bytes", len(got))
	}
	if log := source.log(); len(log) < 2 || log[1] != "bytes=262144-" {
		t.Fatalf("the restart did not resume from the verified prefix: %q", log)
	}
	waitFor(t, "the exact archive entry and released stage", testWait(t), func() bool {
		kept, err := os.ReadFile(entry)
		if err != nil || !bytes.Equal(kept, body) {
			return false
		}
		if _, err := os.Stat(entry + ".partial"); !os.IsNotExist(err) {
			return false
		}
		names, _ := os.ReadDir(queue)
		for _, name := range names {
			if strings.HasPrefix(name.Name(), ".model-stage-") || strings.HasSuffix(name.Name(), ".chosen-data") {
				return false
			}
		}
		return true
	})
}
