package download

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	job "github.com/openabstractions/abstraction-job/go"
)

type modelArchiveSpaceRefusal struct {
	kept   []string
	onKeep func()
}

func (a *modelArchiveSpaceRefusal) Fill(context.Context, string, int64, string, func(int64, int64)) (int64, bool) {
	return 0, false
}

func (a *modelArchiveSpaceRefusal) Keep(string, string, string) { a.kept = append(a.kept, "ordinary") }

func (a *modelArchiveSpaceRefusal) KeepModelMember(_ string, final string, _ string, _ []Bound, _ bool) {
	if a.onKeep != nil {
		a.onKeep()
	}
	a.kept = append(a.kept, final)
}

func (a *modelArchiveSpaceRefusal) HasModelMember(string) bool { return false }

// A finished download renames into place on its volume. The archive
// makes no local stage and copies from the delivered result.
func TestFinishedDownloadRenamesAndArchiveCopiesFromResult(t *testing.T) {
	runner, store, _ := newRunner(t)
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
	var archiveAsked int
	runner.CheckWriteSpace = func(folder string, size int64) error {
		if folder == "archive-stage" {
			archiveAsked++
			return Terminal(ErrDiskFloor)
		}
		return nil
	}
	archive := &modelArchiveSpaceRefusal{}
	runner.Archive = archive
	runner.ClassifyModelMember = func(context.Context, string, Artifact) (ModelArchiveMember, error) {
		return ModelArchivePinned, nil
	}
	var renamed int
	prior := renameFile
	renameFile = func(from, to string) error { renamed++; return prior(from, to) }
	t.Cleanup(func() { renameFile = prior })
	if err := runner.Run(t.Context(), id); err != nil && strings.Contains(err.Error(), ErrDiskFloor.Error()) {
		t.Fatalf("finish waited for space: %v", err)
	}
	record, err := store.Load(id)
	if err != nil || record.State != job.StateTransferred && !record.State.Terminal() {
		t.Fatalf("download did not finish: %+v, %v", record, err)
	}
	final := finalOf(t, store, id)
	if got, err := os.ReadFile(final); err != nil || !bytes.Equal(got, content) {
		t.Fatalf("result missing: %v", err)
	}
	if renamed != 1 {
		t.Fatalf("delivery renamed %d times, want 1", renamed)
	}
	if archiveAsked != 0 || len(archive.kept) != 1 || archive.kept[0] != final {
		t.Fatalf("archive copy from the result: kept %v", archive.kept)
	}
}

// A runtime stopped after delivery and before the archive record queues the
// member's copy at its next start.
func TestStartQueuesDeliveredMemberMissingFromTheArchive(t *testing.T) {
	runner, store, _ := newRunner(t)
	content, digest := payload(t, 4096)
	server := rangeServer(t, content)
	id := job.NewID()
	if _, err := submitAs(store, id, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(content))},
		Sources:  []Source{{Scheme: "https", Locator: server.URL}},
		Sink:     Sink{Partial: "work/" + id, Final: "results/" + id},
	}); err != nil {
		t.Fatal(err)
	}
	if err := runner.Run(t.Context(), id); err != nil {
		t.Fatal(err)
	}
	archive := &modelArchiveSpaceRefusal{}
	runner.Archive = archive
	runner.ClassifyModelMember = func(context.Context, string, Artifact) (ModelArchiveMember, error) {
		return ModelArchiveAcceptedOffer, nil
	}
	if n := runner.RecoverModelKeeps(t.Context()); n != 1 {
		t.Fatalf("start queued %d members, want 1", n)
	}
	if final := finalOf(t, store, id); len(archive.kept) != 1 || archive.kept[0] != final {
		t.Fatalf("start did not queue the delivered member: kept %v", archive.kept)
	}
}

// A member delivered from another job's proven local copy is still checked
// against the model lists, and its archive record is queued before the job
// reads as delivered.
func TestReusedMemberIsKeptBeforeTheJobReadsDelivered(t *testing.T) {
	root := placementRoot(t)
	store, err := job.NewFileStore(filepath.Join(root, "store"))
	if err != nil {
		t.Fatal(err)
	}
	runner := NewRunner(store, "test-runner")
	body, digest := payload(t, 4096)
	src := filepath.Join(root, "src.bin")
	if err := os.WriteFile(src, body, 0o644); err != nil {
		t.Fatal(err)
	}
	first, err := Submit(store, Spec{Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources: []Source{{Scheme: "file", Locator: src}}, Sink: Sink{Final: "out/first.bin"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.Run(t.Context(), first); err != nil {
		t.Fatal(err)
	}
	second, err := Submit(store, Spec{Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources: []Source{{Scheme: "https", Locator: "https://example.invalid/second.bin"}}, Sink: Sink{Final: "out/second.bin"}})
	if err != nil {
		t.Fatal(err)
	}
	archive := &modelArchiveSpaceRefusal{}
	runner.Archive = archive
	var stateAtKeep job.State
	archive.onKeep = func() {
		if rec, err := store.Load(second); err == nil {
			stateAtKeep = rec.State
		}
	}
	runner.ClassifyModelMember = func(context.Context, string, Artifact) (ModelArchiveMember, error) {
		return ModelArchiveAcceptedOffer, nil
	}
	if err := runner.Run(t.Context(), second); err != nil {
		t.Fatal(err)
	}
	if final := finalOf(t, store, second); len(archive.kept) != 1 || archive.kept[0] != final {
		t.Fatalf("reused member not kept: %v", archive.kept)
	}
	if stateAtKeep == job.StateTransferred {
		t.Fatal("the job read as delivered before its archive record was queued")
	}
}
