package download

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	job "github.com/openabstractions/abstraction-job/go"
)

type modelArchiveSpaceRefusal struct {
	stages int
}

func (a *modelArchiveSpaceRefusal) Fill(context.Context, string, int64, string, func(int64, int64)) (int64, bool) {
	return 0, false
}

func (a *modelArchiveSpaceRefusal) Keep(string, string, string) {}

func (a *modelArchiveSpaceRefusal) StageModelKeep(context.Context, string, string, string, int64, []Bound, bool,
	func(string, string) error, func(string, int64) error, func(int64)) error {
	a.stages++
	return Terminal(ErrDiskFloor)
}

func TestModelStageDiskFloorKeepsDownloadRetryable(t *testing.T) {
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
	archive := &modelArchiveSpaceRefusal{}
	runner.Archive = archive
	runner.ClassifyModelMember = func(_ context.Context, operation string, artifact Artifact) (ModelArchiveMember, error) {
		if operation == id && artifact.Digest == digest && artifact.Size == int64(len(content)) {
			return ModelArchivePinned, nil
		}
		return ModelArchiveUnconfirmed, nil
	}
	err = runner.Run(t.Context(), id)
	if archive.stages != 1 || err == nil || Permanent(err) || !strings.Contains(err.Error(), ErrDiskFloor.Error()) {
		t.Fatalf("local staging refusal: %v, %d stage attempts", err, archive.stages)
	}
	record, err := store.Load(id)
	if err != nil || record.State.Terminal() || record.State == job.StateTransferred ||
		record.Progress.Done != int64(len(content)) || record.Lease.Owner != "" {
		t.Fatalf("model work was published, lost or left held: %+v, %v", record, err)
	}
	if got, err := os.ReadFile(partialOf(t, store, id)); err != nil || !bytes.Equal(got, content) {
		t.Fatalf("complete verified partial was lost: %v", err)
	}
	if _, err := os.Lstat(finalOf(t, store, id)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("model became visible before staging: %v", err)
	}
}
