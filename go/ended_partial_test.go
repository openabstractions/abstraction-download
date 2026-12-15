package download

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

func TestANewJobContinuesAnEndedJobsProvenBytes(t *testing.T) {
	for _, state := range []job.State{job.StateCancelled, job.StateFailed} {
		t.Run(string(state), func(t *testing.T) {
			body, digest := payload(t, 64<<10)
			const have = int64(12 << 10)
			srv, ranges := recordingServer(t, body)
			r, store, root := newRunner(t)
			firstID := job.NewID()
			spec := Spec{
				Artifact: Artifact{Digest: digest, Size: int64(len(body))},
				Sources:  []Source{{Scheme: "https", Locator: srv.URL}},
				Sink:     Sink{Partial: "work/" + firstID, Final: "results/" + firstID},
			}
			if _, err := submitAs(store, firstID, spec); err != nil {
				t.Fatal(err)
			}
			partial := filepath.Join(root, "work", firstID)
			if err := os.MkdirAll(filepath.Dir(partial), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(partial, body[:have], 0o644); err != nil {
				t.Fatal(err)
			}
			stageDeadOwner(t, store, firstID, have, have)
			held, err := store.Claim(firstID, "finisher", time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Update(firstID, held.Lease.Epoch, func(rec *job.Record) error {
				rec.State = state
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			secondID := job.NewID()
			spec.Sink = Sink{Partial: "work/" + secondID, Final: "results/" + secondID}
			if _, err := submitAs(store, secondID, spec); err != nil {
				t.Fatal(err)
			}
			if err := r.Run(context.Background(), secondID); err != nil {
				t.Fatal(err)
			}
			got := ranges()
			if len(got) == 0 || got[len(got)-1] != "bytes=12288-" {
				t.Fatalf("ranges = %q", got)
			}
			delivered, err := os.ReadFile(filepath.Join(root, "results", secondID))
			if err != nil || string(delivered) != string(body) {
				t.Fatalf("delivered %d bytes, err %v", len(delivered), err)
			}
		})
	}
}
