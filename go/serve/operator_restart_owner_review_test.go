package serve

import (
	"context"
	"testing"

	download "github.com/openabstractions/abstraction-download/go"
	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// Try again for an app whose download permission was withdrawn starts
// nothing and says why (DL-O5a).
func TestReviewTryAgainForADeniedAppStartsNothing(t *testing.T) {
	body := testBody(8 << 20)
	server := origin(t, &line{rate: 2 << 20, bodies: map[string][]byte{"/model": body}})
	app := appBinding(t, "studio.exe")
	p, _, root := waitingServiceRoot(t, "restart-denied", nil, HTTPExecution{})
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
	p.SetStanding(func(context.Context, acceptanceprovider.AuthenticatedSubject, string) (string, error) {
		return "denied", nil
	})
	got, err := operator.RestartOperation(head)
	if err != nil {
		t.Fatal(err)
	}
	if got.Outcome != operators.RestartOutcomeNotPermitted && got.Outcome != operators.RestartOutcomeAppRemoved {
		t.Fatalf("Try again for a denied app: %+v", got)
	}
	if got.Operation != "" || got.Reason == "" {
		t.Fatalf("a refused Try again names an operation or no reason: %+v", got)
	}
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	all, err := store.List()
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		if from, ok := download.RestartedFrom(r); ok && from != "" {
			t.Fatalf("a denied app got a successor: %s", r.ID)
		}
	}
}
