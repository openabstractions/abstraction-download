package serve

import (
	"testing"

	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
)

// Try again pressed twice, or sent again after a lost reply, continues the
// kept bytes once: one successor per ended download.
func TestReviewTryAgainTwiceStartsOneSuccessor(t *testing.T) {
	body := testBody(8 << 20)
	server := origin(t, &line{rate: 2 << 20, bodies: map[string][]byte{"/model": body}})
	app := appBinding(t, "studio.exe")
	p, _ := waitingService(t, "restart-twice", nil, HTTPExecution{})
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
	first, err := operator.RestartOperation(head)
	if err != nil || first.Outcome != operators.RestartOutcomeRestarted {
		t.Fatalf("first RestartOperation: %+v %v", first, err)
	}
	second, err := operator.RestartOperation(head)
	if err != nil {
		t.Fatal(err)
	}
	if second.Outcome == operators.RestartOutcomeRestarted && second.Operation != first.Operation {
		t.Fatalf("a second Try again started a second download of the same file: %s beside %s", second.Operation, first.Operation)
	}
}
