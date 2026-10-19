package serve

import (
	"context"
	"testing"

	download "github.com/openabstractions/abstraction-download/go"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// The download executions declare the download kind pausable where their
// runner honours pause (abstraction-job JOB-A21, JOB-I10): native transfers
// always, and delegated work only when every delegate can suspend.
func TestDownloadExecutionsDeclarePause(t *testing.T) {
	for _, c := range []struct {
		name string
		e    acceptanceprovider.Executor
		want bool
	}{
		{"native", HTTPExecution{}, true},
		{"legacy sink", LegacySinkExecution{}, true},
		{"suspendable delegate", DelegatedExecution{Delegators: []download.Delegator{&suspendingDelegate{ledgerDelegate{system: "pausing"}}}}, true},
		{"unsuspendable delegate", DelegatedExecution{Delegators: []download.Delegator{&suspendingDelegate{ledgerDelegate{system: "pausing"}}, &ledgerDelegate{system: "ledger"}}}, false},
	} {
		h, ok := c.e.(acceptanceprovider.PauseHonourer)
		if !ok || h.HonoursPause(download.Kind) != c.want {
			t.Errorf("%s declares pause on downloads %v, want %v", c.name, ok && h.HonoursPause(download.Kind), c.want)
		}
		if ok && h.HonoursPause("inference") {
			t.Errorf("%s declares pause on another kind", c.name)
		}
	}
}

// suspendingDelegate is a delegate that can suspend and resume a transfer.
type suspendingDelegate struct{ ledgerDelegate }

func (*suspendingDelegate) Suspend(context.Context, string) error { return nil }
func (*suspendingDelegate) Resume(context.Context, string) error  { return nil }
