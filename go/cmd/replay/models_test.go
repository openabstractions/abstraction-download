package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	"github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	"github.com/openabstractions/abstraction-download/go/rec"
)

// Every record extension the download schemas name reaches the --models
// roster, so behaviour-conformance.sh diffs the roster against the contract
// pages that declare them.
func TestModelsNamesEveryDeclaredDownloadExtension(t *testing.T) {
	roster := strings.Split(models(), "\n")
	var declared []string
	for _, list := range [][]string{
		rec.FailureNames,
		request.WaitingExtensions,
		request.ScheduleExtensions,
		request.ProvenanceExtensions,
		operators.RaiseExtensions,
	} {
		declared = append(declared, list...)
	}
	for _, name := range declared {
		if !slices.Contains(roster, name+" never-critical") {
			t.Errorf("--models lacks %q as never-critical; roster:\n%s", name, models())
		}
	}
}
