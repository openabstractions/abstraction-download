package download

import (
	"slices"
	"testing"

	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
)

// The runner's classes are request.thrift's schedule_classes, in its start
// order [DL-R46] (architect ruling 2026-11-23, vocabulary renames item 5).
func TestClassesAreTheRequestScheduleClasses(t *testing.T) {
	got := []string{string(ClassInteractive), string(ClassNormal), string(ClassBackground)}
	if !slices.Equal(got, request.ScheduleClasses) {
		t.Fatalf("the runner's classes %q are not request.thrift's %q", got, request.ScheduleClasses)
	}
	for i, class := range got {
		if ParseClass(class).rank() != i {
			t.Fatalf("%s starts at rank %d, request.thrift orders it %d", class, ParseClass(class).rank(), i)
		}
	}
}
