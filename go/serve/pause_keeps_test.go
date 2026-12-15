package serve

import (
	"bytes"
	"fmt"
	"io/fs"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	download "github.com/openabstractions/abstraction-download/go"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// A background download paused while its source is stalled keeps every
// byte that landed before the pause: its resume asks the origin only for
// the rest.
func TestHTTPExecutionPauseInAStallKeepsWhatLanded(t *testing.T) {
	const rate = 4 << 20
	big, small := testBody(24<<20), testBody(12<<20)
	hold := newLineHold("/big", len(big)/2)
	origin := &line{rate: rate, bodies: map[string][]byte{"/big": big, "/small": small}, hold: hold}
	server := httptest.NewServer(origin)
	defer server.Close()
	defer hold.open()
	lineShareService(t)
	classes := &download.Classes{}
	dir := t.TempDir()
	p, err := acceptanceprovider.OpenWithExecutor(dir, "class-owner", HTTPExecution{NetworkCost: noCostSource, Classes: classes})
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	bg, bgOperation := submitAs(t, p, app, "big", requestOf(t, big, server.URL+"/big"))
	classes.Set(bgOperation, download.ClassBackground)
	execute(t, p)
	waitHeld(t, hold.reached, "the background download at the held offset")
	fg, fgOperation := submitAs(t, p, app, "small", requestOf(t, small, server.URL+"/small"))
	classes.Raise(fgOperation)
	waitHeld(t, hold.dropped, "the background download pausing")
	sent := origin.total("/big")
	asked := origin.asked("/big")
	// What the paused download keeps is its partial file; the transfer has
	// ended when that file stops growing.
	kept := int64(-1)
	waitFor(t, "the paused partial at rest", testWait(t), func() bool {
		n := largestFile(t, dir)
		settled := n == kept
		kept = n
		return settled
	})
	t.Logf("files at the pause: %s", filesOver(dir))
	hold.open()
	waitFor(t, "both downloads", testWait(t), func() bool {
		return stateAs(t, p, app, fg).State.String() == "complete" && stateAs(t, p, app, bg).State.String() == "complete"
	})
	if !bytes.Equal(resultAs(t, p, app, bg), big) {
		t.Fatal("the background result differs from the origin's bytes")
	}
	resumed := origin.resumedFrom("/big", asked)
	if resumed < kept {
		t.Fatalf("the resume asked from byte %d; %d bytes were on disk at the pause (%d sent)", resumed, kept, sent)
	}
	t.Logf("sent %d before the pause, %d on disk, resumed from %d, %d more sent", sent, kept, resumed, origin.total("/big")-sent)
}

// largestFile is the size of the largest file under dir.
func largestFile(t *testing.T, dir string) int64 {
	var n int64
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, ierr := d.Info(); ierr == nil {
				n = max(n, info.Size())
			}
		}
		return nil
	})
	return n
}

// asked counts path's requests.
func (l *line) asked(path string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, r := range l.requests {
		if r.path == path {
			n++
		}
	}
	return n
}

// resumedFrom is the lowest Range start of path's requests after its
// first skip ones.
func (l *line) resumedFrom(path string, skip int) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	from, seen := -1, 0
	for _, r := range l.requests {
		if r.path != path {
			continue
		}
		if seen++; seen > skip && (from < 0 || r.from < from) {
			from = r.from
		}
	}
	return int64(from)
}

// filesOver names the files under dir with their sizes.
func filesOver(dir string) string {
	var b strings.Builder
	filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, ierr := d.Info(); ierr == nil && info.Size() > 1<<20 {
				rel, _ := filepath.Rel(dir, path)
				fmt.Fprintf(&b, "%s=%d ", rel, info.Size())
			}
		}
		return nil
	})
	return b.String()
}
