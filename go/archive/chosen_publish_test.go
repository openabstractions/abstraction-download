package archive

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

// Ruling AN's proof: KeepChosen publishes through keepQueued's writer and
// writeEntryBounded's publication against one shared archive folder.

var errFixtureCut = errors.New("fixture interrupted the copy")

type cutReader struct {
	r    io.Reader
	left int64
}

func (c *cutReader) Read(p []byte) (int, error) {
	if c.left <= 0 {
		return 0, errFixtureCut
	}
	if int64(len(p)) > c.left {
		p = p[:c.left]
	}
	n, err := c.r.Read(p)
	c.left -= int64(n)
	return n, err
}

type countReader struct {
	r io.Reader
	n *int64
}

func (c countReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	*c.n += int64(n)
	return n, err
}

func useRename(t *testing.T, rename func(string, string) error) {
	t.Helper()
	saved := renameEntry
	renameEntry = rename
	t.Cleanup(func() { renameEntry = saved })
}

func TestKeepChosenRestartMidCopyResumesItsPartial(t *testing.T) {
	folder := fixture(t)
	data := bytes.Repeat([]byte("resumable chosen copy "), 8<<10)
	w := wantOf(data)
	source := chosenSource(t, data)
	cut := int64(len(data) / 3)
	saved := writeBackSource
	t.Cleanup(func() { writeBackSource = saved })
	writeBackSource = func(r io.Reader) io.Reader { return &cutReader{r: r, left: cut} }
	got, err := KeepChosen(source, w.SHA256, []provenance.Bound{})
	if err != nil || got.State != "waiting" || got.Total != w.Bytes {
		t.Fatalf("interrupted copy = %+v, %v", got, err)
	}
	entry := mustEntry(t, folder, w.SHA256)
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("interrupted copy published an entry: %v", err)
	}
	partialInfo, err := os.Stat(entry + ".partial")
	if err != nil || partialInfo.Size() != cut {
		t.Fatalf("interrupted copy left %v: %v", partialInfo, err)
	}
	// Windows reads a file's identity lazily by path; read it now.
	os.SameFile(partialInfo, partialInfo)

	// A restart keeps only the durable queue and the archive's partial.
	chosenResults.Clear()
	forgetRun()
	var copied int64
	writeBackSource = func(r io.Reader) io.Reader { return countReader{r: r, n: &copied} }
	volumeSpace = func(string) (int64, int64, error) { return 100 + w.Bytes - cut, 1000, nil }
	want := ChosenState{State: "in_archive", Done: w.Bytes, Total: w.Bytes}
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != want {
		t.Fatalf("resumed copy = %+v, %v", got, err)
	}
	if copied != w.Bytes-cut {
		t.Fatalf("restart copied %d bytes, want the %d-byte remainder", copied, w.Bytes-cut)
	}
	final, err := os.Stat(entry)
	if err != nil || !os.SameFile(partialInfo, final) {
		t.Fatalf("restart did not continue the partial: %v", err)
	}
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("resumed entry differs: %v", err)
	}
}

// Two writers of one SHA-256 share the partial and the content name. The
// later sidecar decides the entry's provenance; the chosen writer's rename
// fails, reports no in_archive, and the queue's retry reads the entry back.
func TestKeepChosenTwoWritersOfOneDigest(t *testing.T) {
	bound := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "fixture"}}
	open := []provenance.Bound{}
	for _, tc := range []struct {
		name          string
		chosen, other []provenance.Bound
	}{
		{"open writer wins the sidecar", bound, open},
		{"bounded writer wins the sidecar", open, bound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folder := fixture(t)
			if err := SetKeep(context.Background(), true); err != nil {
				t.Fatal(err)
			}
			data := bytes.Repeat([]byte("two writers, one name "), 1<<10)
			w := wantOf(data)
			source := chosenSource(t, data)
			otherSource := chosenSource(t, data)
			raced := false
			var otherErr error
			useRename(t, func(from, to string) error {
				if !raced {
					raced = true
					// Another host's write-back reaches the same name after
					// this writer's sidecar step and before its rename.
					otherErr = writeEntryBounded(otherSource, folder, w.SHA256, w.Bytes, "", tc.other, true)
				}
				return os.Rename(from, to)
			})
			got, err := KeepChosen(source, w.SHA256, tc.chosen)
			if err != nil || got.State == "in_archive" {
				t.Fatalf("chosen writer after a failed rename = %+v, %v", got, err)
			}
			if !raced || otherErr != nil {
				t.Fatalf("the other writer did not publish: %v", otherErr)
			}
			bounds, present, err := readSidecar(context.Background(), folder, w.SHA256)
			if err != nil || present != (len(tc.other) > 0) || present && !slices.Equal(bounds, tc.other) {
				t.Fatalf("entry provenance = %v (present %v), %v; want the later writer's %v", bounds, present, err, tc.other)
			}
			if got, err := os.ReadFile(mustEntry(t, folder, w.SHA256)); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("entry bytes differ: %v", err)
			}
			want := ChosenState{State: "in_archive", Done: w.Bytes, Total: w.Bytes}
			if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != want {
				t.Fatalf("chosen retry = %+v, %v", got, err)
			}
			queue, _ := queueDir()
			if _, err := readChosen(queue, w.SHA256); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("settled copy still queued: %v", err)
			}
		})
	}
}

func TestKeepChosenFailedRenameReportsNoArchiveCopy(t *testing.T) {
	folder := fixture(t)
	data := []byte("a rename the share refuses")
	w := wantOf(data)
	source := chosenSource(t, data)
	bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "fixture"}}
	refused := errors.New("fixture refused the rename")
	useRename(t, func(string, string) error { return refused })
	if got, err := KeepChosen(source, w.SHA256, bounds); err != nil || got.State != "waiting" {
		t.Fatalf("failed rename = %+v, %v", got, err)
	}
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got.State != "waiting" {
		t.Fatalf("state read after a failed rename = %+v, %v", got, err)
	}
	entry := mustEntry(t, folder, w.SHA256)
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed rename left an entry: %v", err)
	}
	queue, _ := queueDir()
	if _, err := readChosen(queue, w.SHA256); err != nil {
		t.Fatalf("failed rename dropped the queued choice: %v", err)
	}
	useRename(t, os.Rename)
	want := ChosenState{State: "in_archive", Done: w.Bytes, Total: w.Bytes}
	// A write-back already running holds the queue and takes this choice too:
	// an earlier test's late folder answer resumes one, and a busy machine
	// answers late. The state read says waiting until it ends; ask again.
	got, err := KeepChosen("", w.SHA256, nil)
	for err == nil && got.State == "waiting" && t.Context().Err() == nil {
		time.Sleep(10 * time.Millisecond)
		got, err = KeepChosen("", w.SHA256, nil)
	}
	if err != nil || got != want {
		t.Fatalf("retry after the rename recovers = %+v, %v", got, err)
	}
}

func TestKeepChosenInArchiveOnlyAfterReadback(t *testing.T) {
	for _, tc := range []struct {
		name    string
		corrupt bool
	}{{"verified", false}, {"changed after rename", true}} {
		t.Run(tc.name, func(t *testing.T) {
			folder := fixture(t)
			data := []byte("published bytes are read back before in_archive")
			w := wantOf(data)
			source := chosenSource(t, data)
			entry := mustEntry(t, folder, w.SHA256)
			var events []string
			useRename(t, func(from, to string) error {
				if err := os.Rename(from, to); err != nil {
					return err
				}
				events = append(events, "renamed")
				if tc.corrupt {
					if err := os.WriteFile(entry, sameSizeWrong(data, 0), 0o600); err != nil {
						t.Fatal(err)
					}
				}
				got, err := KeepChosen("", w.SHA256, nil)
				if err != nil || got.State == "in_archive" {
					t.Fatalf("state between rename and readback = %+v, %v", got, err)
				}
				return nil
			})
			oldReader := archiveMemberHashReader
			t.Cleanup(func() { archiveMemberHashReader = oldReader })
			archiveMemberHashReader = func(r io.Reader) io.Reader {
				events = append(events, "read back")
				return r
			}
			got, err := KeepChosen(source, w.SHA256, []provenance.Bound{})
			if !slices.Equal(events, []string{"renamed", "read back"}) {
				t.Fatalf("publication order = %v", events)
			}
			if tc.corrupt {
				if !errors.Is(err, errChosenEntry) || got.State == "in_archive" {
					t.Fatalf("changed entry = %+v, %v", got, err)
				}
				return
			}
			if want := (ChosenState{State: "in_archive", Done: w.Bytes, Total: w.Bytes}); err != nil || got != want {
				t.Fatalf("verified entry = %+v, %v", got, err)
			}
		})
	}
}
