package archive

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

func TestWriteBackRetainsQueueWhenFolderSettingCannotBeRead(t *testing.T) {
	for _, phase := range []string{"before queue", "before retirement", "held retirement", "before publication"} {
		t.Run(phase, func(t *testing.T) {
			folder := filepath.Join(fixture(t), "target")
			if err := SetFolder(t.Context(), folder); err != nil {
				t.Fatal(err)
			}
			body := []byte("a verified fixture download whose partial can be resumed")
			want := wantOf(body)
			KeepFor(putNamed(t, t.TempDir(), "download.bin", body), want.SHA256, "fixture")
			queue, err := queueDir()
			if err != nil {
				t.Fatal(err)
			}
			if phase == "before queue" {
				// A refused pass must not even refresh a missing queue age stamp.
				if err := os.Remove(filepath.Join(queue, want.SHA256+".at")); err != nil {
					t.Fatal(err)
				}
			}
			queued := queueFiles(t, queue)
			if queued[want.SHA256+".source"] == nil || queued[want.SHA256+queueBoundSuffix] == nil {
				t.Fatal("fixture did not queue the verified download and provenance")
			}
			partialBytes := body[:12]
			if phase == "before publication" {
				partialBytes = body // the writer finishes the copy before it checks again
			}
			partial := putNamed(t, folder, "sha256/"+want.SHA256+".partial", body[:12])
			entry := mustEntry(t, folder, want.SHA256)
			bad, err := badPath(folder, want.SHA256)
			if err != nil {
				t.Fatal(err)
			}
			var original []byte
			if phase == "before retirement" || phase == "held retirement" {
				original = []byte("previous partial member")
				putEntry(t, folder, want.SHA256, original)
			}

			var unreadable atomic.Bool
			var retiring atomic.Bool
			var retirementReads atomic.Int32
			UseFolderSetting(func() (string, bool) {
				if unreadable.Load() || retiring.Load() && retirementReads.Add(1) > 1 {
					return "", false
				}
				return folder, true
			})
			originalQuarantine, originalRename, originalLog := beforeQuarantine, beforeRename, logf
			t.Cleanup(func() {
				UseFolderSetting(nil)
				beforeQuarantine, beforeRename, logf = originalQuarantine, originalRename, originalLog
			})
			stopReading := func() {
				// The state file and the last readable Config value differ.
				if err := changeSetting(t.Context(), func(s *setting) {
					s.Folder = filepath.Join(folder, "old-state-folder")
				}); err != nil {
					t.Fatal(err)
				}
				unreadable.Store(true)
			}
			switch phase {
			case "before queue":
				stopReading()
			case "before retirement":
				beforeQuarantine = stopReading
			case "held retirement":
				beforeQuarantine = func() { retiring.Store(true) }
			case "before publication":
				beforeRename = stopReading
			}

			var notices []string
			logf = func(format string, args ...any) {
				notices = append(notices, fmt.Sprintf(format, args...))
			}
			ResumeWrites()
			if !reflect.DeepEqual(queueFiles(t, queue), queued) {
				t.Fatal("an unreadable setting changed queued work")
			}
			if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, partialBytes) {
				t.Fatalf("the partial was changed or lost: %v", err)
			}
			if got, err := os.ReadFile(entry); original != nil && (err != nil || !bytes.Equal(got, original)) ||
				original == nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("the archive entry was moved or published: %v", err)
			}
			if _, err := os.Lstat(bad); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("an unreadable setting permitted a move to the bad folder: %v", err)
			}
			if len(notices) != 1 || !strings.Contains(notices[0], "folder setting could not be read") {
				t.Fatalf("wanted one unreadable-setting diagnostic, got %q", notices)
			}

			unreadable.Store(false)
			retiring.Store(false)
			beforeQuarantine, beforeRename = originalQuarantine, originalRename
			ResumeWrites()
			if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, body) {
				t.Fatalf("the readable setting did not resume the verified copy: %v", err)
			}
			if len(queueFiles(t, queue)) != 0 {
				t.Fatal("the completed copy left queue files")
			}
		})
	}
}

func TestWriteBackStillClearsQueueAfterConfirmedSettingChange(t *testing.T) {
	for _, change := range []string{"changed folder", "cleared folder", "keep off"} {
		t.Run(change, func(t *testing.T) {
			folder := filepath.Join(fixture(t), "target")
			if err := SetFolder(t.Context(), folder); err != nil {
				t.Fatal(err)
			}
			body := []byte("a queued fixture download")
			want := wantOf(body)
			Keep(putNamed(t, t.TempDir(), "download.bin", body), want.SHA256)
			queue, err := queueDir()
			if err != nil || len(queueFiles(t, queue)) == 0 {
				t.Fatalf("fixture did not queue its download: %v", err)
			}
			partial := putNamed(t, folder, "sha256/"+want.SHA256+".partial", body[:4])
			current := folder
			other := t.TempDir()
			UseFolderSetting(func() (string, bool) { return current, true })
			originalRename := beforeRename
			t.Cleanup(func() {
				UseFolderSetting(nil)
				beforeRename = originalRename
			})
			beforeRename = func() {
				switch change {
				case "changed folder":
					current = other
				case "cleared folder":
					current = ""
				case "keep off":
					if err := SetKeep(t.Context(), false); err != nil {
						t.Fatal(err)
					}
				}
			}
			ResumeWrites()
			if len(queueFiles(t, queue)) != 0 {
				t.Fatal("the confirmed setting change left queued work")
			}
			for _, name := range []string{partial, mustEntry(t, folder, want.SHA256)} {
				if _, err := os.Lstat(name); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("the stopped write-back left or published a file: %v", err)
				}
			}
		})
	}
}

func TestArchiveFolderProjectionUsesOneSettingRead(t *testing.T) {
	folder := filepath.Join(fixture(t), "config-folder")
	var reads int
	UseFolderSetting(func() (string, bool) {
		reads++
		return folder, reads == 1
	})
	t.Cleanup(func() { UseFolderSetting(nil) })

	if got, known := currentFolder(); !known || got != folder || reads != 1 {
		t.Fatalf("the known sample triggered another folder read: got=%q known=%t reads=%d", got, known, reads)
	}
	if got := readSetting().Folder; got != folder {
		t.Fatalf("the known sample was not projected: %q", got)
	}
	if got := Folder(); got != folder || reads != 2 {
		t.Fatalf("the ordinary read lost its state-file fallback: got=%q reads=%d", got, reads)
	}
}

func TestArchiveClearUsesTheAuthoritativeFolderSetting(t *testing.T) {
	for _, test := range []struct {
		name       string
		configured bool
		known      bool
		keepFolder bool
		clears     bool
	}{
		{name: "unknown callback", configured: true},
		{name: "configured folder still on", configured: true, known: true, keepFolder: true},
		{name: "Panel clear", configured: true, known: true, clears: true},
		{name: "state file only", clears: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			folder := filepath.Join(fixture(t), "target")
			if err := SetFolder(t.Context(), folder); err != nil {
				t.Fatal(err)
			}
			body := []byte("a queued fixture download left for the next pass")
			want := wantOf(body)
			Keep(putNamed(t, t.TempDir(), "download.bin", body), want.SHA256)
			queue, err := queueDir()
			if err != nil {
				t.Fatal(err)
			}
			queued := queueFiles(t, queue)
			if len(queued) == 0 {
				t.Fatal("fixture did not queue its download")
			}

			var reads int
			if test.configured {
				configured := ""
				if test.keepFolder {
					configured = folder
				}
				UseFolderSetting(func() (string, bool) { reads++; return configured, test.known })
				t.Cleanup(func() { UseFolderSetting(nil) })
			}

			if err := SetFolder(t.Context(), ""); err != nil {
				t.Fatal(err)
			}
			if test.configured && reads != 1 {
				t.Fatalf("the clear checked the authoritative setting %d times", reads)
			}
			after := queueFiles(t, queue)
			if test.clears && len(after) != 0 || !test.clears && !reflect.DeepEqual(after, queued) {
				t.Fatalf("the clear did not respect the authoritative folder setting: files=%d", len(after))
			}
		})
	}
}

func TestArchiveKeepOffClearsQueueDuringFolderReadFailure(t *testing.T) {
	folder := filepath.Join(fixture(t), "target")
	if err := SetFolder(t.Context(), folder); err != nil {
		t.Fatal(err)
	}
	body := []byte("a queued fixture download before Keep is turned off")
	want := wantOf(body)
	Keep(putNamed(t, t.TempDir(), "download.bin", body), want.SHA256)
	queue, err := queueDir()
	if err != nil || len(queueFiles(t, queue)) == 0 {
		t.Fatalf("fixture did not queue its download: %v", err)
	}
	var reads int
	UseFolderSetting(func() (string, bool) { reads++; return "", false })
	t.Cleanup(func() { UseFolderSetting(nil) })

	if err := SetKeep(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	if reads != 0 || len(queueFiles(t, queue)) != 0 || KeepCopies() {
		t.Fatalf("the confirmed Keep change relied on the callback, left the queue or did not save: reads=%d", reads)
	}
}

func TestArchiveEnqueueDuringFolderReadFailureUsesReadableFolderOnRetry(t *testing.T) {
	oldFolder := filepath.Join(fixture(t), "target")
	if err := SetFolder(t.Context(), oldFolder); err != nil {
		t.Fatal(err)
	}
	oldBody, newBody := []byte("first verified fixture download"), []byte("second verified fixture download")
	oldWant, newWant := wantOf(oldBody), wantOf(newBody)
	oldSource := putNamed(t, t.TempDir(), "old.bin", oldBody)
	oldBound := provenance.Bound{Kind: provenance.KindCredential, Host: "https://first.example", Credential: "first"}
	KeepBoundedFor(oldSource, oldWant.SHA256, "first fixture", []provenance.Bound{oldBound})
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	queued := queueFiles(t, queue)
	if string(queued[oldWant.SHA256+".source"]) != oldSource ||
		string(queued[oldWant.SHA256+".app"]) != "first fixture" ||
		!bytes.Equal(queued[oldWant.SHA256+queueBoundSuffix], provenance.Marshal([]provenance.Bound{oldBound})) ||
		len(queued[oldWant.SHA256+".at"]) == 0 {
		t.Fatal("fixture did not queue the first download with its original metadata")
	}
	oldPartial := putNamed(t, oldFolder, "sha256/"+oldWant.SHA256+".partial", oldBody[:8])
	newFolder := t.TempDir()
	readable := false
	UseFolderSetting(func() (string, bool) { return newFolder, readable })
	t.Cleanup(func() { UseFolderSetting(nil) })

	duplicateSource := putNamed(t, t.TempDir(), "duplicate.bin", oldBody)
	duplicateBound := provenance.Bound{Kind: provenance.KindCredential, Host: "https://duplicate.example", Credential: "duplicate"}
	KeepBoundedFor(duplicateSource, oldWant.SHA256, "duplicate fixture", []provenance.Bound{duplicateBound})
	if after := queueFiles(t, queue); !reflect.DeepEqual(after, queued) {
		t.Fatal("duplicate verified enqueue during an outage changed the earlier queue entry")
	}

	newSource := putNamed(t, t.TempDir(), "new.bin", newBody)
	KeepFor(newSource, newWant.SHA256, "second fixture")
	after := queueFiles(t, queue)
	if string(after[newWant.SHA256+".source"]) != newSource || after[newWant.SHA256+queueBoundSuffix] == nil {
		t.Fatal("the verified second download was not queued")
	}
	for name, content := range queued {
		if !bytes.Equal(after[name], content) {
			t.Fatalf("enqueue changed the first queued download: %s", name)
		}
	}
	if got := readSetting().Folder; got != oldFolder {
		t.Fatalf("enqueue changed the stored folder: %q", got)
	}
	for _, folder := range []string{oldFolder, newFolder} {
		for _, want := range []Want{oldWant, newWant} {
			if _, err := os.Lstat(mustEntry(t, folder, want.SHA256)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("an unreadable setting let write-back publish: %v", err)
			}
		}
	}

	readable = true
	ResumeWrites()
	for _, item := range []struct {
		want Want
		body []byte
	}{{oldWant, oldBody}, {newWant, newBody}} {
		if got, err := os.ReadFile(mustEntry(t, newFolder, item.want.SHA256)); err != nil || !bytes.Equal(got, item.body) {
			t.Fatalf("the newly readable folder did not receive the verified bytes: %v", err)
		}
	}
	oldEntry := mustEntry(t, newFolder, oldWant.SHA256)
	if got, err := os.ReadFile(oldEntry + sidecarSuffix); err != nil ||
		!bytes.Equal(got, provenance.Marshal([]provenance.Bound{oldBound})) {
		t.Fatalf("retry did not publish the first download with its original provenance: %v", err)
	}
	if got, err := os.ReadFile(oldPartial); err != nil || !bytes.Equal(got, oldBody[:8]) {
		t.Fatalf("retry changed the partial in the old folder: %v", err)
	}
	if got := readSetting().Folder; got != newFolder || len(queueFiles(t, queue)) != 0 {
		t.Fatalf("retry did not record the current folder and complete the queue: folder=%q", got)
	}
}

func queueFiles(t *testing.T, queue string) map[string][]byte {
	t.Helper()
	entries, err := os.ReadDir(queue)
	if err != nil {
		t.Fatal(err)
	}
	files := make(map[string][]byte, len(entries))
	for _, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(queue, entry.Name()))
		if err != nil {
			t.Fatal(err)
		}
		files[entry.Name()] = raw
	}
	return files
}
