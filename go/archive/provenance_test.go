package archive

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

// The write-back puts an entry's provenance beside it before the entry, and
// a fill takes the entry only for a download whose check accepts those
// bounds. A refused download sees the entry as absent: nothing is copied or
// counted. An entry without a sidecar is open, and one whose sidecar cannot
// be read is taken by nobody (DL-R54).
func TestEntriesCarryTheirProvenance(t *testing.T) {
	folder := fixture(t)
	body := bytes.Repeat([]byte("credentialed model bytes "), 4096)
	w := wantOf(body)
	src := filepath.Join(t.TempDir(), "downloaded.bin")
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	hf := provenance.Bound{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "hf"}
	KeepBoundedFor(src, w.SHA256, "package:a", []provenance.Bound{hf})
	entry := mustEntry(t, folder, w.SHA256)
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("entry not written: %v", err)
	}
	raw, err := os.ReadFile(entry + sidecarSuffix)
	if err != nil {
		t.Fatal(err)
	}
	if bounds, err := provenance.Parse(raw); err != nil || len(bounds) != 1 || bounds[0] != hf {
		t.Fatalf("sidecar %s: %v", raw, err)
	}
	if bytes.Contains(raw, []byte("/private")) || bytes.Contains(raw, []byte("Bearer")) {
		t.Fatalf("the sidecar holds a locator or a secret: %s", raw)
	}
	queue, _ := queueDir()
	if _, err := os.Stat(filepath.Join(queue, w.SHA256+queueBoundSuffix)); !os.IsNotExist(err) {
		t.Fatalf("the queued provenance outlived its copy: %v", err)
	}

	fill := func(allow func([]provenance.Bound) bool) (bool, []provenance.Bound) {
		t.Helper()
		forgetRun()
		dst := filepath.Join(t.TempDir(), "partial")
		_, ok, bounds := FillAllowed(context.Background(), w, dst, allow, nil)
		if ok {
			if got, err := os.ReadFile(dst); err != nil || !bytes.Equal(got, body) {
				t.Fatalf("filled bytes differ: %v", err)
			}
		} else if _, err := os.Stat(dst); !os.IsNotExist(err) {
			t.Fatalf("a refused fill left bytes: %v", err)
		}
		return ok, bounds
	}
	refuseCredential := func(b []provenance.Bound) bool { return len(b) == 0 }
	meetHF := func(b []provenance.Bound) bool { return len(b) == 1 && b[0] == hf }
	if ok, _ := fill(refuseCredential); ok {
		t.Fatal("a download that cannot meet the credential bound took the entry")
	}
	if left := copiesLeft(w.SHA256); left != copiesPerWant {
		t.Fatalf("a refused entry was counted: %d copies left", left)
	}
	if ok, bounds := fill(meetHF); !ok || len(bounds) != 1 || bounds[0] != hf {
		t.Fatalf("the download naming the credential: %v %v", ok, bounds)
	}

	// Without a sidecar, the entry is open.
	if err := os.Remove(entry + sidecarSuffix); err != nil {
		t.Fatal(err)
	}
	if ok, bounds := fill(refuseCredential); !ok || len(bounds) != 0 {
		t.Fatalf("an entry without a sidecar: %v %v", ok, bounds)
	}

	// An unreadable sidecar keeps the entry from every download.
	for _, bad := range []string{"not json", `{"bounds":[{"kind":"credential","host":"https://hub.example"}]}`, `{"bounds":[],"x":1}`, `{}`} {
		if err := os.WriteFile(entry+sidecarSuffix, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		if ok, _ := fill(func([]provenance.Bound) bool { return true }); ok {
			t.Fatalf("%s: an unreadable sidecar let the entry be taken", bad)
		}
	}
}

// A copy still being written, or a sidecar, in OA's own folder is no
// listing candidate: only the content name is, under its provenance
// (DL-R54).
func TestOwnFolderPartialsAreNoCandidates(t *testing.T) {
	folder := fixture(t)
	body := bytes.Repeat([]byte("partial write-back "), 4096)
	w := wantOf(body)
	index := Listing{Files: []File{{Path: "sha256/" + w.SHA256 + ".partial", Size: int64(len(body))}, {Path: "models/" + w.SHA256 + ".bin", Size: int64(len(body))}}}
	got := listedCandidates(folder, index, w)
	if len(got) != 1 || got[0].Path != "models/"+w.SHA256+".bin" {
		t.Fatalf("candidates %+v", got)
	}
}

// OA's folder listed in another case, as a case-insensitive share lists it,
// holds no candidate of its own; and a listed file that is the content-name
// entry under another name, a hard link, is taken only as the entry, under
// its provenance (DL-R54).
func TestTheEntryIsTakenOnlyUnderItsOwnName(t *testing.T) {
	folder := fixture(t)
	body := bytes.Repeat([]byte("credentialed model bytes, linked "), 4096)
	w := wantOf(body)
	if got := listedCandidates(folder, Listing{Files: []File{{Path: "SHA256/" + w.SHA256, Size: int64(len(body))}}}, w); len(got) != 0 {
		t.Fatalf("the folder in another case gave candidates %+v", got)
	}
	src := filepath.Join(t.TempDir(), "downloaded.bin")
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	hf := provenance.Bound{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "hf"}
	KeepBoundedFor(src, w.SHA256, "package:a", []provenance.Bound{hf})
	entry := mustEntry(t, folder, w.SHA256)
	if err := os.MkdirAll(filepath.Join(folder, "models"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(entry, filepath.Join(folder, "models", w.SHA256+".bin")); err != nil {
		t.Skipf("no hard links here: %v", err)
	}
	forgetRun()
	dst := filepath.Join(t.TempDir(), "partial")
	if _, ok, _ := FillAllowed(context.Background(), w, dst, func(b []provenance.Bound) bool { return len(b) == 0 }, nil); ok {
		t.Fatal("a hard link of a credential-bound entry was taken as open")
	}
}

// A copy an earlier runtime queued carries no provenance. It is dropped from
// the write-back queue, so it never lands as an open entry; a copy queued by
// KeepFor, whose caller states its bytes are open, is written open, with no
// sidecar (DL-R54).
func TestACopyQueuedWithoutProvenanceIsDropped(t *testing.T) {
	folder := fixture(t)
	body := bytes.Repeat([]byte("queued by 0.8.x "), 4096)
	w := wantOf(body)
	src := filepath.Join(t.TempDir(), "downloaded.bin")
	if err := os.WriteFile(src, body, 0o600); err != nil {
		t.Fatal(err)
	}
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(queue, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(queue, w.SHA256+".source"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	stampQueued(queue, w.SHA256)
	writeQueued()
	if _, err := os.Stat(mustEntry(t, folder, w.SHA256)); !os.IsNotExist(err) {
		t.Fatalf("a copy queued without provenance was written: %v", err)
	}
	if left := readQueue(queue); len(left) != 0 {
		t.Fatalf("the copy stayed queued: %+v", left)
	}

	KeepFor(src, w.SHA256, "")
	entry := mustEntry(t, folder, w.SHA256)
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("KeepFor's copy was not written: %v", err)
	}
	if _, err := os.Stat(entry + sidecarSuffix); !os.IsNotExist(err) {
		t.Fatalf("an open copy has a sidecar: %v", err)
	}
}
