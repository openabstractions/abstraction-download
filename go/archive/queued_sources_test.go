package archive

import (
	"bytes"
	"os"
	"slices"
	"testing"
)

// A download whose archive folder is unreachable stays listed as queued,
// so no clean-up removes its file; once the folder is back the copy lands
// and the file leaves the list.
func TestQueuedSourcesHoldTheFileUntilItsCopyLands(t *testing.T) {
	folder := fixture(t)
	away := folder + "-away"
	if err := os.Rename(folder, away); err != nil {
		t.Fatal(err)
	}
	body := bytes.Repeat([]byte("model bytes for the network folder "), 512)
	w := wantOf(body)
	source := putNamed(t, t.TempDir(), "model.gguf", body)
	Keep(source, w.SHA256)
	queued, err := QueuedSources()
	if err != nil || !slices.Contains(queued, source) {
		t.Fatalf("queued %v (%v), want %s", queued, err, source)
	}
	if err := os.Rename(away, folder); err != nil {
		t.Fatal(err)
	}
	ResumeWrites()
	if got, err := os.ReadFile(mustEntry(t, folder, w.SHA256)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the copy did not land: %v", err)
	}
	if queued, err := QueuedSources(); err != nil || slices.Contains(queued, source) {
		t.Fatalf("queued %v (%v) after the copy landed", queued, err)
	}
}
