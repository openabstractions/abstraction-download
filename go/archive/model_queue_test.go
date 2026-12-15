package archive

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

func TestModelPublicationAdmissionFencesRetirementAfterFinalCheck(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	stop := BindModelWrites()
	t.Cleanup(stop)
	owner := modelWriterFor(queue)
	data := []byte("the verified archive partial waits at commit admission")
	want := wantOf(data)
	source := chosenSource(t, data)
	bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://fixture.example", Credential: "private"}}
	entry := mustEntry(t, folder, want.SHA256)
	reached := false
	write := &chosenWrite{
		current: func() error { return nil },
		admit: func() error {
			reached = true
			if got, err := os.ReadFile(entry + ".partial"); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("archive partial at commit admission: %v", err)
			}
			stop()
			return owner.admitPublication()
		},
	}
	err = writeEntryWith(source, folder, want.SHA256, want.Bytes, "", bounds, true, write)
	if !reached || !errors.Is(err, errFolderUnreadable) {
		t.Fatalf("retirement at commit admission: %v", err)
	}
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired writer started final publication: %v", err)
	}
	if _, present, err := readSidecar(ctx, folder, want.SHA256); err != nil || present {
		t.Fatalf("retired writer touched final provenance: %v", err)
	}
}
