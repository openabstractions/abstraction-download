//go:build windows || linux

package serve

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/openabstractions/abstraction-identity/fileid"
	"github.com/openabstractions/abstraction-identity/go/privatedir"
	"github.com/openabstractions/abstraction-identity/placetest"
	"github.com/openabstractions/abstraction-storage/go/layout"
)

func TestExplicitDownloadFolderChecksHeldIdentityAndReachability(t *testing.T) {
	base := t.TempDir()
	parent := filepath.Join(base, "ordinary parent")
	root, sibling := filepath.Join(parent, "jobs root"), filepath.Join(parent, "other folder")
	for _, path := range []string{parent, root, sibling} {
		if err := privatedir.Make(path); err != nil {
			t.Fatal(err)
		}
	}

	ctx := t.Context()
	held, err := openDownloadEntry(ctx, root, fileid.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	ordinary := explicitDownloadFolder{path: root, key: held.FileID()}
	if action, err := ordinary.inspectHeld(ctx, held); err != nil || action != layout.Keep {
		t.Fatalf("ordinary private root: %q, %v", action, err)
	}
	if action, err := (explicitDownloadFolder{path: sibling, key: held.FileID()}).inspectHeld(ctx, held); err == nil || action != "" {
		t.Fatalf("unrelated directory accepted for held root: %q, %v", action, err)
	}

	link := filepath.Join(base, "local parent link")
	if runtime.GOOS == "windows" {
		err = placetest.Junction(link, parent)
	} else {
		err = os.Symlink(parent, link)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Remove(link); err != nil {
			t.Error(err)
		}
	})
	throughAncestor, err := inspectDownloadFolder(ctx, filepath.Join(link, filepath.Base(root)))
	if err != nil || !throughAncestor.key.Equal(ordinary.key) {
		t.Fatalf("local ancestor did not resolve to the original root: %v, %v", throughAncestor.key, err)
	}
	if _, err := inspectDownloadFolder(ctx, link); !errors.Is(err, fileid.ErrLink) {
		t.Fatalf("linked leaf: %v", err)
	}
}
