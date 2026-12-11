//go:build windows || linux

package serve

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/openabstractions/abstraction-identity/go/privatedir"
	"github.com/openabstractions/abstraction-identity/placetest"
)

// O7 held-parent startup (coordinator clarification OA5552): a chosen jobs
// root below missing platform folders is created through held parents, and a
// link placed mid-walk is refused without writing through it.
func TestExplicitDownloadStartupCreatesPlatformParentsThroughHeldParents(t *testing.T) {
	t.Run("nested platform parents", func(t *testing.T) {
		first := filepath.Join(t.TempDir(), "ordinary platform parent")
		second := filepath.Join(first, "nested platform parent")
		root := filepath.Join(second, "chosen jobs")
		if err := PrepareExplicitDownloadRoot(t.Context(), root, nil); err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{first, second} {
			entry, err := os.Lstat(path)
			if err != nil || !entry.IsDir() {
				t.Fatalf("platform parent %s is absent: %v", path, err)
			}
			if runtime.GOOS == "windows" && !errors.Is(privatedir.CheckDir(path), privatedir.ErrNotPrivate) {
				t.Fatalf("platform parent %s was given the private descriptor", path)
			}
		}
		for _, name := range []string{"", "acceptance", "acceptance/requests", "jobs", "work", "results"} {
			if err := privatedir.CheckDir(filepath.Join(root, filepath.FromSlash(name))); err != nil {
				t.Fatalf("reserved folder %q is not private: %v", name, err)
			}
		}
	})

	t.Run("shared ancestor on Linux", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("the sticky-bit rule is Linux's")
		}
		ancestor := filepath.Join(t.TempDir(), "shared ancestor")
		if err := os.Mkdir(ancestor, 0o700); err != nil {
			t.Fatal(err)
		}
		root := filepath.Join(ancestor, "platform parent", "chosen jobs")
		if err := os.Chmod(ancestor, 0o775); err != nil {
			t.Fatal(err)
		}
		if err := PrepareExplicitDownloadRoot(t.Context(), root, nil); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("group-writable ancestor returned %v", err)
		}
		if entries, err := os.ReadDir(ancestor); err != nil || len(entries) != 0 {
			t.Fatalf("a folder appeared beneath the refused ancestor: %v, %v", entries, err)
		}
		if err := os.Chmod(ancestor, 0o777|os.ModeSticky); err != nil {
			t.Fatal(err)
		}
		if err := PrepareExplicitDownloadRoot(t.Context(), root, nil); err != nil {
			t.Fatalf("sticky ancestor returned %v", err)
		}
	})

	t.Run("link placed mid-walk", func(t *testing.T) {
		link := filepath.Join(t.TempDir(), "first", "second")
		outside := t.TempDir()
		root := filepath.Join(link, "chosen jobs")
		beforeDownloadPlatformCreate = func(path string) {
			if path != link {
				return
			}
			var err error
			if runtime.GOOS == "windows" {
				err = placetest.Junction(link, outside)
			} else {
				err = os.Symlink(outside, link)
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Remove(link); err != nil {
					t.Error(err)
				}
			})
		}
		t.Cleanup(func() { beforeDownloadPlatformCreate = nil })
		if err := PrepareExplicitDownloadRoot(t.Context(), root, nil); !errors.Is(err, fs.ErrExist) {
			t.Fatalf("occupied platform parent returned %v", err)
		}
		if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
			t.Fatalf("the link's target was written: %v, %v", entries, err)
		}
	})
}
