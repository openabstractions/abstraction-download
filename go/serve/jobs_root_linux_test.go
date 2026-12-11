//go:build linux

package serve

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/openabstractions/abstraction-identity/fileid"
)

func TestExplicitDownloadStartupRequiresPortableLeafNames(t *testing.T) {
	for _, tc := range []struct {
		name, root, entry string
		unsafe            bool
	}{
		{"nested folders", "section/jobs", "section/record", false},
		{"literal root leaf", `section\jobs`, "section/record", true},
		{"literal acceptance leaf", "section/jobs", `section\record`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), tc.root)
			journal := filepath.Join(root, "acceptance", tc.entry)
			if err := os.MkdirAll(filepath.Dir(journal), 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(journal, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			err := PrepareExplicitDownloadRoot(t.Context(), root, nil)
			if tc.unsafe {
				if !errors.Is(err, fileid.ErrUnsafeName) {
					t.Fatalf("unsafe leaf: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}
