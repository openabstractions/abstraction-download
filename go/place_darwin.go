//go:build darwin

package download

import (
	"errors"
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// cloneFile is clonefile(2): APFS shares the blocks; HFS+, another volume or
// a network share refuse, and the caller copies.
func cloneFile(src, dst string, _ int64) error {
	if err := unix.Clonefile(src, dst, unix.CLONE_NOFOLLOW); err != nil {
		if errors.Is(err, unix.EEXIST) {
			return err
		}
		return fmt.Errorf("%w: %v", errNoClone, err)
	}
	// clonefile copies the source's mode. The clone is a file of its own, so
	// it gets a delivered file's mode, as a copy does.
	if err := os.Chmod(dst, 0o644); err != nil {
		os.Remove(dst)
		return err
	}
	return nil
}

// clonefile creates by name and does not return the created descriptor.
// A reuse stage instead keeps its exclusive creation handle through the copy.
func cloneHeld(_, _ *os.File, _ int64, _ func()) error { return errNoClone }
