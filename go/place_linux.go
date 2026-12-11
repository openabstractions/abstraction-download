//go:build linux

package download

import (
	"fmt"
	"os"

	"golang.org/x/sys/unix"
)

// cloneFile is FICLONE: btrfs and XFS with reflink share the blocks; ext4,
// another filesystem, or another volume refuse, and the caller copies.
func cloneFile(src, dst string, _ int64) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := out.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			os.Remove(dst)
		}
	}()
	return cloneHeld(in, out, 0, nil)
}

func cloneHeld(in, out *os.File, _ int64, beat func()) error {
	if err := unix.IoctlFileClone(int(out.Fd()), int(in.Fd())); err != nil {
		return fmt.Errorf("%w: %v", errNoClone, err)
	}
	if beat != nil {
		beat()
	}
	return out.Sync()
}
