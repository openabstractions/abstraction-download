//go:build linux || darwin

package download

import (
	"context"

	"github.com/openabstractions/abstraction-identity/fileid"
	"golang.org/x/sys/unix"
)

func removeReuseName(ctx context.Context, dir fileid.Handle, name string, want fileid.FileID) error {
	cur, err := dir.Beneath(name, fileid.Options{})
	if err != nil {
		return err
	}
	defer cur.Close()
	if _, err := regularReuseFile(cur, want); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return unix.Unlinkat(int(dir.File().Fd()), name, 0)
}
