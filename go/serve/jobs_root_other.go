//go:build !linux && !windows

package serve

import (
	"context"
	"errors"
	"os"

	"github.com/openabstractions/abstraction-identity/fileid"
)

// Darwin's extended ACL can grant writes independently of the mode bits
// available through layout.Inspect. An unproved ACL cannot admit a root.
const explicitDownloadAccessAvailable = false

func downloadFolderHasInheritedAccess(*os.File) (bool, error) {
	return false, errors.New("inherited jobs-folder access cannot be checked")
}

func createDownloadProbe(fileid.Handle, string, bool) (*os.File, func() error, error) {
	return nil, nil, errors.New("inherited jobs-folder access cannot be checked")
}

func createDownloadPlatformFolder(context.Context, fileid.Handle, string) (fileid.Handle, error) {
	return fileid.Handle{}, errors.ErrUnsupported
}
