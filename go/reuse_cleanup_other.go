//go:build !linux && !darwin && !windows

package download

import (
	"context"

	"github.com/openabstractions/abstraction-identity/fileid"
)

func removeReuseName(context.Context, fileid.Handle, string, fileid.FileID) error {
	return errReuseCustody
}
