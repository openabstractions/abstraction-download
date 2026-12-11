//go:build !linux && !darwin && !windows

package download

import "os"

// cloneFile has no block sharing to offer on this platform; the caller copies.
func cloneFile(string, string, int64) error { return errNoClone }

func cloneHeld(_, _ *os.File, _ int64, _ func()) error { return errNoClone }
