//go:build linux

package serve

import (
	"context"
	"errors"
	"os"
	"path/filepath"

	"github.com/openabstractions/abstraction-identity/fileid"
	"golang.org/x/sys/unix"
)

// The Linux ACL mask bounds effective named-user and group access using
// the group's mode bits. Ordinary children exercise any default ACL.
const explicitDownloadAccessAvailable = true

const downloadDefaultACL = "system.posix_acl_default"

func downloadFolderHasInheritedAccess(held *os.File) (bool, error) {
	// fileid holds an O_PATH directory. Reopen that exact object for the
	// ACL query without resolving the original pathname again.
	fd, err := unix.Openat(int(held.Fd()), ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return false, err
	}
	defer unix.Close(fd)
	_, err = unix.Fgetxattr(fd, downloadDefaultACL, nil)
	if errors.Is(err, unix.ENODATA) || errors.Is(err, unix.ENOTSUP) {
		return false, nil
	}
	return err == nil, err
}

func createDownloadProbe(parent fileid.Handle, name string, directory bool) (*os.File, func() error, error) {
	parentFD := int(parent.File().Fd())
	flags := unix.O_NOFOLLOW | unix.O_CLOEXEC
	permissions := uint32(0o666)
	removeFlags := 0
	if directory {
		if err := unix.Mkdirat(parentFD, name, 0o777); err != nil {
			return nil, nil, err
		}
		flags |= unix.O_RDONLY | unix.O_DIRECTORY
		permissions = 0
		removeFlags = unix.AT_REMOVEDIR
	} else {
		flags |= unix.O_WRONLY | unix.O_CREAT | unix.O_EXCL
	}
	fd, err := unix.Openat(parentFD, name, flags, permissions)
	if err != nil {
		if directory {
			err = errors.Join(errDownloadProbeUnheld, err)
		}
		return nil, nil, err
	}
	probe := os.NewFile(uintptr(fd), name)
	return probe, func() error {
		// The held and previously approved parent admits changes to its
		// entries only from this account or an administrator.
		return unix.Unlinkat(parentFD, name, removeFlags)
	}, nil
}

// createDownloadPlatformFolder creates one platform folder above the chosen
// jobs root beneath its held parent and returns it held. Mode 0700 under the
// umask matches the old platform mkdir, and a default ACL still applies. The
// folder opened without following a link must be the entry mkdirat made and
// belong to this account.
func createDownloadPlatformFolder(ctx context.Context, parent fileid.Handle, name string) (fileid.Handle, error) {
	if err := ctx.Err(); err != nil {
		return fileid.Handle{}, err
	}
	parentFD := int(parent.File().Fd())
	path := filepath.Join(parent.FileID().Path(), name)
	if err := unix.Mkdirat(parentFD, name, 0o700); err != nil {
		return fileid.Handle{}, &os.PathError{Op: "mkdirat", Path: path, Err: err}
	}
	var made unix.Stat_t
	if err := unix.Fstatat(parentFD, name, &made, unix.AT_SYMLINK_NOFOLLOW); err != nil {
		return fileid.Handle{}, &os.PathError{Op: "stat", Path: path, Err: err}
	}
	fd, err := unix.Openat(parentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0)
	if err != nil {
		return fileid.Handle{}, &os.PathError{Op: "open", Path: path, Err: err}
	}
	opened := os.NewFile(uintptr(fd), path)
	defer opened.Close()
	var held unix.Stat_t
	if err := unix.Fstat(fd, &held); err != nil {
		return fileid.Handle{}, &os.PathError{Op: "stat", Path: path, Err: err}
	}
	if made.Dev != held.Dev || made.Ino != held.Ino || int(held.Uid) != os.Geteuid() {
		return fileid.Handle{}, errors.New("jobs folder ancestor changed during creation")
	}
	return fileid.FromFile(ctx, opened)
}
