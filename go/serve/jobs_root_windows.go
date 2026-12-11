//go:build windows

package serve

import (
	"context"
	"errors"
	"os"
	"unsafe"

	"github.com/openabstractions/abstraction-identity/fileid"
	"golang.org/x/sys/windows"
)

const explicitDownloadAccessAvailable = true

// Layout only keeps a Windows directory after privatedir has checked its
// full protected DACL, including inherited-only entries. Make sets that
// protected descriptor before Windows creates the directory.
func downloadFolderHasInheritedAccess(*os.File) (bool, error) { return false, nil }

// createDownloadPlatformFolder creates one platform folder above the chosen
// jobs root beneath its held parent and returns it held. The folder gets
// the ordinary inherited descriptor, and the handle carries the access a
// later creation and lookup beneath it need.
func createDownloadPlatformFolder(ctx context.Context, parent fileid.Handle, name string) (fileid.Handle, error) {
	if err := ctx.Err(); err != nil {
		return fileid.Handle{}, err
	}
	opened, err := createDownloadEntry(parent, name, windows.FILE_DIRECTORY_FILE,
		windows.FILE_LIST_DIRECTORY|windows.FILE_TRAVERSE|windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return fileid.Handle{}, err
	}
	defer opened.Close()
	return fileid.FromFile(ctx, opened)
}

func createDownloadProbe(parent fileid.Handle, name string, directory bool) (*os.File, func() error, error) {
	kind := uint32(windows.FILE_NON_DIRECTORY_FILE)
	if directory {
		kind = windows.FILE_DIRECTORY_FILE
	}
	// Deletion rights on the creating handle retire exactly this probe.
	probe, err := createDownloadEntry(parent, name, kind, windows.FILE_READ_ATTRIBUTES|windows.DELETE)
	if err != nil {
		return nil, nil, err
	}
	return probe, func() error {
		// Remove only the occurrence originally opened for deletion.
		var status windows.IO_STATUS_BLOCK
		dispose := byte(1)
		return windows.NtSetInformationFile(windows.Handle(probe.Fd()), &status, &dispose, 1, windows.FileDispositionInformation)
	}, nil
}

// createDownloadEntry creates name exclusively beneath the held parent with
// an ordinary inherited security descriptor. A probe gets no protection that
// could hide a permission its ordinary sibling would get.
func createDownloadEntry(parent fileid.Handle, name string, kind, access uint32) (*os.File, error) {
	leaf, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return nil, err
	}
	attrs := windows.OBJECT_ATTRIBUTES{Length: uint32(unsafe.Sizeof(windows.OBJECT_ATTRIBUTES{})),
		RootDirectory: windows.Handle(parent.File().Fd()), ObjectName: leaf, Attributes: windows.OBJ_CASE_INSENSITIVE}
	var status windows.IO_STATUS_BLOCK
	var opened windows.Handle
	err = windows.NtCreateFile(&opened, access|windows.SYNCHRONIZE, &attrs,
		&status, nil, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		windows.FILE_CREATE, kind|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	if err != nil {
		var nt windows.NTStatus
		if errors.As(err, &nt) {
			err = nt.Errno()
		}
		return nil, &os.PathError{Op: "create", Path: name, Err: err}
	}
	return os.NewFile(uintptr(opened), name), nil
}
