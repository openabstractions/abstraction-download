//go:build windows

package download

import (
	"context"
	"errors"
	"os"
	"unsafe"

	"github.com/openabstractions/abstraction-identity/fileid"
	"golang.org/x/sys/windows"
)

func removeReuseName(ctx context.Context, dir fileid.Handle, name string, want fileid.FileID) error {
	if err := fileid.SafeName(name); err != nil {
		return err
	}
	leaf, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return err
	}
	attrs := windows.OBJECT_ATTRIBUTES{Length: uint32(unsafe.Sizeof(windows.OBJECT_ATTRIBUTES{})),
		RootDirectory: windows.Handle(dir.File().Fd()), ObjectName: leaf, Attributes: windows.OBJ_CASE_INSENSITIVE}
	var handle windows.Handle
	var status windows.IO_STATUS_BLOCK
	// The deletion and the identity check use this same no-follow handle.
	err = windows.NtCreateFile(&handle, windows.DELETE|windows.FILE_READ_ATTRIBUTES|windows.SYNCHRONIZE, &attrs,
		&status, nil, 0, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	if err != nil {
		var nt windows.NTStatus
		if errors.As(err, &nt) {
			return nt.Errno()
		}
		return err
	}
	file := os.NewFile(uintptr(handle), name)
	defer file.Close()
	current, err := fileid.FromFile(ctx, file)
	if err != nil {
		return err
	}
	defer current.Close()
	if _, err := regularReuseFile(current, want); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	remove := byte(1)
	return windows.SetFileInformationByHandle(handle, windows.FileDispositionInfo, &remove, 1)
}
