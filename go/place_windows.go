//go:build windows

package download

import (
	"fmt"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

// fileSupportsBlockRefcounting is the volume flag of ReFS and Dev Drive,
// whose files can share clusters.
const fileSupportsBlockRefcounting = 0x08000000

// integrityInformation is FSCTL_GET_INTEGRITY_INFORMATION_BUFFER.
type integrityInformation struct {
	ChecksumAlgorithm        uint16
	Reserved                 uint16
	Flags                    uint32
	ChecksumChunkSizeInBytes uint32
	ClusterSizeInBytes       uint32
}

// setIntegrityInformation is FSCTL_SET_INTEGRITY_INFORMATION_BUFFER.
type setIntegrityInformation struct {
	ChecksumAlgorithm uint16
	Reserved          uint16
	Flags             uint32
}

// duplicateExtents is DUPLICATE_EXTENTS_DATA. The padding puts the offsets
// at eight bytes on a 32-bit build, where a handle is four.
type duplicateExtents struct {
	FileHandle       windows.Handle
	_                [8 - unsafe.Sizeof(windows.Handle(0))]byte
	SourceFileOffset int64
	TargetFileOffset int64
	ByteCount        int64
}

// cloneChunk is the most one FSCTL_DUPLICATE_EXTENTS_TO_FILE call moves. It
// is below the 4 GiB limit and a multiple of every cluster size.
const cloneChunk = 1 << 31

// cloneFile is block cloning: FSCTL_DUPLICATE_EXTENTS_TO_FILE on a ReFS or
// Dev Drive volume. NTFS, another volume or a network share refuse, and the
// caller copies.
func cloneFile(src, dst string, size int64) (err error) {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	source, err := openCloneSource(in)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(dst, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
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
	return source.cloneInto(out, size, nil)
}

// cloneHeld clones into the already-owned, exclusively created reuse stage.
func cloneHeld(in, out *os.File, size int64, beat func()) error {
	source, err := openCloneSource(in)
	if err != nil {
		return err
	}
	return source.cloneInto(out, size, beat)
}

type cloneSource struct {
	handle    windows.Handle
	serial    uint32
	integrity integrityInformation
	info      windows.ByHandleFileInformation
}

func openCloneSource(in *os.File) (cloneSource, error) {
	hin := windows.Handle(in.Fd())
	var serial, flags uint32
	if err := windows.GetVolumeInformationByHandle(hin, nil, 0, &serial, nil, &flags, nil, 0); err != nil {
		return cloneSource{}, fmt.Errorf("%w: %v", errNoClone, err)
	}
	if flags&fileSupportsBlockRefcounting == 0 {
		return cloneSource{}, errNoClone
	}
	var integrity integrityInformation
	if err := ioctlOut(hin, windows.FSCTL_GET_INTEGRITY_INFORMATION, &integrity); err != nil || integrity.ClusterSizeInBytes == 0 {
		return cloneSource{}, fmt.Errorf("%w: cluster size: %v", errNoClone, err)
	}
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(hin, &info); err != nil {
		return cloneSource{}, err
	}
	return cloneSource{handle: hin, serial: serial, integrity: integrity, info: info}, nil
}

func (source cloneSource) cloneInto(out *os.File, size int64, beat func()) error {
	hout := windows.Handle(out.Fd())
	var outSerial uint32
	if err := windows.GetVolumeInformationByHandle(hout, nil, 0, &outSerial, nil, nil, nil, 0); err != nil || outSerial != source.serial {
		return fmt.Errorf("%w: another volume", errNoClone)
	}
	// The target must match the source's sparseness and integrity streams.
	var n uint32
	if source.info.FileAttributes&windows.FILE_ATTRIBUTE_SPARSE_FILE != 0 {
		if err := windows.DeviceIoControl(hout, windows.FSCTL_SET_SPARSE, nil, 0, nil, 0, &n, nil); err != nil {
			return fmt.Errorf("%w: sparse: %v", errNoClone, err)
		}
	}
	var have integrityInformation
	if err := ioctlOut(hout, windows.FSCTL_GET_INTEGRITY_INFORMATION, &have); err != nil || have.ChecksumAlgorithm != source.integrity.ChecksumAlgorithm || have.Flags != source.integrity.Flags {
		set := setIntegrityInformation{ChecksumAlgorithm: source.integrity.ChecksumAlgorithm, Flags: source.integrity.Flags}
		if err := windows.DeviceIoControl(hout, windows.FSCTL_SET_INTEGRITY_INFORMATION, (*byte)(unsafe.Pointer(&set)), uint32(unsafe.Sizeof(set)), nil, 0, &n, nil); err != nil {
			return fmt.Errorf("%w: integrity: %v", errNoClone, err)
		}
	}
	if err := out.Truncate(size); err != nil {
		return err
	}
	cluster := int64(source.integrity.ClusterSizeInBytes)
	for at := int64(0); at < size; at += cloneChunk {
		count := min(int64(cloneChunk), size-at)
		count = (count + cluster - 1) / cluster * cluster
		d := duplicateExtents{FileHandle: source.handle, SourceFileOffset: at, TargetFileOffset: at, ByteCount: count}
		if err := windows.DeviceIoControl(hout, windows.FSCTL_DUPLICATE_EXTENTS_TO_FILE, (*byte)(unsafe.Pointer(&d)), uint32(unsafe.Sizeof(d)), nil, 0, &n, nil); err != nil {
			return fmt.Errorf("%w: %v", errNoClone, err)
		}
		if beat != nil {
			beat()
		}
	}
	return out.Sync()
}

func ioctlOut(h windows.Handle, code uint32, out *integrityInformation) error {
	var n uint32
	return windows.DeviceIoControl(h, code, nil, 0, (*byte)(unsafe.Pointer(out)), uint32(unsafe.Sizeof(*out)), &n, nil)
}
