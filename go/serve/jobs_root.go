package serve

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	download "github.com/openabstractions/abstraction-download/go"
	"github.com/openabstractions/abstraction-identity/fileid"
	"github.com/openabstractions/abstraction-identity/go/privatedir"
	job "github.com/openabstractions/abstraction-job/go"
	"github.com/openabstractions/abstraction-storage/go/layout"
)

var (
	errDownloadRootOtherWriter = errors.New("another holder can write the folder or an ordinary child")
	errDownloadProbeUnheld     = errors.New("could not hold the created jobs-folder probe")
)

type explicitDownloadFolder struct {
	path string
	key  fileid.FileID
}

// PrepareExplicitDownloadRoot never tightens existing folders or files. First
// inspect the layout and acceptance files, then probe inheritance where
// necessary, and only then create missing reserved folders.
func PrepareExplicitDownloadRoot(ctx context.Context, path string, report func(error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !explicitDownloadAccessAvailable {
		return downloadFolderError(path, errors.New("effective access on this platform cannot be checked"))
	}
	root, err := inspectDownloadFolder(ctx, filepath.Clean(path))
	if err != nil {
		return downloadFolderError(path, err)
	}
	var existing []explicitDownloadFolder
	var missing []string
	if root.key.IsZero() {
		missing = append(missing, root.path)
	} else {
		existing = append(existing, root)
	}
	for _, name := range []string{"acceptance", "jobs", "work", "results"} {
		path := filepath.Join(root.path, name)
		folder, err := inspectDownloadFolder(ctx, path)
		if err != nil {
			return downloadFolderError(path, err)
		}
		if folder.key.IsZero() {
			missing = append(missing, path)
		} else {
			existing = append(existing, folder)
		}
		if name != "acceptance" {
			continue
		}
		requests := filepath.Join(path, "requests")
		if folder.key.IsZero() {
			missing = append(missing, requests)
			continue
		}
		descendants, err := inspectDownloadAcceptance(ctx, folder)
		if err != nil {
			return err
		}
		existing = append(existing, descendants...)
		if !slices.ContainsFunc(descendants, func(folder explicitDownloadFolder) bool { return folder.path == requests }) {
			requestFolder, err := inspectDownloadFolder(ctx, requests)
			if err != nil {
				return downloadFolderError(requests, err)
			}
			if requestFolder.key.IsZero() {
				missing = append(missing, requests)
			} else if !slices.ContainsFunc(descendants, func(folder explicitDownloadFolder) bool { return folder.key.Equal(requestFolder.key) }) {
				return downloadFolderError(requests, errors.New("acceptance directory changed during inspection"))
			}
		}
	}
	return prepareDownloadFolders(ctx, root, existing, missing, report)
}

const legacySinkOtherWriter = "This download can't be saved because another account or a sandboxed app can change its folder."

func prepareLegacySinkFolders(ctx context.Context, store job.Store, partial, final string, report func(error)) error {
	scratch, local := store.(job.Scratch)
	if !explicitDownloadAccessAvailable || !local || partial == "" || final == "" || containedSink(download.Sink{Partial: partial, Final: final}) != nil {
		return errors.New(legacySinkUnchecked)
	}
	if err := checkLegacySinkParents(ctx, scratch.Root(), partial, final, report); err != nil {
		if otherDownloadFolderWriters(err) {
			return errors.New(legacySinkOtherWriter)
		}
		return errors.New(legacySinkUnchecked)
	}
	return nil
}

func checkLegacySinkParents(ctx context.Context, path, partial, final string, report func(error)) error {
	root, err := inspectDownloadFolder(ctx, filepath.Clean(path))
	if err != nil {
		return err
	}
	// This root already owns the checked journal used for the job.
	if root.key.IsZero() {
		return errors.New("jobs folder is missing")
	}
	existing := []explicitDownloadFolder{root}
	var missing []string
	checked := map[string]bool{root.path: true}
	for _, sink := range []string{partial, final} {
		parent := filepath.Dir(filepath.Join(root.path, filepath.FromSlash(sink)))
		relative, err := filepath.Rel(root.path, parent)
		if err != nil {
			return err
		}
		if relative == "." {
			continue
		}
		current := root.path
		for _, name := range strings.Split(relative, string(filepath.Separator)) {
			if name == ".." {
				return errors.New("legacy sink folder lies outside the jobs root")
			}
			current = filepath.Join(current, name)
			if checked[current] {
				continue
			}
			folder, err := inspectDownloadFolder(ctx, current)
			if err != nil {
				return err
			}
			checked[current] = true
			if folder.key.IsZero() {
				missing = append(missing, current)
			} else {
				existing = append(existing, folder)
			}
		}
	}
	return prepareDownloadFolders(ctx, root, existing, missing, report)
}

func prepareDownloadFolders(ctx context.Context, root explicitDownloadFolder, existing []explicitDownloadFolder, missing []string, report func(error)) error {
	for _, folder := range existing {
		if err := folder.probeInheritance(ctx, report); err != nil {
			return downloadFolderError(folder.path, err)
		}
	}
	known := make(map[string]fileid.FileID, len(existing)+len(missing))
	for _, folder := range existing {
		known[folder.path] = folder.key
	}
	for _, path := range missing {
		if err := ctx.Err(); err != nil {
			return err
		}
		held, err := makeDownloadFolder(ctx, root.path, path, known)
		if err != nil {
			return downloadFolderError(path, err)
		}
		created := explicitDownloadFolder{path: path, key: held.FileID()}
		action, err := created.inspectHeld(ctx, held)
		if err != nil || action != layout.Keep {
			held.Close()
			if err == nil {
				err = errors.New("the new folder is not private")
			}
			return downloadFolderError(path, err)
		}
		known[path] = created.key
		err = privatedir.CheckHeldDir(held.File())
		held.Close()
		if err != nil {
			return downloadFolderError(path, err)
		}
	}
	return nil
}

// makeDownloadFolder creates one missing jobs folder private to this account
// and returns it held. Every folder, the chosen root included, is created
// with privatedir.MakeAt in its held parent (O7-DIR). A folder beneath the
// root needs its parent proved to be the folder inspected earlier. The root's
// parent comes from holdDownloadPlatformParent.
func makeDownloadFolder(ctx context.Context, rootPath, path string, known map[string]fileid.FileID) (fileid.Handle, error) {
	parentPath := filepath.Dir(path)
	var parent fileid.Handle
	var err error
	if path == rootPath {
		parent, err = holdDownloadPlatformParent(ctx, parentPath)
	} else {
		parent, err = openDownloadEntry(ctx, parentPath, fileid.Options{})
	}
	if err != nil {
		return fileid.Handle{}, err
	}
	defer parent.Close()
	if path != rootPath && !known[parentPath].Equal(parent.FileID()) {
		return fileid.Handle{}, errors.New("jobs folder changed before creating its child")
	}
	return privatedir.MakeAt(ctx, parent, filepath.Base(path))
}

// Tests place a competing entry between the held-parent check and the
// creation of a platform folder.
var beforeDownloadPlatformCreate func(path string)

type downloadPlatformFolder struct {
	path string
	held fileid.Handle
}

// holdDownloadPlatformParent returns path held, creating the missing folders
// above the chosen root (coordinator clarification OA5552). It holds the
// deepest existing ancestor through the configured path walk. It creates each
// missing folder exclusively beneath its held parent, with the ordinary
// inherited access layout.Ensure gives platform folders, and holds it before
// descending. Before each creation every folder in the chain must still
// answer to its name. A link or a changed folder is refused, and existing
// platform folders keep their access as found.
func holdDownloadPlatformParent(ctx context.Context, path string) (fileid.Handle, error) {
	current := path
	var missing []string
	var held fileid.Handle
	for {
		next, err := fileid.Open(ctx, fileid.Self, current, fileid.Options{})
		if err == nil {
			held = next
			break
		}
		if !errors.Is(err, fs.ErrNotExist) || filepath.Dir(current) == current {
			return fileid.Handle{}, err
		}
		// A dangling link occupies its name even when its target is absent.
		if _, err := os.Lstat(current); !errors.Is(err, fs.ErrNotExist) {
			if err == nil {
				err = errors.New("jobs folder ancestor changed during inspection")
			}
			return fileid.Handle{}, err
		}
		if err := fileid.SafeName(filepath.Base(current)); err != nil {
			return fileid.Handle{}, err
		}
		missing = append(missing, current)
		current = filepath.Dir(current)
	}
	chain := []downloadPlatformFolder{{path: current, held: held}}
	release := func() {
		for _, folder := range chain {
			folder.held.Close()
		}
	}
	for _, child := range slices.Backward(missing) {
		if beforeDownloadPlatformCreate != nil {
			beforeDownloadPlatformCreate(child)
		}
		if err := checkDownloadPlatformChain(ctx, chain); err != nil {
			release()
			return fileid.Handle{}, err
		}
		// A folder another account can rename entries in refuses the walk
		// before anything is created beneath it (O7-DIR amendment).
		if err := privatedir.CheckHeldParent(chain[len(chain)-1].held); err != nil {
			release()
			return fileid.Handle{}, fmt.Errorf("jobs folder ancestor %s: %w", chain[len(chain)-1].path, err)
		}
		next, err := createDownloadPlatformFolder(ctx, chain[len(chain)-1].held, filepath.Base(child))
		if err != nil {
			release()
			return fileid.Handle{}, err
		}
		chain = append(chain, downloadPlatformFolder{path: child, held: next})
	}
	if err := checkDownloadPlatformChain(ctx, chain); err != nil {
		release()
		return fileid.Handle{}, err
	}
	// The caller keeps the last folder held through its private create.
	last := chain[len(chain)-1].held
	chain = chain[:len(chain)-1]
	release()
	return last, nil
}

// checkDownloadPlatformChain proves each held folder is still the one its
// name reaches: the first through the configured path walk, each later one
// beneath its held parent.
func checkDownloadPlatformChain(ctx context.Context, chain []downloadPlatformFolder) error {
	for i, folder := range chain {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !folder.held.FileID().IsDir() {
			return errors.New("jobs folder ancestor is not a directory")
		}
		var current fileid.Handle
		var err error
		if i == 0 {
			current, err = fileid.Open(ctx, fileid.Self, folder.path, fileid.Options{})
		} else {
			current, err = chain[i-1].held.Beneath(filepath.Base(folder.path), fileid.Options{})
		}
		if err != nil {
			return err
		}
		same := folder.held.FileID().Equal(current.FileID())
		current.Close()
		if !same {
			return errors.New("jobs folder ancestor changed before creating its child")
		}
	}
	return nil
}

type downloadFolderCheckError struct {
	path  string
	cause error
}

func downloadFolderError(path string, err error) error { return &downloadFolderCheckError{path, err} }

func otherDownloadFolderWriters(err error) bool {
	return errors.Is(err, errDownloadRootOtherWriter) || layout.ReasonOf(err) == layout.OpenToOthers || layout.ReasonOf(err) == layout.NotOwner
}

func (e *downloadFolderCheckError) Error() string {
	if otherDownloadFolderWriters(e.cause) {
		return "OpenAbstractions can't run downloads from this jobs folder because another account or a sandboxed app can change it: " + e.path
	}
	return "OpenAbstractions couldn't check this jobs folder: " + e.path
}

func (e *downloadFolderCheckError) Unwrap() error { return e.cause }

// openDownloadEntry keeps the existing local ancestor walk and refuses a
// link at the entry being checked.
func openDownloadEntry(ctx context.Context, path string, access fileid.Options) (fileid.Handle, error) {
	parentPath := filepath.Dir(path)
	if parentPath == path {
		access.Links = fileid.RefuseLinks
		return fileid.Open(ctx, fileid.Self, path, access)
	}
	name := filepath.Base(path)
	// Beneath accepts a relative path. The native leaf must be one name.
	if err := fileid.SafeName(name); err != nil {
		return fileid.Handle{}, err
	}
	parent, err := fileid.Open(ctx, fileid.Self, parentPath, fileid.Options{})
	if err != nil {
		return fileid.Handle{}, err
	}
	defer parent.Close()
	if err := ctx.Err(); err != nil {
		return fileid.Handle{}, err
	}
	return parent.Beneath(name, access)
}

func inspectDownloadFolder(ctx context.Context, path string) (explicitDownloadFolder, error) {
	folder := explicitDownloadFolder{path: path}
	if !filepath.IsAbs(path) {
		return folder, errors.New("an explicit jobs folder must be an absolute path")
	}
	held, err := openDownloadEntry(ctx, path, fileid.Options{})
	if errors.Is(err, fs.ErrNotExist) {
		if _, err := os.Lstat(path); errors.Is(err, fs.ErrNotExist) {
			return folder, nil
		} else if err != nil {
			return folder, err
		}
		return folder, errors.New("jobs folder changed during inspection")
	}
	if err != nil {
		return folder, err
	}
	defer held.Close()
	folder.key = held.FileID()
	_, err = folder.inspectHeld(ctx, held)
	return folder, err
}

func (f explicitDownloadFolder) inspectHeld(ctx context.Context, held fileid.Handle) (layout.Action, error) {
	entry, err := layout.InspectHandle(held.File())
	if err != nil {
		return "", err
	}
	entry.Path = f.path
	action, refusal := layout.JudgeOwnerOnly(runtime.GOOS, entry)
	if refusal != nil {
		return "", refusal
	}
	if action == layout.Create || !held.FileID().IsDir() {
		return "", errors.New("jobs folder changed during inspection")
	}
	current, err := openDownloadEntry(ctx, f.path, fileid.Options{})
	if err != nil {
		return "", err
	}
	defer current.Close()
	if !f.key.Equal(held.FileID()) || !f.key.Equal(current.FileID()) {
		return "", errors.New("jobs folder changed during inspection")
	}
	return action, nil
}

func inspectDownloadAcceptance(ctx context.Context, root explicitDownloadFolder) ([]explicitDownloadFolder, error) {
	queue := []explicitDownloadFolder{root}
	for i := 0; i < len(queue); i++ {
		children, err := queue[i].inspectAcceptanceEntries(ctx)
		if err != nil {
			return nil, err
		}
		queue = append(queue, children...)
	}
	return queue[1:], nil
}

func (f explicitDownloadFolder) inspectAcceptanceEntries(ctx context.Context) ([]explicitDownloadFolder, error) {
	held, err := openDownloadEntry(ctx, f.path, fileid.Options{Read: true})
	if err != nil {
		return nil, downloadFolderError(f.path, err)
	}
	defer held.Close()
	if _, err := f.inspectHeld(ctx, held); err != nil {
		return nil, downloadFolderError(f.path, err)
	}
	entries, err := held.File().ReadDir(-1)
	if err != nil {
		return nil, downloadFolderError(f.path, err)
	}
	var children []explicitDownloadFolder
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		path := filepath.Join(f.path, entry.Name())
		if kind := entry.Type(); kind.IsRegular() || kind&os.ModeSymlink != 0 {
			if err := inspectDownloadAcceptanceFile(ctx, held, entry.Name()); err != nil {
				return nil, downloadFolderError(path, err)
			}
			continue
		}
		child, err := inspectDownloadFolder(ctx, path)
		if err != nil {
			return nil, downloadFolderError(path, err)
		}
		if child.key.IsZero() {
			return nil, downloadFolderError(path, errors.New("acceptance directory changed during inspection"))
		}
		children = append(children, child)
	}
	return children, nil
}

func inspectDownloadAcceptanceFile(ctx context.Context, parent fileid.Handle, name string) error {
	if err := fileid.SafeName(name); err != nil {
		return err
	}
	held, err := parent.Beneath(name, fileid.Options{})
	if err != nil {
		return err
	}
	defer held.Close()
	info, err := held.File().Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("acceptance file changed during inspection")
	}
	entry, err := layout.InspectHandle(held.File())
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !entry.Exists || entry.Link || entry.Dir {
		return errors.New("acceptance file changed during inspection")
	}
	// This is an existing regular file. Use the folder judge's ownership
	// and writer rules for the observed file, leaving its access as found.
	entry.Dir = true
	if _, refusal := layout.JudgeOwnerOnly(runtime.GOOS, entry); refusal != nil {
		return refusal
	}
	return nil
}

func (f explicitDownloadFolder) probeInheritance(ctx context.Context, report func(error)) error {
	held, err := openDownloadEntry(ctx, f.path, fileid.Options{})
	if err != nil {
		return err
	}
	defer held.Close()
	action, err := f.inspectHeld(ctx, held)
	if err != nil {
		return err
	}
	if action == layout.Keep {
		inherits, err := downloadFolderHasInheritedAccess(held.File())
		if err != nil || !inherits {
			return err
		}
	}
	name := ".oa-download-probe-" + rand.Text()
	fileErr := inspectDownloadProbe(ctx, held, f.path, name+".file", false, report)
	dirErr := inspectDownloadProbe(ctx, held, f.path, name+".dir", true, report)
	return errors.Join(fileErr, dirErr)
}

func inspectDownloadProbe(ctx context.Context, held fileid.Handle, dir, name string, directory bool, report func(error)) (result error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := fileid.SafeName(name); err != nil {
		return err
	}
	probe, remove, err := createDownloadProbe(held, name, directory)
	path := filepath.Join(dir, name)
	if err != nil {
		if errors.Is(err, errDownloadProbeUnheld) && report != nil {
			report(fmt.Errorf("kept an uncertain jobs-folder probe at %s: %w", path, err))
		}
		return err
	}
	defer func() {
		custody := downloadProbeStillHeld(held, name, probe, directory)
		cleanup := custody
		if custody == nil {
			cleanup = remove()
		}
		if cleanup = errors.Join(cleanup, probe.Close()); cleanup != nil && report != nil {
			report(fmt.Errorf("kept an uncertain jobs-folder probe at %s: %w", path, cleanup))
		}
		result = errors.Join(result, custody)
	}()
	if err := downloadProbeStillHeld(held, name, probe, directory); err != nil {
		return err
	}
	entry, err := layout.InspectHandle(probe)
	if err != nil {
		return err
	}
	current, err := openDownloadEntry(ctx, path, fileid.Options{})
	if err != nil {
		return err
	}
	defer current.Close()
	key, err := fileid.FileKeyOf(probe)
	if err != nil {
		return err
	}
	if !entry.Exists || entry.Link || entry.Dir != directory || current.FileID().Key() != key {
		return errors.New("jobs-folder probe changed during inspection")
	}
	if entry.Owner == layout.Other || slices.Contains(entry.Writers, layout.Other) {
		return errDownloadRootOtherWriter
	}
	return nil
}

// Recheck the directory's exact entry before retiring only this probe. A
// directory is removed empty or kept, and a linked or written file is kept.
func downloadProbeStillHeld(held fileid.Handle, name string, probe *os.File, directory bool) error {
	info, err := probe.Stat()
	if err != nil {
		return err
	}
	if directory && !info.IsDir() || !directory && (!info.Mode().IsRegular() || info.Size() != 0) {
		return errors.New("jobs-folder probe changed while held")
	}
	current, err := held.Beneath(name, fileid.Options{})
	if err != nil {
		return err
	}
	defer current.Close()
	key, err := fileid.FileKeyOf(probe)
	if err != nil {
		return err
	}
	if current.FileID().Key() != key || current.FileID().IsDir() != directory || !directory && current.FileID().Links() != 1 {
		return errors.New("jobs-folder probe changed during inspection")
	}
	return nil
}
