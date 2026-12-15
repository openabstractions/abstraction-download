// Package archive is the download archive: a folder the person names, often
// on a NAS share, that the download service checks before the internet and
// keeps a copy of every download in (owner request 2026-11-09; rulings in
// done/network-storage-tier-nas-for-models-and-files.md; DL-R44).
//
// OA writes a file there under its content name, <folder>\sha256\<lowercase
// hex>; the person's own files keep their names and are found through a
// stored listing (index.go).
//
// Before a download that names its SHA-256 goes to the network, Fill looks
// for a candidate: the content name, then the stored listing's files by
// recorded SHA-256, by the hex in their name, and by the download's size. A
// candidate is copied, hashed while it is copied, into the download's own
// partial file. Only bytes whose full SHA-256 equals the digest stay there.
// The archive is never served in place, never deleted from, and never fails
// a download: an unreachable, asleep, short, unreadable or differing
// candidate logs one line, the next one is tried, and after two copies the
// download goes to its sources.
//
// After a network download is verified, Keep queues it, and a background
// writer copies it into the archive, resuming its <hex>.partial there after
// an interruption, and renames it into place. A differently sized or refused
// managed entry is hashed before it moves to quarantine. With Keep
// a copy of new downloads here off, or with the listing holding the SHA-256
// under another name, ordinary downloads are not kept. A separately chosen
// copy keeps its own queue entry and does not change ordinary write-back.
//
// The setting, the listing and the write-back queue live in one state folder
// (UseState, StateFor). The Panel sets the folder and walks it; the download
// service in the runtime reads them, fills downloads and writes copies back.
package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// settingName is the state file that holds the folder.
const settingName = "download-archive.json"

// probeTimeout bounds a look at the archive: a sleeping share answers late
// or never, and a download must not wait for it.
var probeTimeout = 3 * time.Second

// writeAsync runs the write-back in the background. Tests run it in the
// calling goroutine.
var writeAsync = true

// state is the folder holding the setting, the listing and the write-back
// queue; nil or "" turns the archive off in this process.
var state atomic.Pointer[string]

var errNoState = errors.New("the download archive has no state folder in this process")

// UseState names the folder that keeps the archive's setting, listing and
// write-back queue. "" turns the archive off in this process.
func UseState(dir string) {
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	if old := state.Swap(&dir); old == nil || *old != dir {
		forgetIndex()
		chosenResults.Clear()
		chosenReader.Lock()
		chosenReader.completed = nil
		chosenReader.Unlock()
	}
}

// StateFor is the archive's state folder for a runtime: <runtimeState>\setup
// for a runtime started with its own state folder, else the account's
// OpenAbstractions\setup configuration folder. The Panel's Setup keeps its
// state in the same folder, so both processes read one setting.
func StateFor(runtimeState string) (string, error) {
	if runtimeState != "" {
		if !filepath.IsAbs(runtimeState) {
			return "", errors.New("the runtime's state folder must be an absolute path")
		}
		return filepath.Join(filepath.Clean(runtimeState), "setup"), nil
	}
	config, err := os.UserConfigDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(config, "OpenAbstractions", "setup"), nil
}

func stateDir() (string, error) {
	dir := state.Load()
	if dir == nil || *dir == "" {
		return "", errNoState
	}
	return *dir, nil
}

type setting struct {
	Folder string `json:"folder"`
	// Keep is Keep a copy of new downloads here; absent is on.
	Keep *bool `json:"keep,omitempty"`
}

func settingPath() (string, error) {
	dir, err := stateDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, settingName), nil
}

func validFolder(folder string) error {
	if len(folder) > 1024 || strings.ContainsFunc(folder, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		return errors.New("the download archive folder is not a valid path")
	}
	if !filepath.IsAbs(folder) {
		return errors.New("the download archive needs a full folder path, such as D:\\Archive or \\\\nas\\share\\archive")
	}
	if runtime.GOOS == "windows" {
		// Win32 drops a trailing dot or space from a name, so C:\... opens
		// C:\, and a colon past the volume names a stream or a device.
		rest := strings.ReplaceAll(folder[len(filepath.VolumeName(folder)):], "/", `\`)
		if strings.ContainsRune(rest, ':') {
			return errors.New("the download archive folder is not a valid path")
		}
		for _, part := range strings.Split(rest, `\`) {
			if part != "" && part != "." && part != ".." && strings.TrimRight(part, ". ") != part {
				return errors.New("a folder name in the download archive path cannot end in a dot or a space")
			}
		}
	}
	if devicePath(folder) {
		return errors.New("the download archive needs a folder on a disk or a share; a device path names no folder")
	}
	if driveRoot(folder) {
		return errors.New("the download archive needs a folder inside the drive, such as D:\\Archive")
	}
	return nil
}

// devicePath reports a path into a device namespace: the Win32 device and
// NT object prefixes (\\.\, \\?\, \??\) and a reserved DOS device name as
// any component on Windows, and /dev, /proc and /sys elsewhere.
func devicePath(folder string) bool {
	if runtime.GOOS != "windows" {
		clean := path.Clean(filepath.ToSlash(folder))
		for _, dir := range []string{"/dev", "/proc", "/sys"} {
			if clean == dir || strings.HasPrefix(clean, dir+"/") {
				return true
			}
		}
		return false
	}
	slashed := strings.ReplaceAll(folder, "/", `\`)
	for _, prefix := range []string{`\\.\`, `\\?\`, `\??\`} {
		if strings.HasPrefix(slashed, prefix) {
			return true
		}
	}
	// A share's pipe, mailslot and IPC namespaces are devices too.
	if rest, ok := strings.CutPrefix(slashed, `\\`); ok {
		if parts := strings.SplitN(rest, `\`, 3); len(parts) >= 2 {
			switch strings.ToUpper(parts[1]) {
			case "PIPE", "MAILSLOT", "IPC$":
				return true
			}
		}
	}
	for _, part := range strings.Split(slashed, `\`) {
		name := strings.ToUpper(part)
		if i := strings.IndexByte(name, '.'); i >= 0 {
			name = name[:i]
		}
		if reservedDeviceName(strings.TrimRight(name, " ")) {
			return true
		}
	}
	return false
}

// reservedDeviceName reports a DOS device name Windows resolves in any
// folder: CON, PRN, AUX, NUL, COM0..9, LPT0..9 (with the superscript digits)
// and the console and clock devices.
func reservedDeviceName(name string) bool {
	switch name {
	case "CON", "PRN", "AUX", "NUL", "CONIN$", "CONOUT$", "CLOCK$":
		return true
	}
	port, ok := strings.CutPrefix(name, "COM")
	if !ok {
		port, ok = strings.CutPrefix(name, "LPT")
	}
	if !ok {
		return false
	}
	switch port {
	case "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "¹", "²", "³":
		return true
	}
	return false
}

// driveRoot reports the root of a drive or of the file system, D:\ or /.
// A share's root, \\nas\share, is a folder the person chose and is valid.
func driveRoot(folder string) bool {
	clean := filepath.Clean(folder)
	if runtime.GOOS != "windows" {
		return clean == "/"
	}
	volume := filepath.VolumeName(clean)
	if len(volume) == 2 && volume[1] == ':' && (clean == volume || clean == volume+`\`) {
		return true
	}
	// An administrative share, \\host\C$, is that drive's root.
	if rest, ok := strings.CutPrefix(clean, `\\`); ok {
		parts := strings.Split(strings.TrimRight(rest, `\`), `\`)
		if len(parts) == 2 && len(parts[1]) == 2 && parts[1][1] == '$' && (parts[1][0]|0x20 >= 'a' && parts[1][0]|0x20 <= 'z') {
			return true
		}
	}
	return false
}

// CheckFolder answers the folder as the archive keeps it, with a mapped
// network drive spelled as its UNC path, or why it cannot be the archive:
// it is no full path, it is a device path, or it is a drive's root. It reads
// nothing in the folder.
func CheckFolder(folder string) (string, error) {
	folder = strings.TrimSpace(folder)
	if err := validFolder(folder); err != nil {
		return "", err
	}
	folder = filepath.Clean(universalName(filepath.Clean(folder)))
	if err := validFolder(folder); err != nil {
		return "", err
	}
	return folder, nil
}

func readSetting() setting {
	path, err := settingPath()
	if err != nil {
		return setting{}
	}
	s := readSettingFile(path)
	if s.Folder == "" {
		return setting{}
	}
	return s
}

func readSettingFile(path string) setting {
	raw, err := cas.ReadLimit(path, 4096)
	if err != nil || len(raw) == 0 {
		return setting{}
	}
	var s setting
	if json.Unmarshal(raw, &s) != nil {
		return setting{}
	}
	if s.Folder != "" && validFolder(s.Folder) == nil {
		s.Folder = filepath.Clean(s.Folder)
	} else {
		s.Folder = ""
	}
	return s
}

// folderSetting reads the person's download.archive_folder setting in a
// process that reads it through the config service (UseFolderSetting).
// Each reading answers by ctx, the caller's deadline.
type folderReader struct {
	read  func(context.Context) (string, bool)
	fresh func(context.Context) (string, bool)
}

func (r folderReader) value(ctx context.Context, fresh bool) (string, bool) {
	if fresh {
		return r.fresh(ctx)
	}
	return r.read(ctx)
}

// withoutDeadline adapts a reader that takes no context.
func withoutDeadline(read func() (string, bool)) func(context.Context) (string, bool) {
	if read == nil {
		return nil
	}
	return func(context.Context) (string, bool) { return read() }
}

var folderSetting atomic.Pointer[folderReader]

// UseFolderSetting makes read this process's source of the archive folder:
// the config@2 setting download.archive_folder (rec.ArchiveFolderSetting,
// architect ruling 2026-11-23, B3), "" when it is unset. read answers false
// when the setting cannot be read now. Folder then uses the state file,
// while write-back leaves pending work for a later pass. A readable setting
// updates the folder in the state file for other readers, such as a model
// provider or the command line. nil reads the state file alone.
func UseFolderSetting(read func() (string, bool)) {
	UseFreshFolderSetting(read, read)
}

// UseFreshFolderSetting supplies a live Config read for model archive
// admission and preserves the existing cached source for ordinary reads.
// UseFolderSettingContext is its form with readers that take the caller's
// deadline.
func UseFreshFolderSetting(read, fresh func() (string, bool)) {
	UseFolderSettingContext(withoutDeadline(read), withoutDeadline(fresh))
}

// UseFolderSettingContext makes read and fresh this process's source of the
// archive folder, with readers that answer by the caller's deadline. read
// serves ordinary reads and fresh serves model archive admission; a nil
// fresh is read. FolderContext and the archive's calls that carry a context
// pass theirs; the background write-back passes none. A nil read removes
// the source. release returns the process to the state file unless a later
// call has replaced this source. A runtime that stops calls it, so no
// reader of a stopped Config service outlives it (ruling 2026-12-06).
func UseFolderSettingContext(read, fresh func(context.Context) (string, bool)) (release func()) {
	if read == nil {
		folderSetting.Store(nil)
		return func() {}
	}
	if fresh == nil {
		fresh = read
	}
	source := &folderReader{read: read, fresh: fresh}
	folderSetting.Store(source)
	return func() { folderSetting.CompareAndSwap(source, nil) }
}

type accountFolderSource struct {
	state string
	folderReader
}

var accountFolderSetting atomic.Pointer[accountFolderSource]

// UseAccountFolderSetting supplies the account archive to an isolated
// runtime that has no folder of its own (DL-R61). Its queue stays in the
// runtime's state. Nil removes the inherited setting.
func UseAccountFolderSetting(state string, read func() (string, bool)) {
	UseFreshAccountFolderSetting(state, read, read)
}

// UseFreshAccountFolderSetting also refreshes the inherited account tier
// when a model's destination is selected. UseAccountFolderSettingContext is
// its form with readers that take the caller's deadline.
func UseFreshAccountFolderSetting(state string, read, fresh func() (string, bool)) {
	UseAccountFolderSettingContext(state, withoutDeadline(read), withoutDeadline(fresh))
}

// UseAccountFolderSettingContext is UseFreshAccountFolderSetting with
// readers that answer by the caller's deadline. A nil fresh is read, and a
// nil read removes the source. release removes this source unless a later
// call has replaced it.
func UseAccountFolderSettingContext(state string, read, fresh func(context.Context) (string, bool)) (release func()) {
	if read == nil {
		accountFolderSetting.Store(nil)
		return func() {}
	}
	if fresh == nil {
		fresh = read
	}
	source := &accountFolderSource{state: state, folderReader: folderReader{read: read, fresh: fresh}}
	accountFolderSetting.Store(source)
	return func() { accountFolderSetting.CompareAndSwap(source, nil) }
}

// projection remembers the last effective setting and whether it belongs
// in the runtime's own state file.
var projection struct {
	sync.Mutex
	folder  string
	persist bool
	done    bool
}

// refusedSettings keeps the setting values already logged as refused.
var refusedSettings sync.Map

// Folder is the download archive folder the person set, or "".
func Folder() string { return FolderContext(context.Background()) }

// FolderContext is Folder with the setting read by ctx's deadline. A
// reading ctx ends first answers the state file's folder.
func FolderContext(ctx context.Context) string {
	if folder, known := currentFolderContext(ctx); known {
		return folder
	}
	return readSetting().Folder
}

// currentFolder distinguishes an unavailable Config read from a known
// setting. Write-back needs that distinction before changing queued work.
func currentFolder() (string, bool) { return currentFolderContext(context.Background()) }

func currentFolderContext(ctx context.Context) (string, bool) {
	folder, known, _ := readFolderSource(ctx, false)
	return folder, known
}

// currentFolderSource keeps the matching Keep preference source with the
// folder decision. A temporarily unreadable setting is distinct from unset.
func currentFolderSource() (string, bool, *accountFolderSource) {
	return readFolderSource(context.Background(), false)
}

func freshModelFolder() (string, bool, *accountFolderSource) {
	return readFolderSource(context.Background(), true)
}

func readFolderSource(ctx context.Context, fresh bool) (string, bool, *accountFolderSource) {
	read := folderSetting.Load()
	if read == nil {
		settingReadable()
		return readSetting().Folder, true, nil
	}
	folder, known := read.value(ctx, fresh)
	if !known {
		return "", false, nil
	}
	if account := accountFolderSetting.Load(); account != nil && strings.TrimSpace(folder) == "" {
		folder, known = account.value(ctx, fresh)
		if !known {
			return "", false, nil
		}
		settingReadable()
		return projectFolder(folder, false), true, account
	}
	settingReadable()
	return projectFolder(folder, true), true, nil
}

// projectFolder validates the selected folder and projects the runtime's
// own setting. An inherited folder stays out of the state file so a later
// start cannot import it as this runtime's own folder.
func projectFolder(folder string, persist bool) string {
	folder = strings.TrimSpace(folder)
	if folder != "" {
		if err := validFolder(folder); err != nil {
			if _, seen := refusedSettings.LoadOrStore(folder, true); !seen {
				logf("ignored the download archive setting: %v", err)
			}
			folder = ""
		} else {
			folder = filepath.Clean(folder)
		}
	}
	projection.Lock()
	same := projection.done && projection.folder == folder && projection.persist == persist
	projection.folder, projection.persist, projection.done = folder, persist, true
	projection.Unlock()
	if !same && (!persist || readSetting().Folder != folder) {
		if _, err := stateDir(); err == nil {
			if persist {
				if err := saveFolder(context.Background(), folder); err != nil {
					logf("could not keep the download archive folder in its state file: %v", err)
				}
			}
			discardOtherChosenFolders(folder)
		}
	}
	return folder
}

// KeepCopies is Keep a copy of new downloads here: on unless the person
// turned it off.
func KeepCopies() bool {
	if account, read := accountFolderSetting.Load(), folderSetting.Load(); account != nil && read != nil {
		folder, known := read.read(context.Background())
		if !known {
			return false
		}
		if strings.TrimSpace(folder) == "" {
			return keepFrom(account)
		}
	}
	return keepFrom(nil)
}

func keepFrom(account *accountFolderSource) bool {
	var s setting
	if account == nil {
		s = readSetting()
	} else {
		s = readSettingFile(filepath.Join(account.state, settingName))
	}
	return s.Keep == nil || *s.Keep
}

// changeSetting edits the stored setting through cas.
func changeSetting(ctx context.Context, edit func(*setting)) error {
	path, err := settingPath()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	return cas.ChangeLimitContext(ctx, path, 4096, func(raw []byte) ([]byte, error) {
		var s setting
		if len(raw) > 0 && json.Unmarshal(raw, &s) != nil {
			s = setting{}
		}
		edit(&s)
		return json.Marshal(s)
	})
}

// SetFolder saves the download archive folder; "" stops using one. A mapped
// network drive is saved as its UNC path. Saving makes no request to the
// folder. Another folder, or none, deletes the stored listing. If a folder
// callback is set, its current setting decides whether the folder is off.
func SetFolder(ctx context.Context, folder string) error {
	if err := saveFolder(ctx, strings.TrimSpace(folder)); err != nil {
		return err
	}
	folder, known := currentFolder()
	if known {
		discardOtherChosenFolders(folder)
	}
	dropQueueWhenOff(folder, known)
	return nil
}

// saveFolder persists one observed folder without reading Config again or
// deciding whether to discard the queue.
func saveFolder(ctx context.Context, folder string) error {
	if folder != "" {
		checked, err := CheckFolder(folder)
		if err != nil {
			return err
		}
		folder = checked
	}
	before := readSetting().Folder
	if err := changeSetting(ctx, func(s *setting) { s.Folder = folder }); err != nil {
		return err
	}
	if folder != before {
		removeIndex()
		renewAll()
	}
	return nil
}

// SetKeep saves Keep a copy of new downloads here. Off drops ordinary
// write-back; it does not stop copies the person chose separately.
func SetKeep(ctx context.Context, keep bool) error {
	if err := changeSetting(ctx, func(s *setting) {
		s.Keep = nil
		if !keep {
			s.Keep = &keep
		}
	}); err != nil {
		return err
	}
	if keep {
		folder, known := currentFolder()
		dropQueueWhenOff(folder, known)
	} else {
		dropWriteBackQueue()
	}
	return nil
}

// Reachable reports whether the folder answers within the probe bound.
func Reachable(folder string) bool {
	info, err := statWithin(context.Background(), folder)
	return err == nil && info.IsDir()
}

var errSlow = errors.New("the download archive did not answer in time")

// quietUntil holds the time before which a folder that did not answer is
// not asked again, so a sleeping share costs one probe per minute.
var quietUntil sync.Map

const quietFor = time.Minute

func quiet(folder string) bool {
	until, ok := quietUntil.Load(folder)
	return ok && time.Now().Before(until.(time.Time))
}

func silence(folder string) {
	quietUntil.Store(folder, time.Now().Add(quietFor))
	logf("skipped %s: the folder did not answer in time", folder)
}

// statWithin is os.Stat bounded by the probe bound and ctx.
func statWithin(ctx context.Context, path string) (os.FileInfo, error) {
	return probeWithin(ctx, os.Stat, path)
}

// errLink marks a junction or symbolic link inside the archive.
var errLink = errors.New("it is a link, which the download archive does not follow")

// refuseLinks returns errLink when any of paths is a reparse point
// (junction or symbolic link). A missing path passes.
func refuseLinks(ctx context.Context, paths ...string) error {
	for _, path := range paths {
		info, err := probeWithin(ctx, os.Lstat, path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if info.Mode()&(os.ModeSymlink|os.ModeIrregular) != 0 {
			return fmt.Errorf("%s: %w", path, errLink)
		}
	}
	return nil
}

// probeWithin runs stat bounded by probeTimeout, or by ctx's deadline when
// that comes first: the caller's deadline is the archive's too.
func probeWithin(ctx context.Context, stat func(string) (os.FileInfo, error), path string) (os.FileInfo, error) {
	type result struct {
		info os.FileInfo
		err  error
	}
	done := make(chan result, 1)
	go func() {
		info, err := stat(path)
		done <- result{info, err}
	}()
	timer := time.NewTimer(probeTimeout)
	defer timer.Stop()
	select {
	case r := <-done:
		return r.info, r.err
	case <-timer.C:
	case <-ctx.Done():
	}
	awaitFolderAnswer()
	goBackground(func() {
		<-done
		folderAnswered()
	})
	return nil, errSlow
}

// folderStat reads the archive folder before a write-back copy; tests
// replace it.
var folderStat = os.Stat

// archiveFolderSlow marks a write-back that stopped on a folder that did not
// answer in time. The late answer of that probe, or of any later one,
// resumes it.
var archiveFolderSlow atomic.Bool

// awaitFolderAnswer marks a probe that did not answer in time, before its
// late answer can arrive.
func awaitFolderAnswer() {
	if !archiveFolderSlow.Swap(true) {
		logf("archive write-back waits for the folder to answer")
	}
}

// folderAnswered resumes a write-back that waits for the folder.
func folderAnswered() {
	if archiveFolderSlow.CompareAndSwap(true, false) {
		logf("archive write-back resumes: the folder answered")
		resumeWriteBack()
	}
}

// logf writes the archive's log lines; tests may replace it.
var logf = func(format string, args ...any) {
	log.Printf("download archive: "+format, args...)
}

func validSHA256Hex(s string) bool {
	return contentdigest.Valid(contentdigest.Prefix + s)
}

func normalizeSHA256Hex(s string) string {
	if len(s) != hex.EncodedLen(sha256.Size) {
		return ""
	}
	return contentdigest.Normalize(s)
}

// Want is a download the archive may serve: its SHA-256 as hex, and its
// size, zero when unknown. A download of unknown size is found only by its
// content name, a recorded SHA-256 or the hex in a file's name.
type Want struct {
	SHA256 string
	Bytes  int64
}

func (w Want) hex() string { return normalizeSHA256Hex(w.SHA256) }

// sizeFits reports whether a file of size can hold w.
func (w Want) sizeFits(size int64) bool { return w.Bytes <= 0 || size == w.Bytes }

// errBadDigest refuses a path for anything but a lowercase 64-hex SHA-256.
var errBadDigest = errors.New("the download archive names files only by a lowercase 64-hex SHA-256")

// entryPath is <folder>\sha256\<sha>. Every archive path OA writes or
// moves is built here, from a validated digest and the person's folder.
func entryPath(folder, sha string) (string, error) {
	if !validSHA256Hex(sha) {
		return "", errBadDigest
	}
	return filepath.Join(folder, "sha256", sha), nil
}

// badPath is <folder>\sha256\.bad\<sha>, where an entry whose bytes differ
// from its name is moved. The walk never lists names that begin with a dot.
func badPath(folder, sha string) (string, error) {
	if !validSHA256Hex(sha) {
		return "", errBadDigest
	}
	return filepath.Join(folder, "sha256", ".bad", sha), nil
}

// quarantine moves OA's content-name entry for sha, whose bytes have been
// proved to differ from its name, to sha256\.bad\<sha>, so the next
// write-back can put the right bytes there. An occupied destination or an
// uncertain occurrence leaves the source in place.
func quarantine(ctx context.Context, folder, sha, occurrence string, cause error, checkSetting func() error) error {
	entry, err := entryPath(folder, sha)
	if err != nil {
		return err
	}
	bad, _ := badPath(folder, sha)
	rejected.Store(entry, struct{}{})
	if beforeQuarantine != nil {
		beforeQuarantine()
	}
	if checkSetting != nil {
		err = checkSetting()
	} else if Folder() != folder {
		err = errStopped
	}
	if err == nil {
		err = retireArchiveMemberWhile(ctx, folder, sha, occurrence, checkSetting)
	}
	if err != nil {
		if !errors.Is(err, errFolderUnreadable) {
			logf("skipped %s: %v; it stays in place: %v", entry, cause, err)
		}
		return err
	}
	logf("moved %s to %s: %v", entry, bad, cause)
	return nil
}

var errArchiveOccurrence = errors.New("the checked archive member occurrence could not be held")
var beforeQuarantine func()

func retireArchiveMember(ctx context.Context, folder, sha, occurrence string) error {
	return retireArchiveMemberWhile(ctx, folder, sha, occurrence, nil)
}

func retireArchiveMemberWhile(ctx context.Context, folder, sha, occurrence string, checkSetting func() error) error {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	held := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- retireHeldArchiveMember(ctx, folder, sha, occurrence, func() error {
			if checkSetting == nil && Folder() != folder {
				return errStopped
			}
			select {
			case held <- struct{}{}:
				if checkSetting != nil {
					if err := checkSetting(); err != nil {
						return err
					}
				}
				return ctx.Err()
			case <-ctx.Done():
				return errSlow
			}
		})
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return errSlow
	case <-held:
		// Native custody is established. Wait for the one admitted rename's
		// answer before saying whether the archive member moved.
		return <-done
	}
}

// A cancelled foreground proof keeps its slot until the held work returns.
// The background writer already serializes its own attempts.
var foregroundArchiveHash = make(chan struct{}, 1)

// archiveProofWork owns the foreground proof's held file and any native
// operation that can outlive its bounded result.
type archiveProofWork struct {
	pending sync.WaitGroup
	held    *restoreFile
	sidecar *restoreFile
}

func (work *archiveProofWork) dispose() {
	// Start the close even when a read is outstanding. The slot accounts for
	// both the close and the read until they have each returned.
	if work.held != nil {
		_ = work.held.Close()
	}
	if work.sidecar != nil {
		_ = work.sidecar.Close()
	}
	work.pending.Wait()
}

type archiveProofReader struct {
	work   *archiveProofWork
	source io.Reader
	waiter stallFile
}

func (r *archiveProofReader) Read(p []byte) (int, error) {
	if r.waiter.stalled.Load() {
		return 0, errStalled
	}
	buf := make([]byte, len(p))
	r.work.pending.Add(1)
	n, err := r.waiter.wait(func() (int, error) {
		defer r.work.pending.Done()
		return r.source.Read(buf)
	})
	copy(p, buf[:n])
	return n, err
}

func currentCorruptMember(ctx context.Context, folder, sha, expected string) (string, error) {
	if ctx.Done() == nil {
		return measureCorruptMember(ctx, folder, sha, expected, nil)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	select {
	case foregroundArchiveHash <- struct{}{}:
	default:
		return "", errSlow
	}
	type result struct {
		key string
		err error
	}
	done := make(chan result, 1)
	go func() {
		var work archiveProofWork
		key, err := measureCorruptMember(ctx, folder, sha, expected, &work)
		answer := result{key, err}
		abandoned := errors.Is(err, errSlow) || errors.Is(err, errStalled)
		if abandoned {
			// The caller can fall through on the individual I/O bound while
			// the slot remains held through native disposal.
			done <- answer
		}
		work.dispose()
		<-foregroundArchiveHash
		if !abandoned {
			done <- answer
		}
	}()
	select {
	case answer := <-done:
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return answer.key, answer.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// An expected occurrence, when known, prevents verification of a different
// file than the one the caller observed.
func measureCorruptMember(ctx context.Context, folder, sha, expected string, work *archiveProofWork) (string, error) {
	member := "sha256/" + sha
	held, info, key, err := openArchiveMemberOwned(ctx, folder, member, true, probeTimeout, work)
	if err != nil {
		return "", err
	}
	readStalled := false
	if work != nil {
		work.held = held
	} else {
		defer func() {
			if readStalled {
				go held.Close()
			} else {
				_ = held.Close()
			}
		}()
	}
	if !info.Mode().IsRegular() || (expected != "" && key != expected) {
		return "", errArchiveOccurrence
	}
	var hashReader io.Reader
	if work == nil {
		hashReader = archiveMemberHashReader(&stallFile{f: held.File})
	} else {
		hashReader = &archiveProofReader{work: work, source: archiveMemberHashReader(held.File)}
	}
	actual, err := hashArchiveMember(ctx, hashReader, info.Size())
	readStalled = errors.Is(err, errStalled)
	if err != nil {
		return "", err
	}
	if actual == sha {
		return "", nil
	}
	_, _, after, err := openArchiveMemberOwned(ctx, folder, member, false, probeTimeout, work)
	if err != nil || after != key {
		return "", errors.Join(err, errArchiveOccurrence)
	}
	return key, nil
}

// hashArchiveMember verifies the initial size, including EOF at its end.
// A progressing background proof uses per-read stalls and no metadata timer
// as the deadline for the whole content hash.
func hashArchiveMember(ctx context.Context, source io.Reader, size int64) (string, error) {
	reader := readerContext{ctx, source}
	sum := sha256.New()
	n, err := io.Copy(sum, io.LimitReader(reader, size))
	if err != nil || n != size {
		return "", errors.Join(err, errArchiveOccurrence)
	}
	var extra [1]byte
	if _, err := io.ReadFull(reader, extra[:]); !errors.Is(err, io.EOF) {
		if err == nil {
			return "", errArchiveOccurrence
		}
		return "", errors.Join(err, errArchiveOccurrence)
	}
	if err := ctx.Err(); err != nil {
		return "", errors.Join(err, errArchiveOccurrence)
	}
	return hex.EncodeToString(sum.Sum(nil)), nil
}

// archiveMemberHashReader lets tests pace the existing held-member hash reads.
var archiveMemberHashReader = func(r io.Reader) io.Reader { return r }

// rejected holds entries whose bytes or reads failed in this process.
var rejected sync.Map

func reject(entry string, cause error) {
	rejected.Store(entry, struct{}{})
	logf("skipped %s: %v", entry, cause)
}

// Fill copies an archive file whose SHA-256 is w's into dst, hashing every
// byte, and reports the bytes it holds and whether dst now holds exactly the
// wanted file. It tries the content name and the stored listing's
// candidates; with none listed and a listing older than ten minutes it
// lists the folder first, within ctx. A failed or differing copy logs one
// line and moves to the next candidate; after two copies in this process
// the download goes to its sources. A partial dst left by an earlier
// process is rehashed and continued. Fill removes dst after a failed copy,
// except when ctx ends.
func Fill(ctx context.Context, w Want, dst string, progress func(done, total int64)) (int64, bool) {
	n, ok, _ := FillAllowed(ctx, w, dst, nil, progress)
	return n, ok
}

// FillAllowed is Fill taking only a candidate whose provenance allow
// accepts, and returning the provenance of the one it filled from (DL-R54).
// OA's content-name entry carries the bounds its sidecar names; one without
// a sidecar, and every file of the person's own, is open. An entry whose
// sidecar cannot be read is taken by nobody, with one log line. A candidate
// allow refuses is passed over as if it were not there: no copy, no count and
// no log line. A nil allow accepts every bound.
func FillAllowed(ctx context.Context, w Want, dst string, allow func([]provenance.Bound) bool, progress func(done, total int64)) (int64, bool, []provenance.Bound) {
	n, ok, bounds := fillFrom(ctx, w, dst, allow, nil, false, progress)
	if !ok {
		return n, ok, nil
	}
	return n, ok, bounds
}

// FillResume is FillAllowed for a download that keeps what it copied
// (download DL-R57). Bytes already in dst, from an earlier copy or from the
// download's own sources, are rehashed and continued. opening is told each
// candidate's provenance before its first byte is copied, and a candidate it
// refuses is not copied. A copy that stalls or fails to read leaves dst in
// place for the sources to continue; only differing bytes are removed. The
// bounds returned are those of every candidate that copied into dst, filled
// or not: a superset of where dst's bytes came from.
func FillResume(ctx context.Context, w Want, dst string, allow func([]provenance.Bound) bool, opening func([]provenance.Bound) error, progress func(done, total int64)) (int64, bool, []provenance.Bound) {
	return fillFrom(ctx, w, dst, allow, opening, true, progress)
}

func fillFrom(ctx context.Context, w Want, dst string, allow func([]provenance.Bound) bool, opening func([]provenance.Bound) error, keep bool, progress func(done, total int64)) (int64, bool, []provenance.Bound) {
	sha := w.hex()
	folder := FolderContext(ctx)
	if folder == "" || !validSHA256Hex(sha) || copiesLeft(sha) == 0 || ctx.Err() != nil {
		return 0, false, nil
	}
	bounds := map[string][]provenance.Bound{}
	// admitted keeps the candidates this download may take, before any is
	// counted or copied, so a refused one changes nothing that follows.
	admitted := func(found []candidate) ([]candidate, bool) {
		var out []candidate
		skippedManaged := false
		for _, c := range found {
			var b []provenance.Bound
			managed := strings.EqualFold(c.relative, "sha256/"+sha)
			if managed {
				got, _, err := readSidecar(ctx, folder, sha)
				if err != nil {
					if !errors.Is(err, errUnreadableProvenance) {
						err = fmt.Errorf("%w: %v", errUnreadableProvenance, err)
					}
					logf("skipped %s: %v", c.path, err)
					continue
				}
				b = got
			}
			if allow != nil && !allow(b) {
				continue
			}
			if managed && !w.sizeFits(c.info.Size()) {
				// Confirm the content name without changing this job's partial.
				checkCtx, cancel := context.WithTimeout(ctx, stallLimit)
				key, err := currentCorruptMember(checkCtx, folder, sha, c.key)
				cancel()
				if err == nil && key != "" {
					_ = quarantine(ctx, folder, sha, key, errDiffers, nil)
				} else {
					logf("skipped %s: %v", c.path, errors.Join(errSizeDiffers, err))
				}
				skippedManaged = true
				continue
			}
			bounds[c.relative] = b
			out = append(out, c)
		}
		return out, skippedManaged
	}
	found, skipManaged := scanSources(ctx, folder, w, copiesLeft(sha), false)
	found, skippedSize := admitted(found)
	skipManaged = skipManaged || skippedSize
	if len(found) == 0 && ctx.Err() == nil && !quiet(folder) {
		// A walk runs only in a folder that answers the probe now.
		if info, err := statWithin(ctx, folder); errors.Is(err, errSlow) {
			silence(folder)
			return 0, false, nil
		} else if err != nil || !info.IsDir() {
			return 0, false, nil
		}
		if done := LookFor([]Want{w}); done != nil {
			select {
			case <-done:
			case <-ctx.Done():
				return 0, false, nil
			}
			// A new listing clears global rejections. This Fill still
			// excludes the managed member it rejected before the walk.
			found, _ = scanSources(ctx, folder, w, copiesLeft(sha), skipManaged)
			found, _ = admitted(found)
		}
	}
	var copied []provenance.Bound
	for _, source := range found {
		if copiesLeft(sha) == 0 {
			break
		}
		if opening != nil {
			if err := opening(bounds[source.relative]); err != nil {
				continue
			}
		}
		copied = provenance.Canonical(append(copied, bounds[source.relative]...))
		countCopy(sha)
		size := w.Bytes
		if size <= 0 {
			size = source.info.Size()
		}
		open := func() (entryFile, error) {
			held, _, key, err := openArchiveMember(ctx, folder, source.relative, true, stallLimit)
			if err != nil {
				return nil, err
			}
			if key != source.key {
				return nil, errors.Join(errors.New("archive member changed before reading"), held.Close())
			}
			return archiveRead(held), nil
		}
		computed, err := copyArchiveEntryKeeping(ctx, open, dst, sha, size, func(done int64) {
			if progress != nil {
				progress(done, size)
			}
		}, nil, keep)
		if ctx.Err() != nil {
			return 0, false, copied
		}
		// The hash holds for the file's size and time only when the copy saw
		// them unchanged.
		if computed != "" {
			_, after, key, statErr := openArchiveMember(ctx, folder, source.relative, false, probeTimeout)
			if statErr == nil && key == source.key && after.Size() == source.info.Size() &&
				after.ModTime().Equal(source.info.ModTime()) {
				recordHash(folder, source.relative, source.info, computed)
			}
		}
		if err == nil {
			// Only failed copies count against the download's next fill.
			renew(sha)
			logf("served %s from %s", sha, source.path)
			if keep {
				return size, true, copied
			}
			return size, true, bounds[source.relative]
		}
		if source.relative == "sha256/"+sha && errors.Is(err, errDiffers) {
			if computed != "" && computed != sha {
				_ = quarantine(ctx, folder, sha, source.key, err, nil)
			} else {
				logf("skipped %s: %v", source.path, err)
			}
			continue
		}
		reject(source.path, err)
	}
	if len(found) > 0 && copiesLeft(sha) == 0 {
		giveUp(sha)
		logf("%s has no candidate left; it downloads", sha)
	}
	return 0, false, copied
}

// errDiffers marks a copy whose size or SHA-256 differs.
var errDiffers = errors.New("its bytes differ from the wanted SHA-256")

// errSizeDiffers marks a content-name entry whose size differs from the
// download.
var errSizeDiffers = errors.New("its size differs from the wanted download")

// copyArchiveEntry copies an archive member into dst, hashing every byte. Bytes already
// in dst are rehashed locally and continued; when the continued copy
// differs it is copied again from the start, since dst may hold another
// file's bytes. Reads run ahead of the hash and the local write
// (aheadReader); a read that moves nothing for stallLimit fails the copy.
// Any failure except cancellation removes dst. computed is the SHA-256 of
// the whole entry when this call read all of it from the start, else "".
func copyArchiveEntry(ctx context.Context, open func() (entryFile, error), dst, sha string, bytes int64, progress func(int64), check func(entryFile) bool) (computed string, err error) {
	return copyArchiveEntryKeeping(ctx, open, dst, sha, bytes, progress, check, false)
}

// copyArchiveEntryKeeping is copyArchiveEntry that, with keep, leaves dst in
// place after a failure other than differing bytes: the bytes it holds are a
// prefix the download continues from another candidate or from its sources,
// and the digest over the whole file decides (download DL-R57).
func copyArchiveEntryKeeping(ctx context.Context, open func() (entryFile, error), dst, sha string, bytes int64, progress func(int64), check func(entryFile) bool, keep bool) (computed string, err error) {
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return "", err
	}
	mode := os.O_RDWR | os.O_CREATE
	if check != nil {
		// A bound restore verifies every byte of this selected file, including
		// any prefix an interrupted transfer could have kept.
		mode |= os.O_TRUNC
	}
	out, err := os.OpenFile(dst, mode, 0600)
	if err != nil {
		return "", err
	}
	defer func() {
		if out != nil {
			out.Close()
		}
		if err != nil && ctx.Err() == nil && (!keep || errors.Is(err, errDiffers)) {
			os.Remove(dst)
		}
	}()
	h := sha256.New()
	offset, err := io.Copy(h, readerContext{ctx, out})
	if err != nil {
		return "", err
	}
	restart := func() error {
		if err := out.Truncate(0); err != nil {
			return err
		}
		if _, err := out.Seek(0, io.SeekStart); err != nil {
			return err
		}
		h.Reset()
		offset = 0
		return nil
	}
	if offset > bytes {
		if err := restart(); err != nil {
			return "", err
		}
	}
	in, err := open()
	if err != nil {
		return "", err
	}
	var reads sync.WaitGroup
	defer func() {
		// Windows Close can block indefinitely if it races a pending ReadAt.
		// The cleanup owns the input until every speculative read has returned.
		done := make(chan struct{})
		go func() {
			reads.Wait()
			in.Close()
			close(done)
		}()
		if errors.Is(err, errStalled) || ctx.Err() != nil {
			return
		}
		timer := time.NewTimer(stallLimit)
		defer timer.Stop()
		select {
		case <-done:
		case <-ctx.Done():
			computed, err = "", ctx.Err()
		case <-timer.C:
			computed, err = "", errStalled
		}
	}()
	for {
		counted := &progressCounter{done: offset, report: progress}
		source := newAheadReader(ctx, in, offset, &reads)
		remaining := bytes - offset
		n, err := io.CopyBuffer(io.MultiWriter(out, h, counted), io.LimitReader(source, remaining), make([]byte, readSize))
		if err != nil {
			return "", err
		}
		// Probe for a longer source without writing its overflow byte.
		atEnd := false
		if n == remaining {
			var extra [1]byte
			_, err := io.ReadFull(source, extra[:])
			if err != nil && err != io.EOF {
				return "", err
			}
			atEnd = err == io.EOF
		}
		sum := hex.EncodeToString(h.Sum(nil))
		if offset == 0 && atEnd {
			computed = sum
		}
		if atEnd && sum == sha {
			break
		}
		if offset == 0 {
			return computed, errDiffers
		}
		if err := restart(); err != nil {
			return "", err
		}
	}
	if err := out.Sync(); err != nil {
		return computed, err
	}
	if check != nil && !check(in) {
		return "", errDiffers
	}
	closeErr := out.Close()
	out = nil
	return computed, closeErr
}

// progressEvery spaces Fill's progress reports, from which the caller renews
// its lease and records progress.
var progressEvery = 250 * time.Millisecond

// progressCounter reports the bytes copied at most once per progressEvery,
// the first chunk at once.
type progressCounter struct {
	done   int64
	last   time.Time
	report func(int64)
}

func (c *progressCounter) Write(p []byte) (int, error) {
	c.done += int64(len(p))
	if c.report != nil && time.Since(c.last) >= progressEvery {
		c.last = time.Now()
		c.report(c.done)
	}
	return len(p), nil
}

type readerContext struct {
	ctx context.Context
	r   io.Reader
}

func (r readerContext) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

// keepMinBytes is the smallest download the archive keeps a copy of: the
// archive holds models (architect ruling of 2026-11-11, DL-R44).
var keepMinBytes int64 = 50 << 20

// Keep is KeepFor with no app named.
func Keep(source, sha string) { KeepFor(source, sha, "") }

// KeepFor queues a verified local file of at least 50 MB for the archive
// by its name and starts the write-back; app names the program whose
// download it was, for the bytes-written count. The file must keep its
// bytes until the copy is written; a file gone or changed by then leaves
// the queue. Its caller states the bytes are open: they are queued with an
// open provenance (DL-R54). A copy queued with no provenance at all, as an
// earlier runtime queued it, is dropped by the write-back.
func KeepFor(source, sha, app string) { keepQueued(source, sha, app, nil, true) }

// KeepBoundedFor is KeepFor with the provenance of the file's bytes, which
// the write-back puts beside the entry before the entry itself (DL-R54).
func KeepBoundedFor(source, sha, app string, bounds []provenance.Bound) {
	keepQueued(source, sha, app, bounds, true)
}

// ChosenState reports the state and byte progress of a copy the person chose.
// State is in_archive, copying, waiting, no_room or no_archive. A partial
// counts toward progress, never toward in_archive.
type ChosenState struct {
	State       string
	Done, Total int64
}

// KeepChosen queues a verified local file with its recorded provenance. Use
// an empty, non-nil bounds list for a file recorded as open. An empty source
// reads the digest's state and resumes a pending copy. This does not depend
// on the ordinary Keep setting or queue limits.
func KeepChosen(source, sha string, bounds []provenance.Bound) (ChosenState, error) {
	return keepChosen(source, sha, bounds, false)
}

// keepChosen is KeepChosen; a keepRule copy is dropped at write time while
// Keep a copy of new downloads is off.
func keepChosen(source, sha string, bounds []provenance.Bound, keepRule bool) (ChosenState, error) {
	if !validSHA256Hex(sha) {
		return ChosenState{}, errBadDigest
	}
	folder, known := currentFolder()
	if !known {
		return ChosenState{}, errFolderUnreadable
	}
	if folder == "" {
		return ChosenState{State: "no_archive"}, nil
	}
	queue, err := queueDir()
	if err != nil {
		return ChosenState{}, err
	}
	if source != "" {
		if bounds == nil || provenance.Check(bounds) != nil {
			logf("not kept %s: %v", sha, errUnreadableProvenance)
			return ChosenState{}, errUnreadableProvenance
		}
		if err := queueChosen(queue, folder, sha, source, bounds, keepRule); err != nil {
			return ChosenState{}, err
		}
	}
	return chosenState(queue, folder, sha)
}

func keepQueued(source, sha, app string, bounds []provenance.Bound, bounded bool) {
	if !validSHA256Hex(sha) {
		return
	}
	folder, known := currentFolder()
	if !known {
		folder = readSetting().Folder
	}
	if folder == "" || !KeepCopies() {
		return
	}
	if info, err := os.Stat(source); err != nil || !info.Mode().IsRegular() || info.Size() < keepMinBytes {
		return
	}
	queue, err := queueDir()
	if err != nil {
		return
	}
	if err := os.MkdirAll(queue, 0700); err != nil {
		logf("not kept %s: %v", sha, err)
		return
	}
	queued, err := queueVerifiedCopy(queue, sha, source, app, bounds, bounded, known)
	if err != nil {
		logf("not kept %s: %v", sha, err)
		return
	}
	if queued {
		ResumeWrites()
	}
}

var enqueueMu sync.Mutex

func queueVerifiedCopy(queue, sha, source, app string, bounds []provenance.Bound, bounded, known bool) (bool, error) {
	enqueueMu.Lock()
	defer enqueueMu.Unlock()
	pending := filepath.Join(queue, sha)
	if !known {
		// With the setting unreadable, only a new entry can be queued.
		// Preserve an earlier copy and any metadata from an interrupted enqueue.
		for _, suffix := range []string{"", ".source", ".app", ".at", queueBoundSuffix, queueBoundSuffix + ".partial"} {
			if _, err := os.Lstat(pending + suffix); !errors.Is(err, os.ErrNotExist) {
				return false, err
			}
		}
	}
	// The provenance is queued before the copy is, so no copy is ever
	// written without it.
	if bounded {
		if err := queueBound(pending, bounds); err != nil {
			return false, err
		}
	}
	if _, err := os.Lstat(pending); errors.Is(err, os.ErrNotExist) {
		if err := os.WriteFile(pending+".source", []byte(source), 0600); err != nil {
			return false, err
		}
	}
	if app = cleanApp(app); app != "" {
		os.WriteFile(pending+".app", []byte(app), 0600)
	}
	stampQueued(queue, sha)
	return true, nil
}

// cleanApp is app as the bytes-written count keeps it: printable and at
// most 256 bytes, else "".
func cleanApp(app string) string {
	if len(app) > 256 || strings.ContainsFunc(app, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		return ""
	}
	return app
}

type writer struct {
	mu             sync.Mutex
	running, again bool
}

var writes writer

// ResumeWrites starts the archive write-back for queued downloads. The
// download service calls it when it starts and with every download; a
// queued copy resumes where it stopped.
func ResumeWrites() { resumeWrites() }

// resumeWrites reports whether this caller ran the writer to settlement.
func resumeWrites() bool {
	w := &writes
	w.mu.Lock()
	if w.running {
		w.again = true
		w.mu.Unlock()
		return false
	}
	w.running = true
	w.mu.Unlock()
	if writeAsync {
		goBackground(w.run)
		return false
	}
	w.run()
	return true
}

func (w *writer) run() {
	for {
		release := hold()
		writeQueued()
		release()
		w.mu.Lock()
		if !w.again {
			w.running = false
			w.mu.Unlock()
			return
		}
		w.again = false
		w.mu.Unlock()
	}
}

// dropQueueWhenOff clears ordinary write-back when no archive is set or
// Keep a copy of new downloads here is off.
func dropQueueWhenOff(folder string, known bool) {
	if !known || folder != "" && KeepCopies() {
		return
	}
	dropWriteBackQueue()
}

func dropWriteBackQueue() {
	queue, err := queueDir()
	if err != nil {
		return
	}
	for _, item := range readQueue(queue) {
		if item.chosen == nil {
			removeQueued(queue, item)
		}
	}
}

// archiveFolderUnavailable marks a write-back that paused on an
// unreadable setting. The next reading that succeeds resumes it: a Config
// change, a download, a Panel read or any other archive event reads the
// setting. The pending copies stay queued meanwhile.
var archiveFolderUnavailable atomic.Bool

// pauseWriteBack records a write-back stopped by an unreadable setting,
// with one log line per pause.
func pauseWriteBack() {
	if !archiveFolderUnavailable.Swap(true) {
		logf("archive write-back paused: %v", errFolderUnreadable)
	}
}

// settingReadable resumes a paused write-back. A running writer makes
// one more pass. Otherwise the writer starts on its own goroutine: the
// reader may hold the queue's or the observer's lock.
func settingReadable() {
	retryDeferredMembers()
	if !archiveFolderUnavailable.CompareAndSwap(true, false) {
		return
	}
	logf("archive write-back resumes: the download archive folder setting was read")
	resumeWriteBack()
}

// resumeWriteBack makes a running writer take one more pass, or starts the
// writer on its own goroutine: the caller may hold the queue's or the
// observer's lock.
func resumeWriteBack() {
	w := &writes
	w.mu.Lock()
	if w.running {
		w.again = true
		w.mu.Unlock()
		return
	}
	w.running = true
	w.mu.Unlock()
	settled := resumedAfterRead
	goBackground(func() {
		w.run()
		if settled != nil {
			settled()
		}
	})
}

// background counts the archive's goroutines that outlive the call that
// started them: write-back runs and the late answers of folder probes.
var background = struct {
	sync.Mutex
	n    int
	idle sync.Cond
}{}

func init() { background.idle.L = &background.Mutex }

// goBackground runs f on its own goroutine and counts it in background.
func goBackground(f func()) {
	background.Lock()
	background.n++
	background.Unlock()
	go func() {
		defer func() {
			background.Lock()
			background.n--
			if background.n == 0 {
				background.idle.Broadcast()
			}
			background.Unlock()
		}()
		f()
	}()
}

// settleBackground returns once no goroutine goBackground started runs.
func settleBackground() {
	background.Lock()
	for background.n > 0 {
		background.idle.Wait()
	}
	background.Unlock()
}

// resumedAfterRead lets tests see a resumed writer settle when the
// write-back runs in its caller's goroutine.
var resumedAfterRead func()

// writeQueued copies each queued file into the archive, oldest first,
// after the queue's age and size limits. It stops at the first unreachable
// or stalled archive, keeping the queue for the next start; with no archive
// set, or with Keep a copy of new downloads here off, it drops ordinary
// items so they hold no disk. A SHA-256 the listing records under another
// name leaves the ordinary queue unwritten. A chosen item requires a
// verified content-name entry with its recorded provenance.
func writeQueued() {
	queue, err := queueDir()
	if err != nil {
		return
	}
	owner := modelWriterFor(queue)
	folder, known, account := currentFolderSource()
	if !known {
		pauseWriteBack()
		return
	}
	items := readQueue(queue)
	keep := keepFrom(account)
	if folder == "" || !keep {
		chosen := items[:0]
		for _, item := range items {
			if item.chosen == nil {
				removeQueued(queue, item)
			} else {
				chosen = append(chosen, item)
			}
		}
		items = chosen
	}
	for _, item := range pruneQueue(queue, items) {
		if item.chosen != nil {
			if !writeChosen(queue, folder, keep, item, owner) {
				return
			}
			continue
		}
		if held, ok := indexHolds(folder, item.sha); ok {
			dropQueued(queue, item, "the archive holds it as "+held)
			continue
		}
		info, err := os.Stat(item.source)
		if err != nil || !info.Mode().IsRegular() {
			dropQueued(queue, item, "the downloaded file is gone")
			continue
		}
		bounds, bounded, berr := queuedBound(queue, item.sha)
		if berr != nil {
			dropQueued(queue, item, "its provenance cannot be read")
			continue
		}
		// A copy an earlier runtime queued carries no provenance. Written
		// without one it would read as open and serve any app; written with
		// one no job may reuse, it would hold the content name against the
		// next copy of the same bytes, which arrives with its provenance.
		// It is dropped, and the next verified download of these bytes
		// queues them again (DL-R54).
		if !bounded {
			dropQueued(queue, item, "it was queued without its provenance")
			continue
		}
		err = writeEntryBounded(item.source, folder, item.sha, info.Size(), item.app, bounds, bounded)
		if errors.Is(err, errStopped) {
			for _, rest := range readQueue(queue) {
				if rest.chosen == nil {
					removeQueued(queue, rest)
				}
			}
			return
		}
		if errors.Is(err, errDiffers) {
			dropQueued(queue, item, "the downloaded file no longer has its SHA-256")
			continue
		}
		if errors.Is(err, errNoRoom) {
			dropQueued(queue, item, err.Error())
			continue
		}
		if err != nil {
			if errors.Is(err, errFolderUnreadable) {
				pauseWriteBack()
				return
			}
			logf("not kept %s yet: %v", item.sha, err)
			return
		}
		removeQueued(queue, item)
	}
}

// errStopped marks a write-back the person stopped while it ran: the folder
// changed or Keep a copy of new downloads here was turned off.
var errStopped = errors.New("the download archive no longer keeps copies here")

var errFolderUnreadable = errors.New("the download archive folder setting could not be read")

func checkWriteBackFolder(folder string) error {
	current, known := currentFolder()
	if !known {
		return errFolderUnreadable
	}
	if current != folder || !KeepCopies() {
		return errStopped
	}
	return nil
}

// beforeRename runs just before writeEntry's last checks; tests use it to
// change the folder while a copy is written.
var beforeRename func()

// writeEntry copies source to <folder>\sha256\<sha> through <sha>.partial,
// continuing a partial already there, and renames it into place only when
// the SHA-256 of every byte in the partial, the earlier ones read back from
// the archive, equals sha. A differing partial is removed and written again
// from the start once. Before the rename the setting is read again. An
// unreadable setting leaves the partial, a confirmed stop removes it, and
// an entry that appeared meanwhile is left as it is.
func writeEntry(source, folder, sha string, size int64) error {
	return writeEntryFor(source, folder, sha, size, "")
}

// writeEntryFor is writeEntry counting the bytes it writes for app.
func writeEntryFor(source, folder, sha string, size int64, app string) error {
	return writeEntryBounded(source, folder, sha, size, app, nil, false)
}

// writeEntryBounded is writeEntryFor that, when bounded, puts the copy's
// provenance beside the entry before renaming the entry into place, so
// the entry is never readable without it (DL-R54).
func writeEntryBounded(source, folder, sha string, size int64, app string, bounds []provenance.Bound, bounded bool) error {
	return writeEntryWith(source, folder, sha, size, app, bounds, bounded, nil)
}

// writeEntryWith is the one publication of a write-back copy: the partial,
// its provenance and the rename. A chosen copy passes its own stop check,
// progress and remainder reserve; it publishes the same way.
func writeEntryWith(source, folder, sha string, size int64, app string, bounds []provenance.Bound, bounded bool, choice *chosenWrite) error {
	ctx := context.Background()
	checkFolder := func() error { return checkWriteBackFolder(folder) }
	var progress func(int64)
	var reserve func(int64) error
	if choice != nil {
		checkFolder = choice.current
		progress = choice.progress
		reserve = func(remaining int64) error { return CheckWriteSpace(folder, remaining) }
		if err := checkFolder(); err != nil {
			return err
		}
	}
	entry, err := entryPath(folder, sha)
	if err != nil {
		return err
	}
	model := choice != nil && choice.admit != nil
	stat := os.Stat
	if model {
		stat = os.Lstat
	}
	_, wasRejected := rejected.Load(entry)
	info, err := probeWithin(ctx, stat, entry)
	switch {
	case err == nil && model:
		// The chosen writer reopens and verifies this occurrence. Only a
		// publication to an absent name can reach its commit admission.
		return nil
	case err == nil && !wasRejected && info.Mode().IsRegular() && info.Size() == size:
		return nil
	case err == nil:
		key, err := currentCorruptMember(ctx, folder, sha, "")
		if err != nil {
			return err
		}
		if key == "" {
			return nil
		}
		if err := quarantine(ctx, folder, sha, key, errDiffers, checkFolder); err != nil {
			if errors.Is(err, errStopped) || errors.Is(err, errFolderUnreadable) {
				return err
			}
			return nil
		}
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	if info, err := probeWithin(ctx, folderStat, folder); err != nil || !info.IsDir() {
		return errors.New("the folder is not reachable")
	}
	if reserve == nil {
		if err := CheckWriteSpace(folder, size); err != nil {
			return err
		}
	}
	if err := os.MkdirAll(filepath.Dir(entry), 0755); err != nil {
		return err
	}
	partial := entry + ".partial"
	if err := refuseLinks(ctx, filepath.Dir(entry), entry, partial); err != nil {
		return err
	}
	err = writePartialProgress(source, partial, sha, size, progress, reserve)
	if errors.Is(err, errResumeDiffers) {
		if reserve != nil {
			// An invalid prefix gives no credit. Preserve it until the
			// archive can reserve a complete new copy.
			if err := reserve(size); err != nil {
				return err
			}
		}
		os.Remove(partial)
		err = writePartialProgress(source, partial, sha, size, progress, reserve)
	}
	if errors.Is(err, errResumeDiffers) {
		err = errDiffers
	}
	if err != nil {
		if errors.Is(err, errDiffers) {
			os.Remove(partial)
		}
		return err
	}
	if beforeRename != nil {
		beforeRename()
	}
	// The runtime can supply a folder reading up to two seconds old.
	// The existence probe, provenance update and rename have no shared
	// deadline. A later name or link change can still cause replacement
	// or redirection. The queue retains interrupted work for retry.
	// Provenance left without a content entry makes no copy available.
	// Two writers of one name write the same bytes; the later sidecar
	// decides whether the entry reads as open or bounded (ruling AN).
	if err := checkFolder(); err != nil {
		if errors.Is(err, errStopped) {
			os.Remove(partial)
		}
		return err
	}
	if _, err := probeWithin(ctx, os.Lstat, entry); !errors.Is(err, os.ErrNotExist) {
		os.Remove(partial)
		logf("left %s as it is: it appeared while the copy was written", entry)
		return err
	}
	if choice != nil && choice.admit != nil {
		if err := choice.admit(); err != nil {
			return err
		}
	}
	switch {
	case bounded && len(bounds) > 0:
		if err := writeSidecar(ctx, folder, sha, bounds); err != nil {
			return err
		}
	case bounded:
		// Open bytes need no sidecar: an entry without one is open. A
		// sidecar left from an earlier entry goes first.
		if err := removeSidecar(ctx, folder, sha); err != nil {
			return err
		}
	}
	if err := renameEntry(partial, entry); err != nil {
		return err
	}
	rejected.Delete(entry)
	renew(sha)
	if app != "" {
		recordWritten(app, size)
	}
	logf("kept %s: %d bytes copied in", sha, size)
	return nil
}

// renameEntry publishes a verified partial; tests use it to fail or race
// the rename.
var renameEntry = os.Rename

// writeBackSource lets tests interrupt or count the copied remainder.
var writeBackSource = func(r io.Reader) io.Reader { return r }

// errResumeDiffers marks a partial whose earlier bytes differ.
var errResumeDiffers = errors.New("the partial copy in the archive differs")

func writePartial(source, partial, sha string, size int64) error {
	return writePartialProgress(source, partial, sha, size, nil, nil)
}

func writePartialProgress(source, partial, sha string, size int64, progress func(int64), reserve func(int64) error) error {
	// The source is hashed before any byte reaches the archive, so bytes
	// that no longer match are never written there, even briefly.
	if err := sourceMatches(source, sha, size); err != nil {
		return err
	}
	offset := int64(0)
	if info, err := statWithin(context.Background(), partial); err == nil {
		offset = info.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if offset > size {
		if reserve != nil {
			return errResumeDiffers
		}
		os.Remove(partial)
		offset = 0
	}
	flags := os.O_RDWR | os.O_CREATE
	if reserve != nil {
		if offset == 0 {
			if err := reserve(size); err != nil {
				return err
			}
		} else {
			flags = os.O_RDWR
		}
	}
	out, err := openWithin(partial, flags, 0644)
	if err != nil {
		return err
	}
	defer out.Close()
	guarded := &stallFile{f: out}
	buf := make([]byte, buffer)
	h := sha256.New()
	if offset > 0 && reserve == nil {
		n, err := io.CopyBuffer(h, io.LimitReader(guarded, offset), buf)
		if err != nil {
			return err
		}
		if n != offset {
			return errResumeDiffers
		}
	}
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	if offset > 0 && reserve != nil {
		info, err := out.Stat()
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() != offset {
			return errArchiveOccurrence
		}
		if err := verifyArchivePrefix(guarded, in, h, offset, buf); err != nil {
			return err
		}
		progress(offset)
		if err := reserve(size - offset); err != nil {
			return err
		}
	} else if _, err := in.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	var dest io.Writer = io.MultiWriter(guarded, h)
	if progress != nil {
		progress(offset)
		dest = io.MultiWriter(guarded, h, &progressCounter{done: offset, report: progress})
	}
	n, err := io.CopyBuffer(dest, io.LimitReader(writeBackSource(in), size-offset), buf)
	if err != nil {
		return err
	}
	if offset+n != size {
		return errors.New("the downloaded file changed while it was kept")
	}
	if hex.EncodeToString(h.Sum(nil)) != sha {
		if offset > 0 {
			return errResumeDiffers
		}
		return errDiffers
	}
	if _, err := guarded.wait(func() (int, error) { return 0, out.Sync() }); err != nil {
		return err
	}
	if _, err := guarded.wait(func() (int, error) { return 0, out.Close() }); err != nil {
		return err
	}
	if progress != nil {
		progress(size)
	}
	return nil
}

// verifyArchivePrefix hashes only the staged bytes equal to the selected
// source prefix. The source and stage are both positioned at the remainder.
func verifyArchivePrefix(partial, source io.Reader, hash io.Writer, size int64, staged []byte) error {
	local := make([]byte, len(staged))
	for size > 0 {
		n := min(size, int64(len(staged)))
		if _, err := io.ReadFull(partial, staged[:n]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return errResumeDiffers
			}
			return err
		}
		if _, err := io.ReadFull(source, local[:n]); err != nil {
			return err
		}
		if !bytes.Equal(staged[:n], local[:n]) {
			return errResumeDiffers
		}
		if _, err := hash.Write(staged[:n]); err != nil {
			return err
		}
		size -= n
	}
	return nil
}

func sourceMatches(source, sha string, size int64) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer in.Close()
	h := sha256.New()
	n, err := io.CopyBuffer(h, io.LimitReader(in, size+1), make([]byte, buffer))
	if err != nil {
		return err
	}
	if n != size || hex.EncodeToString(h.Sum(nil)) != sha {
		return errDiffers
	}
	return nil
}

// Service is the archive as the download service's runner uses it
// (download.DownloadArchive). Digests are "sha256:<hex>"; any other
// algorithm is neither filled nor kept. App, when set, names the program
// that submitted an operation, for the bytes-written count.
type Service struct {
	App func(operation string) string
}

func digestHex(digest string) (string, bool) {
	sha, ok := strings.CutPrefix(digest, contentdigest.Prefix)
	sha = normalizeSHA256Hex(sha)
	return sha, ok && sha != ""
}

// Fill is the package's Fill for a digest.
func (Service) Fill(ctx context.Context, digest string, size int64, partial string, progress func(done, total int64)) (int64, bool) {
	sha, ok := digestHex(digest)
	if !ok {
		return 0, false
	}
	// A folder the Panel set since the last download starts the copies
	// queued while none was set.
	ResumeWrites()
	// The inventory waits while the archive copies.
	defer hold()()
	return Fill(ctx, Want{SHA256: sha, Bytes: size}, partial, progress)
}

// Keep is the package's KeepFor for a digest and the operation's app.
func (s Service) Keep(operation, final, digest string) {
	sha, ok := digestHex(digest)
	if !ok {
		return
	}
	app := ""
	if s.App != nil {
		app = s.App(operation)
	}
	KeepFor(final, sha, app)
}

// FillBounded is Fill taking only an entry whose provenance allow accepts,
// and returning the provenance of the entry it filled from (DL-R54).
func (Service) FillBounded(ctx context.Context, digest string, size int64, partial string, allow func([]provenance.Bound) bool, progress func(done, total int64)) (int64, bool, []provenance.Bound) {
	sha, ok := digestHex(digest)
	if !ok {
		return 0, false, nil
	}
	ResumeWrites()
	defer hold()()
	return FillAllowed(ctx, Want{SHA256: sha, Bytes: size}, partial, allow, progress)
}

// FillResume is FillBounded keeping what it copied, for a download that
// continues across the archive and its sources (download DL-R57).
func (Service) FillResume(ctx context.Context, digest string, size int64, partial string, allow func([]provenance.Bound) bool, opening func([]provenance.Bound) error, progress func(done, total int64)) (int64, bool, []provenance.Bound) {
	sha, ok := digestHex(digest)
	if !ok {
		return 0, false, nil
	}
	ResumeWrites()
	defer hold()()
	return FillResume(ctx, Want{SHA256: sha, Bytes: size}, partial, allow, opening, progress)
}

// KeepModelMember queues a delivered confirmed model member as a chosen
// copy at any size. An automatic member is kept only while Keep a copy of new
// downloads here is on; an accepted offer member is always kept.
func (Service) KeepModelMember(_ string, final, digest string, bounds []provenance.Bound, automatic bool) {
	sha, ok := digestHex(digest)
	if !ok {
		return
	}
	if bounds == nil {
		bounds = []provenance.Bound{}
	}
	keepMember(memberKeep{final: final, sha: sha, bounds: bounds, automatic: automatic})
}

// HasModelMember reports whether the archive folder holds digest or the
// chosen queue holds a copy of it. An unreadable or unset folder answers
// false.
func (Service) HasModelMember(digest string) bool {
	sha, ok := digestHex(digest)
	if !ok {
		return false
	}
	folder, known := currentFolder()
	if !known || folder == "" {
		return false
	}
	if entry, err := entryPath(folder, sha); err == nil {
		if info, err := os.Stat(entry); err == nil && info.Mode().IsRegular() {
			return true
		}
	}
	queue, err := queueDir()
	if err != nil {
		return false
	}
	_, err = readChosen(queue, sha)
	return err == nil
}

// memberKeep is one confirmed model member waiting for the archive setting.
type memberKeep struct {
	final, sha string
	bounds     []provenance.Bound
	automatic  bool
}

var deferredKeeps struct {
	sync.Mutex
	items []memberKeep
}

// keepMember queues m as a chosen copy. With the archive setting
// unreadable it holds m and queues it again once a reading succeeds.
func keepMember(m memberKeep) {
	if _, known := currentFolder(); !known {
		deferMember(m)
		return
	}
	if m.automatic && !KeepCopies() {
		return
	}
	if _, err := keepChosen(m.final, m.sha, m.bounds, m.automatic); err != nil {
		if errors.Is(err, errFolderUnreadable) {
			deferMember(m)
			return
		}
		logf("not kept %s: %v", m.sha, err)
	}
}

func deferMember(m memberKeep) {
	deferredKeeps.Lock()
	deferredKeeps.items = append(deferredKeeps.items, m)
	deferredKeeps.Unlock()
	pauseWriteBack()
}

// retryDeferredMembers queues every held member again on its own goroutine.
func retryDeferredMembers() {
	deferredKeeps.Lock()
	items := deferredKeeps.items
	deferredKeeps.items = nil
	deferredKeeps.Unlock()
	if len(items) == 0 {
		return
	}
	go func() {
		for _, m := range items {
			keepMember(m)
		}
		if retriedMembers != nil {
			retriedMembers()
		}
	}()
}

// retriedMembers lets tests see a retry of held members finish.
var retriedMembers func()

// KeepBounded is Keep writing bounds beside the copy (DL-R54).
func (s Service) KeepBounded(operation, final, digest string, bounds []provenance.Bound) {
	sha, ok := digestHex(digest)
	if !ok {
		return
	}
	app := ""
	if s.App != nil {
		app = s.App(operation)
	}
	KeepBoundedFor(final, sha, app, bounds)
}
