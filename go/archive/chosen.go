package archive

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

// A chosen queue entry keeps its folder, source and recorded provenance in
// one local record. Ordinary queue entries and their sidecars keep their
// existing format and policy.
const chosenSuffix = ".chosen"
const chosenLimit = provenance.MaxBytes + 1<<20

type chosenCopy struct {
	Folder    string             `json:"folder"`
	Source    string             `json:"source"`
	Bounds    []provenance.Bound `json:"bounds"`
	Total     int64              `json:"total"`
	At        time.Time          `json:"at"`
	Scope     string             `json:"scope,omitempty"`
	Model     bool               `json:"model,omitempty"`
	Automatic bool               `json:"automatic,omitempty"`
	// KeepRule marks a copy that follows Keep a copy of new downloads: the
	// writer drops it when the setting is off at write time.
	KeepRule bool `json:"keep_rule,omitempty"`
}

type chosenResult struct {
	folder string
	at     time.Time
	state  ChosenState
	proof  *chosenProofObservation
	err    error
}

// Progress and terminal refusals belong to a choice. Successful observations
// have one separate completion slot and never accumulate by digest.
var chosenResults sync.Map // queue path -> *chosenResult

func rememberChosen(path string, result chosenResult) {
	defer signalKept()
	if result.proof != nil {
		chosenReader.Lock()
		chosenReader.completed = &chosenCompletion{path: path, result: result}
		chosenResults.Delete(path)
		chosenReader.Unlock()
		return
	}
	chosenResults.Store(path, &result)
}

var errChosenEntry = errors.New("the existing archive entry or its provenance could not be verified")
var errChosenHandoff = errors.New("the completed archive observation has no held delivery proof")

type chosenProofObservation struct {
	key     string
	bounded bool
	bounds  []provenance.Bound
}

func readChosen(queue, key string) (queued, error) {
	sha, model, valid := chosenQueueKey(key)
	if !valid {
		return queued{}, errBadDigest
	}
	path := filepath.Join(queue, key+chosenSuffix)
	item := queued{sha: sha, pending: path, choiceKey: key}
	info, err := os.Lstat(path)
	if err != nil {
		return item, err
	}
	if !info.Mode().IsRegular() {
		return item, errUnreadableProvenance
	}
	raw, err := cas.ReadLimit(path, chosenLimit)
	if err != nil {
		return item, err
	}
	var choice chosenCopy
	if len(raw) == 0 || json.Unmarshal(raw, &choice) != nil || choice.Folder == "" && !choice.Model || choice.Model != model ||
		choice.Model && (choice.Source != filepath.Join(queue, key+modelStageSuffix) || choice.Total <= 0 ||
			modelChoiceKey(sha, choice.Bounds, choice.Scope) != key ||
			choice.Scope != modelChoiceScope(choice.Folder, "") &&
				(!strings.HasPrefix(choice.Scope, "operation:") || choice.Scope == "operation:")) ||
		choice.Automatic && !choice.Model || !filepath.IsAbs(choice.Source) || choice.At.IsZero() || choice.Total < 0 ||
		choice.Bounds == nil || provenance.Check(choice.Bounds) != nil {
		return item, errUnreadableProvenance
	}
	item.chosen, item.at, item.source = &choice, choice.At, choice.Source
	return item, nil
}

func queueChosen(queue, folder, sha, source string, bounds []provenance.Bound, keepRule bool) error {
	if !filepath.IsAbs(source) {
		return os.ErrInvalid
	}
	info, err := os.Lstat(source)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return os.ErrInvalid
	}
	choice := chosenCopy{Folder: folder, Source: source, Bounds: provenance.Canonical(bounds), Total: info.Size(), At: time.Now().UTC(), KeepRule: keepRule}
	if err := os.MkdirAll(queue, 0700); err != nil {
		return err
	}
	enqueueMu.Lock()
	defer enqueueMu.Unlock()
	old, err := readChosen(queue, sha)
	switch {
	case err == nil && old.chosen.Folder == folder:
		if !slices.Equal(old.chosen.Bounds, choice.Bounds) {
			return errUnreadableProvenance
		}
		return nil
	case err == nil:
		if err := os.Remove(old.pending); err != nil {
			return err
		}
		chosenResults.Delete(old.pending)
	case !errors.Is(err, os.ErrNotExist):
		return err
	}
	raw, err := json.Marshal(choice)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	if err := cas.ChangeLimitContext(ctx, old.pending, chosenLimit, func(cur []byte) ([]byte, error) {
		if cur != nil {
			return nil, os.ErrExist
		}
		return raw, nil
	}); err != nil {
		return err
	}
	rememberChosen(old.pending, chosenResult{folder: folder, at: choice.At, state: ChosenState{State: "waiting", Total: choice.Total}})
	return nil
}

func chosenState(queue, folder, sha string) (ChosenState, error) {
	item, err := readChosen(queue, sha)
	ranInline := false
	if err == nil {
		if item.chosen.Folder != folder {
			return ChosenState{}, errStopped
		}
		ranInline = resumeWrites()
	} else if !errors.Is(err, os.ErrNotExist) {
		return ChosenState{}, err
	}
	if result := takeChosenCompletion(item, folder); result != nil {
		return deliverChosenObservation(folder, sha, *result, ranInline)
	}
	if got, ok := chosenResults.Load(item.pending); ok {
		result := got.(*chosenResult)
		if result.folder == folder && (item.chosen == nil || result.at.Equal(item.at)) &&
			(item.chosen != nil || result.state.State == "no_room" || result.err != nil) {
			return result.state, result.err
		}
	}
	if item.chosen != nil {
		if now, known := currentFolder(); !known || now != folder {
			return ChosenState{}, errStopped
		}
		return ChosenState{State: "waiting", Total: item.chosen.Total}, nil
	}
	request, ranInline, err := observeChosenFinal(queue, folder, sha, item.pending)
	if err != nil {
		return ChosenState{}, err
	}
	select {
	case <-request.done:
		if result := takeChosenCompletion(item, folder); result != nil {
			return deliverChosenObservation(folder, sha, *result, ranInline)
		}
	default:
	}
	return ChosenState{State: "waiting", Total: request.total.Load()}, nil
}

// The choice worker and cold reader share one completed observation. An
// unread observation can be displaced by a later one without retaining a
// successful result for every digest ever queried.
type chosenCompletion struct {
	path   string
	result chosenResult
}

func takeChosenCompletion(item queued, folder string) *chosenResult {
	chosenReader.Lock()
	defer chosenReader.Unlock()
	entry := chosenReader.completed
	if entry == nil || entry.path != item.pending || entry.result.folder != folder ||
		item.chosen != nil && !entry.result.at.Equal(item.at) {
		return nil
	}
	chosenReader.completed = nil
	return &entry.result
}

type chosenObservation struct {
	queue, folder, sha, path string
	done                     chan struct{}
	total                    atomic.Int64
}

var chosenReader struct {
	sync.Mutex
	active    *chosenObservation
	completed *chosenCompletion
}

func observeChosenFinal(queue, folder, sha, path string) (*chosenObservation, bool, error) {
	chosenReader.Lock()
	if active := chosenReader.active; active != nil {
		chosenReader.Unlock()
		if active.path == path && active.folder == folder {
			return active, false, nil
		}
		return nil, false, errSlow
	}
	request := &chosenObservation{queue: queue, folder: folder, sha: sha, path: path, done: make(chan struct{})}
	chosenReader.active = request
	chosenReader.Unlock()
	if writeAsync {
		go request.run()
		return request, false, nil
	}
	request.run()
	return request, true, nil
}

func (request *chosenObservation) run() {
	result := chosenResult{folder: request.folder, err: errStopped}
	if request.current() {
		result, result.err = verifyChosenFinal(context.Background(), request.folder, request.sha, request.total.Store)
		result.folder = request.folder
		if !request.current() {
			result = chosenResult{folder: request.folder, err: errStopped}
		}
	}
	chosenReader.Lock()
	defer chosenReader.Unlock()
	chosenReader.completed = &chosenCompletion{path: request.path, result: result}
	chosenReader.active = nil
	close(request.done)
}

func (request *chosenObservation) current() bool {
	folder, known := currentFolder()
	queue, err := queueDir()
	return known && folder == request.folder && err == nil && queue == request.queue
}

func discardOtherChosenFolders(folder string) {
	queue, err := queueDir()
	if err != nil {
		return
	}
	enqueueMu.Lock()
	defer enqueueMu.Unlock()
	entries, _ := os.ReadDir(queue)
	for _, entry := range entries {
		sha, ok := strings.CutSuffix(entry.Name(), chosenSuffix)
		if !ok || !validSHA256Hex(sha) {
			continue
		}
		if item, err := readChosen(queue, sha); err == nil && !item.chosen.Model && item.chosen.Folder != folder {
			if err := os.Remove(item.pending); err != nil && !errors.Is(err, os.ErrNotExist) {
				logf("could not clear the chosen archive copy %s: %v", sha, err)
			}
		}
	}
	chosenResults.Range(func(key, value any) bool {
		if value.(*chosenResult).folder != folder {
			chosenResults.CompareAndDelete(key, value)
		}
		return true
	})
	chosenReader.Lock()
	if entry := chosenReader.completed; entry != nil && entry.result.folder != folder {
		chosenReader.completed = nil
	}
	chosenReader.Unlock()
}

type chosenWrite struct {
	current  func() error
	progress func(int64)
	admit    func() error
}

// writeChosen runs only on the ordinary archive writer. false yields that
// writer after a transient refusal so the next start, download or read can
// resume the same item and partial.
func writeChosen(queue, folder string, keep bool, item queued, owner *modelWriteOccurrence) bool {
	defer signalKept()
	if item.chosen.Model && !owner.live() {
		return true
	}
	if item.chosen.Model {
		fresh, known, account := freshModelFolder()
		if !known {
			pauseWriteBack()
			return true
		}
		folder, keep = fresh, keepFrom(account)
	}
	if item.chosen.Model && item.chosen.Folder == "" && folder != "" && (!item.chosen.Automatic || keep) {
		resolved, err := resolveModelChoice(folder, item, owner)
		if err != nil {
			logf("could not resume model archive staging %s: %v", item.sha, err)
			return false
		}
		item = resolved
	}
	choice := item.chosen
	result := chosenResult{folder: folder, at: item.at, state: ChosenState{State: "waiting", Total: choice.Total}}
	current := func() error {
		if item.chosen.Model && !owner.live() {
			return errFolderUnreadable
		}
		read := currentFolderSource
		if choice.Model {
			read = freshModelFolder
		}
		setting, known, account := read()
		if !known || choice.Model && !owner.live() {
			return errFolderUnreadable
		}
		if choice.Model && (setting == "" || choice.Automatic && !keepFrom(account)) {
			return errStopped
		}
		if choice.KeepRule && !keepFrom(account) {
			return errStopped
		}
		if setting != choice.Folder || folder != choice.Folder {
			return errStopped
		}
		next, err := readChosen(queue, item.choiceKey)
		if errors.Is(err, os.ErrNotExist) || err == nil && !next.at.Equal(item.at) {
			return errStopped
		}
		return err
	}
	settle := func(err error) bool {
		enqueueMu.Lock()
		defer enqueueMu.Unlock()
		if choice.Model && !owner.live() {
			return true
		}
		if next, readErr := readChosen(queue, item.choiceKey); readErr != nil || !next.at.Equal(item.at) {
			return true
		}
		if removeErr := os.Remove(item.pending); removeErr != nil {
			logf("could not clear the chosen archive copy %s: %v", item.sha, removeErr)
			rememberChosen(item.pending, chosenResult{folder: folder, at: item.at, err: removeErr})
			return false
		}
		cleanupModelStage(choice)
		if errors.Is(err, errStopped) {
			chosenResults.Delete(item.pending)
		} else {
			result.err = err
			rememberChosen(item.pending, result)
		}
		if err != nil && !errors.Is(err, errStopped) {
			logf("dropped %s from the chosen write-back queue: %v", item.sha, err)
		}
		return true
	}
	waiting := func(err error) bool {
		result.state.State = "waiting"
		rememberChosen(item.pending, result)
		if errors.Is(err, errFolderUnreadable) {
			pauseWriteBack()
		} else {
			logf("not kept %s yet: %v", item.sha, err)
		}
		return false
	}
	blocked := func(err error) bool {
		waiting(err)
		return true
	}
	if err := current(); err != nil {
		if errors.Is(err, errStopped) {
			return settle(err)
		}
		return waiting(err)
	}
	ctx := context.Background()
	verified, err := verifyChosenFinal(ctx, folder, item.sha, nil)
	if errors.Is(err, os.ErrNotExist) {
		info, statErr := os.Lstat(item.source)
		if statErr != nil || !info.Mode().IsRegular() || info.Size() != choice.Total {
			if choice.Model {
				return blocked(errDiffers)
			}
			return settle(errDiffers)
		}
		progress := func(done int64) {
			result.state.State = "copying"
			result.state.Done = done
			rememberChosen(item.pending, result)
		}
		write := &chosenWrite{current: current, progress: progress}
		if choice.Model {
			write.admit = func() error {
				if err := current(); err != nil {
					return err
				}
				return owner.admitPublication()
			}
		}
		err = writeEntryWith(item.source, folder, item.sha, choice.Total, "", choice.Bounds, true, write)
		if err == nil {
			verified, err = verifyChosenFinal(ctx, folder, item.sha, nil)
		}
	}
	switch {
	case errors.Is(err, errNoRoom):
		result.state.State = "no_room"
		logf("not kept %s: %v", item.sha, err)
		if choice.Model {
			rememberChosen(item.pending, result)
			return true
		}
		return settle(nil)
	case choice.Model && (errors.Is(err, errDiffers) || errors.Is(err, errChosenEntry)):
		return blocked(err)
	case errors.Is(err, errStopped), errors.Is(err, errDiffers), errors.Is(err, errChosenEntry):
		result.state = ChosenState{}
		return settle(err)
	case err != nil:
		return waiting(err)
	}
	if err := current(); err != nil {
		if errors.Is(err, errStopped) {
			return settle(err)
		}
		return waiting(err)
	}
	// DL-R54 treats an absent sidecar as open. A verified open occurrence
	// covers every local obligation without rewriting its archive metadata.
	if choice.Model && (verified.proof == nil ||
		len(verified.proof.bounds) != 0 && !slices.Equal(verified.proof.bounds, choice.Bounds)) {
		return blocked(errUnreadableProvenance)
	}
	verified.at = item.at
	result = verified
	return settle(nil)
}

// A stopped native read can outlive a refusal. Retain the single slot
// through disposal, as the archive's existing foreground hash does.
var chosenProof = make(chan struct{}, 1)

func verifyChosenFinal(ctx context.Context, folder, sha string, opened func(int64)) (chosenResult, error) {
	return runChosenProof(ctx, func(work *archiveProofWork) (chosenResult, error) {
		return readChosenFinal(ctx, folder, sha, opened, nil, work)
	})
}

func runChosenProof(ctx context.Context, read func(*archiveProofWork) (chosenResult, error)) (chosenResult, error) {
	select {
	case chosenProof <- struct{}{}:
	default:
		return chosenResult{}, errSlow
	}
	type answer struct {
		result chosenResult
		err    error
	}
	done := make(chan answer, 1)
	go func() {
		var work archiveProofWork
		result, err := read(&work)
		refused := errors.Is(err, errSlow) || errors.Is(err, errStalled)
		if refused {
			done <- answer{result, err}
		}
		work.dispose()
		<-chosenProof
		if !refused {
			done <- answer{result, err}
		}
	}()
	select {
	case result := <-done:
		return result.result, result.err
	case <-ctx.Done():
		return chosenResult{}, ctx.Err()
	}
}

func deliverChosenObservation(folder, sha string, result chosenResult, ranInline bool) (ChosenState, error) {
	if now, known := currentFolder(); !known || now != folder {
		return ChosenState{}, errStopped
	}
	if result.err != nil || ranInline {
		return result.state, result.err
	}
	// The finished hash belongs to an earlier observation. A fresh rooted
	// check can refuse a changed occurrence or provenance. The archive has
	// no held delivery rule that lets it make a positive delayed claim.
	ctx, cancel := context.WithTimeout(context.Background(), probeTimeout)
	defer cancel()
	_, err := runChosenProof(ctx, func(work *archiveProofWork) (chosenResult, error) {
		member := "sha256/" + sha
		held, _, key, err := openArchiveMemberOwned(ctx, folder, member, true, probeTimeout, work)
		if err != nil {
			return chosenResult{}, err
		}
		work.held = held
		if key != result.proof.key {
			return chosenResult{}, errArchiveOccurrence
		}
		bounds, present, err := readSidecarOwned(ctx, folder, sha, work)
		if err != nil {
			return chosenResult{}, err
		}
		if present != result.proof.bounded || !slices.Equal(bounds, result.proof.bounds) {
			return chosenResult{}, errChosenEntry
		}
		return chosenResult{}, errChosenHandoff
	})
	return ChosenState{}, err
}

// The result records an actual observation. Keep the payload held until
// the hash, provenance read and final occurrence check all end. An entry
// whose bytes hash to sha is in the archive with whichever provenance its
// last writer left; a bounded sidecar over an open copy only narrows reuse
// (ruling AN). hashed, when set, counts the bytes hashed.
func readChosenFinal(ctx context.Context, folder, sha string, opened func(int64), hashed func(int), work *archiveProofWork) (chosenResult, error) {
	member := "sha256/" + sha
	held, info, key, err := openArchiveMemberOwned(ctx, folder, member, true, probeTimeout, work)
	if err != nil {
		return chosenResult{}, err
	}
	work.held = held
	if !info.Mode().IsRegular() {
		return chosenResult{}, errChosenEntry
	}
	if opened != nil {
		opened(info.Size())
	}
	source := archiveMemberHashReader(held.File)
	if hashed != nil {
		source = countedReader{source, hashed}
	}
	reader := &archiveProofReader{work: work, source: source}
	actual, err := hashArchiveMember(ctx, reader, info.Size())
	if err != nil {
		return chosenResult{}, err
	}
	if actual != sha {
		return chosenResult{}, errChosenEntry
	}
	bounds, present, err := readSidecarOwned(ctx, folder, sha, work)
	if err != nil {
		return chosenResult{}, errors.Join(errChosenEntry, err)
	}
	_, _, after, err := openArchiveMemberOwned(ctx, folder, member, false, probeTimeout, work)
	if err != nil || after != key {
		return chosenResult{}, errors.Join(errArchiveOccurrence, err)
	}
	// The full hash verifies this occurrence for Kept's display.
	recordKept(folder, sha, key, info.Size())
	return chosenResult{folder: folder, proof: &chosenProofObservation{key: key, bounded: present, bounds: bounds},
		state: ChosenState{State: "in_archive", Done: info.Size(), Total: info.Size()}}, nil
}
