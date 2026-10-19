package archive

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	"github.com/openabstractions/abstraction-identity/fileid"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

const modelStageSuffix = ".chosen-data"
const modelTempPrefix = ".model-stage-"

type modelWriteOccurrence struct {
	queue   string
	stopped atomic.Bool
}

var modelWriter atomic.Pointer[modelWriteOccurrence]

// BindModelWrites ties model queue work to this runtime's occurrence. The
// stop fence runs before the runtime drops inherited Config authority.
func BindModelWrites() func() {
	queue, _ := queueDir()
	owner := &modelWriteOccurrence{queue: queue}
	modelWriter.Store(owner)
	return func() {
		enqueueMu.Lock()
		owner.stopped.Store(true)
		enqueueMu.Unlock()
	}
}

func modelWriterFor(queue string) *modelWriteOccurrence {
	owner := modelWriter.Load()
	if owner != nil && owner.queue == queue {
		return owner
	}
	return nil
}

func (o *modelWriteOccurrence) live() bool {
	return o == nil || !o.stopped.Load() && modelWriter.Load() == o
}

// admitPublication linearizes an irreversible archive publication against
// retirement. No NAS operation runs under the local queue lock.
func (o *modelWriteOccurrence) admitPublication() error {
	enqueueMu.Lock()
	defer enqueueMu.Unlock()
	if !o.live() {
		return errFolderUnreadable
	}
	return nil
}

// The owned stage is made outside enqueueMu, so a local fallback copy does
// not hold the archive writer's publication lock.
var modelStage = make(chan struct{}, 1)

// StageModelKeep gives the chosen queue its own verified bytes before Job can
// expose or collect the result. A missing setting is waitable. A known unset
// archive or disabled automatic keep needs no staging.
func (Service) StageModelKeep(ctx context.Context, operation, source, digest string, size int64, bounds []provenance.Bound, automatic bool,
	clone func(source, destination string) error, reserve func(folder string, size int64) error, progress func(int64)) error {
	if operation == "" || !contentdigest.Valid(digest) || size <= 0 {
		return errBadDigest
	}
	if bounds == nil {
		bounds = []provenance.Bound{}
	}
	if err := provenance.Check(bounds); err != nil {
		return err
	}
	if folder, known, account := readFolderSource(ctx, true); known && (folder == "" || automatic && !keepFrom(account)) {
		return nil
	}
	queue, err := queueDir()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(queue, 0700); err != nil {
		return err
	}
	root, err := fileid.Open(ctx, fileid.Self, queue, fileid.Options{})
	if err != nil {
		return err
	}
	defer root.Close()
	sha := strings.TrimPrefix(digest, contentdigest.Prefix)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case modelStage <- struct{}{}:
	}
	defer func() { <-modelStage }()
	var stage string
	for ctx.Err() == nil {
		folder, known, account := readFolderSource(ctx, true)
		if known && (folder == "" || automatic && !keepFrom(account)) {
			return nil
		}
		scope := modelChoiceScope(folder, operation)
		key := modelChoiceKey(sha, bounds, scope)
		choice := chosenCopy{
			Folder: folder, Scope: scope, Source: filepath.Join(queue, key+modelStageSuffix),
			Bounds: provenance.Canonical(bounds), Total: size, At: time.Now().UTC(),
			Model: true, Automatic: automatic,
		}
		previous, found, err := matchingModelStage(ctx, queue, key, choice, progress)
		if err != nil {
			return err
		}
		if stage == "" && !found {
			temp, err := os.MkdirTemp(queue, modelTempPrefix)
			if err != nil {
				return err
			}
			stage = filepath.Join(temp, "verified")
			defer os.Remove(temp)
			defer os.Remove(stage)
			if err := stageModelBytes(ctx, source, stage, digest, size, clone, reserve, progress); err != nil {
				return err
			}
		}
		folder, known, account = readFolderSource(ctx, true)
		if known && (folder == "" || automatic && !keepFrom(account)) {
			return nil
		}
		if modelChoiceScope(folder, operation) != scope {
			continue
		}
		if found {
			if previous.chosen.Automatic && !automatic {
				next := *previous.chosen
				next.Automatic, next.At = false, choice.At
				enqueueMu.Lock()
				err := replaceChosen(ctx, previous, next)
				enqueueMu.Unlock()
				return err
			}
			return nil
		}
		return publishModelStage(ctx, queue, key, stage, previous, choice)
	}
	return ctx.Err()
}

func modelChoiceScope(folder, operation string) string {
	if folder == "" {
		return "operation:" + operation
	}
	return "folder:" + folder
}

// The NAS keeps a single content name. Local obligations separate provenance
// and admitted destination. An unresolved operation keeps its immutable key
// when it later binds a folder.
func modelChoiceKey(sha string, bounds []provenance.Bound, scope string) string {
	h := sha256.New()
	h.Write(provenance.Marshal(bounds))
	io.WriteString(h, "\x00")
	io.WriteString(h, scope)
	return fmt.Sprintf("%s.%x", sha, h.Sum(nil))
}

func chosenQueueKey(key string) (sha string, model, valid bool) {
	sha, authority, model := strings.Cut(key, ".")
	return sha, model, validSHA256Hex(sha) && (!model || validSHA256Hex(authority))
}

func matchingModelStage(ctx context.Context, queue, key string, choice chosenCopy, progress func(int64)) (queued, bool, error) {
	previous, err := readChosen(queue, key)
	if errors.Is(err, os.ErrNotExist) {
		return previous, false, nil
	}
	if err != nil {
		return previous, false, err
	}
	before := previous.chosen
	if !slices.Equal(before.Bounds, choice.Bounds) || before.Total != choice.Total {
		return previous, false, errUnreadableProvenance
	}
	if before.Model {
		if failure := verifyModelStage(ctx, before.Source, contentdigest.Prefix+previous.sha, choice.Total, progress); failure != nil {
			return previous, false, nil
		}
		return previous, true, nil
	}
	return previous, false, nil
}

func stageModelBytes(ctx context.Context, source, staged, digest string, size int64,
	clone func(source, destination string) error, reserve func(folder string, size int64) error, progress func(int64)) error {
	from, err := fileid.Open(ctx, fileid.Self, source, fileid.Options{})
	if err != nil {
		return err
	}
	defer from.Close()
	source = from.FileID().Path()
	if clone != nil && clone(source, staged) == nil {
		if err := verifyModelStage(ctx, staged, digest, size, progress); err != nil {
			return err
		}
		f, err := os.OpenFile(staged, os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		return errors.Join(f.Sync(), f.Close())
	}
	if reserve == nil {
		reserve = CheckWriteSpace
	}
	if err := reserve(filepath.Dir(staged), size); err != nil {
		return err
	}
	sha := strings.TrimPrefix(digest, contentdigest.Prefix)
	_, err = copyArchiveEntry(ctx, func() (entryFile, error) {
		return openDownloadMember(ctx, filepath.Dir(source), filepath.Base(source), true)
	}, staged, sha, size, progress, nil)
	return err
}

func verifyModelStage(ctx context.Context, staged, digest string, size int64, progress func(int64)) error {
	in, err := openDownloadMember(ctx, filepath.Dir(staged), filepath.Base(staged), true)
	if err != nil {
		return err
	}
	defer in.Close()
	hash := sha256.New()
	read := readerContext{ctx, in}
	count := &progressCounter{report: progress}
	n, err := io.Copy(io.MultiWriter(hash, count), io.LimitReader(read, size))
	if err != nil {
		return err
	}
	if n != size || contentdigest.Hex(hash.Sum(nil)) != digest {
		return errDiffers
	}
	var extra [1]byte
	nExtra, err := read.Read(extra[:])
	if nExtra != 0 || !errors.Is(err, io.EOF) {
		return errors.Join(err, errDiffers)
	}
	return nil
}

func publishModelStage(ctx context.Context, queue, key, stage string, previous queued, choice chosenCopy) error {
	enqueueMu.Lock()
	defer enqueueMu.Unlock()
	current, err := readChosen(queue, key)
	switch {
	case err == nil && (previous.chosen == nil || !current.at.Equal(previous.at)):
		return os.ErrExist
	case errors.Is(err, os.ErrNotExist) && previous.chosen != nil:
		return errStopped
	case err != nil && !errors.Is(err, os.ErrNotExist):
		return err
	}
	if err := os.Rename(stage, choice.Source); err != nil {
		return err
	}
	if err := cas.SyncDir(queue); err != nil {
		return err
	}
	if err := replaceChosen(ctx, previous, choice); err != nil {
		return err
	}
	rememberChosen(previous.pending, chosenResult{folder: choice.Folder, at: choice.At,
		state: ChosenState{State: "waiting", Total: choice.Total}})
	return nil
}

// replaceChosen changes this exact queue generation. Caller holds enqueueMu.
func replaceChosen(ctx context.Context, previous queued, choice chosenCopy) error {
	raw, err := json.Marshal(choice)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	return cas.ChangeLimitContext(ctx, previous.pending, chosenLimit, func(cur []byte) ([]byte, error) {
		var existing chosenCopy
		switch {
		case cur == nil && previous.chosen == nil:
			return raw, nil
		case previous.chosen != nil && json.Unmarshal(cur, &existing) == nil && existing.At.Equal(previous.at):
			return raw, nil
		default:
			return nil, errStopped
		}
	})
}

// discardUnownedModelStages is a startup cleanup. The runtime guards this
// queue against another live owner. The stage slot also excludes work that
// may have started before Config became ready.
func discardUnownedModelStages(ctx context.Context, queue string) {
	select {
	case <-ctx.Done():
		return
	case modelStage <- struct{}{}:
	}
	defer func() { <-modelStage }()
	enqueueMu.Lock()
	defer enqueueMu.Unlock()
	entries, _ := os.ReadDir(queue)
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(queue, name)
		switch {
		case strings.HasPrefix(name, modelTempPrefix) && entry.IsDir():
			staged := filepath.Join(path, "verified")
			if err := os.Remove(staged); err != nil && !errors.Is(err, os.ErrNotExist) {
				logf("model archive staging cleanup: %v", err)
				continue
			}
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				logf("model archive staging cleanup: %v", err)
			}
		default:
			key, stage := strings.CutSuffix(name, modelStageSuffix)
			_, model, valid := chosenQueueKey(key)
			if !stage || !model || !valid || !entry.Type().IsRegular() {
				continue
			}
			if item, err := readChosen(queue, key); errors.Is(err, os.ErrNotExist) ||
				err == nil && (item.chosen == nil || item.chosen.Source != path) {
				if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
					logf("model archive staging cleanup: %v", err)
				}
			}
		}
	}
}

// ResumeStagedModels drops unowned local staging from an interrupted enqueue
// and wakes the existing chosen writer. It runs once at runtime startup.
func ResumeStagedModels(ctx context.Context) {
	if queue, err := queueDir(); err == nil {
		discardUnownedModelStages(ctx, queue)
	}
	ResumeWrites()
}

// cleanupModelStage leaves an exact owned stage to startup recovery if the
// unlink fails. A chosen record is always removed before releasing its bytes.
func cleanupModelStage(choice *chosenCopy) {
	if choice.Model {
		if err := os.Remove(choice.Source); err != nil && !errors.Is(err, os.ErrNotExist) {
			logf("could not release model archive staging: %v", err)
		}
	}
}

func resolveModelChoice(folder string, item queued, owner *modelWriteOccurrence) (queued, error) {
	next := *item.chosen
	next.Folder = folder
	next.At = time.Now().UTC()
	enqueueMu.Lock()
	defer enqueueMu.Unlock()
	if !owner.live() {
		return item, errFolderUnreadable
	}
	if err := replaceChosen(context.Background(), item, next); err != nil {
		return item, fmt.Errorf("bind model archive destination: %w", err)
	}
	item.chosen, item.at = &next, next.At
	return item, nil
}
