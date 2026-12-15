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
	"strings"
	"sync/atomic"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	"github.com/openabstractions/abstraction-download/go/internal/provenance"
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
