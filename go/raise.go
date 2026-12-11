package download

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"

	cas "github.com/openabstractions/abstraction-cas/go"
	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	job "github.com/openabstractions/abstraction-job/go"
)

// RaiseExtension is the record extension a raise writes: the person's
// "Download now", {"class":"interactive"} (DL-O3). The runtime alone writes
// it, and it outranks schedule@1 (DL-R46). It is not settable at submission
// (submit_extensions does not name it), so JOB-A20 drops it from one.
var RaiseExtension = operators.RaiseExtensions[0]

// RaisesName is the raises file's name in the runtime's state folder.
const RaisesName = "download-raises.json"

// maxRaises bounds the raises the runtime keeps before their records carry
// them.
const maxRaises = 4096

// raisesFileMax bounds the raises file: maxRaises ids of up to a kibibyte.
const raisesFileMax = maxRaises << 10

// Raised reports that rec carries a raise.
func Raised(rec *job.Record) bool {
	if rec == nil {
		return false
	}
	raw, ok := rec.Extensions[RaiseExtension]
	if !ok {
		return false
	}
	var hint scheduleHint
	return json.Unmarshal(raw, &hint) == nil && Class(hint.Class) == ClassInteractive
}

// setRaised writes a raise into rec. The runner calls it under the job's
// lease.
func setRaised(rec *job.Record) {
	if rec.Extensions == nil {
		rec.Extensions = map[string]json.RawMessage{}
	}
	//unchecked: a struct of one string cannot fail to marshal
	raw, _ := json.Marshal(scheduleHint{Class: string(ClassInteractive)})
	rec.Extensions[RaiseExtension] = raw
}

// Raises are the downloads the person raised whose records do not carry the
// raise yet. A runtime keeps them in Path, beside its other download state,
// so a raise outlives a restart until the runner writes it into the record
// the next time it holds the lease (DL-O3). The zero value keeps them in
// memory. Safe for concurrent use.
type Raises struct {
	Path string

	mu     sync.Mutex
	ids    []string
	loaded bool
	// live reports that job id is still unfinished. A full store forgets
	// the raises of jobs that ended or are gone before it refuses one.
	live    func(id string) bool
	changes changeSignal
}

// changed is closed at the next new raise. A nil Raises never changes.
func (r *Raises) changed() <-chan struct{} {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.changes.next()
}

// SetLive gives the store the check a full store forgets ended jobs by.
func (r *Raises) SetLive(live func(id string) bool) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.live = live
}

func (r *Raises) load() {
	if r.loaded {
		return
	}
	r.loaded = true
	if r.Path == "" {
		return
	}
	raw, err := readRaises(r.Path)
	if err != nil {
		return
	}
	// An unreadable file holds no raise: the person can raise again, and
	// the records already raised carry their own.
	var ids []string
	if json.Unmarshal(raw, &ids) == nil {
		r.ids = ids[:min(len(ids), maxRaises)]
	}
}

func (r *Raises) save() error {
	if r.Path == "" {
		return nil
	}
	raw, err := json.Marshal(r.ids)
	if err != nil {
		return err
	}
	// cas creates the folder and retries the rename while another program
	// briefly holds the last version, as a scanner does on Windows.
	return cas.ReplaceLimit(r.Path, raisesFileMax, raw)
}

// errTooManyRaises refuses a raise past maxRaises.
var errTooManyRaises = errors.New("download: too many raises are waiting for their records")

// Raise keeps job id raised until its record carries it.
func (r *Raises) Raise(id string) error {
	if r == nil {
		return errors.New("download: this runtime keeps no raises")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.load()
	if slices.Contains(r.ids, id) {
		return nil
	}
	if len(r.ids) >= maxRaises && r.live != nil {
		r.ids = slices.DeleteFunc(r.ids, func(kept string) bool { return !r.live(kept) })
	}
	if len(r.ids) >= maxRaises {
		return errTooManyRaises
	}
	r.ids = append(r.ids, id)
	r.changes.fire()
	// A raise the file cannot keep still holds until a restart: the
	// person's Download now works, and the error says what was not kept.
	if err := r.save(); err != nil {
		return fmt.Errorf("%w: %w", ErrRaiseNotKept, err)
	}
	return nil
}

// ErrRaiseNotKept is a raise that holds in memory and that the raises file
// could not keep across a restart.
var ErrRaiseNotKept = errors.New("download: the raise holds until a restart; its file could not be written")

// Has reports that job id is raised and its record does not carry it yet.
func (r *Raises) Has(id string) bool {
	if r == nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.load()
	return slices.Contains(r.ids, id)
}

// settle forgets job id: its record carries the raise, or the job ended.
func (r *Raises) settle(id string) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.load()
	if i := slices.Index(r.ids, id); i >= 0 {
		r.ids = slices.Delete(r.ids, i, i+1)
		_ = r.save()
	}
}

// IsRaised reports that job rec is raised: its record carries the raise, or
// the runtime keeps it until the record does.
func (r *Raises) IsRaised(rec *job.Record) bool {
	return rec != nil && (Raised(rec) || r.Has(rec.ID))
}

// EffectiveClass is the class the scheduler uses for rec: a raise, then a class
// the runtime set, then the record's own schedule@1 [DL-R46, DL-O3].
func EffectiveClass(rec *job.Record, raises *Raises, classes *Classes) Class {
	if raises.IsRaised(rec) {
		return ClassInteractive
	}
	if class, ok := classes.get(rec.ID); ok {
		return class
	}
	return ClassOf(rec)
}
