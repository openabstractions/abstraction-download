package download

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"

	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	job "github.com/openabstractions/abstraction-job/go"
)

// RestartExtension is the record extension a successor carries:
// {"from":"<predecessor id>"}. The runtime alone writes it.
var RestartExtension = operators.RaiseExtensions[1]

type restartedData struct {
	From string `json:"from"`
}

// RestartedValue is the restarted@1 value naming predecessor.
func RestartedValue(predecessor string) json.RawMessage {
	//unchecked: a struct of one string cannot fail to marshal
	raw, _ := json.Marshal(restartedData{From: predecessor})
	return raw
}

// RestartedFrom names the job rec continues, when rec carries restarted@1.
func RestartedFrom(rec *job.Record) (string, bool) {
	if rec == nil {
		return "", false
	}
	raw, ok := rec.Extensions[RestartExtension]
	if !ok {
		return "", false
	}
	var d restartedData
	if json.Unmarshal(raw, &d) != nil || d.From == "" {
		return "", false
	}
	return d.From, true
}

// endedManaged reports that rec is a cancelled or failed download whose bytes
// live in OA's own work folder, and names that partial. A partial
// beside an app's own destination is the app's and never counts.
func endedManaged(store job.Store, rec *job.Record) (partial string, spec Spec, ok bool) {
	if rec == nil || rec.Kind != Kind || (rec.State != job.StateFailed && rec.State != job.StateCancelled) {
		return "", spec, false
	}
	spec, err := SpecOf(rec)
	if err != nil || !managedSink(rec, spec) {
		return "", spec, false
	}
	partial, _, err = LocalSink(store, rec.ID, spec.Sink)
	if err != nil {
		return "", spec, false
	}
	return partial, spec, true
}

// KeptBytes is the bytes an ended download keeps in OA's work folder: its
// partial's size on disk, zero for every other record.
func KeptBytes(store job.Store, rec *job.Record) int64 {
	partial, _, ok := endedManaged(store, rec)
	if !ok {
		return 0
	}
	info, err := os.Lstat(partial)
	if err != nil || !info.Mode().IsRegular() {
		return 0
	}
	return info.Size()
}

// DeleteKept removes the partial and stages an ended download keeps in OA's
// work folder and answers the bytes freed. The record stays; its
// checkpoint proves nothing once its bytes are gone (resumable reads the
// partial's size).
func DeleteKept(store job.Store, rec *job.Record) (int64, error) {
	partial, _, ok := endedManaged(store, rec)
	if !ok {
		return 0, nil
	}
	freed := KeptBytes(store, rec)
	var errs []error
	// DL-R28's stages are named <partial>.<id>.<epoch>.reuse.
	stages, _ := filepath.Glob(globEscape(partial) + ".*.reuse")
	for _, path := range append([]string{partial}, stages...) {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			errs = append(errs, err)
		}
	}
	if err := errors.Join(errs...); err != nil {
		return 0, err
	}
	return freed, nil
}

// adoptRestarted moves the predecessor's partial into rec's own work folder
// when rec carries restarted@1, and writes its proven ranges as rec's
// checkpoint under rec's lease. handled is true when rec is a
// successor: a successor never adopts another job's bytes. A predecessor whose
// partial is gone leaves rec to start in DL-R44's order.
func (r *Runner) adoptRestarted(ctx context.Context, rec *job.Record, spec Spec, epoch int64, partial string) (handled bool, err error) {
	from, ok := RestartedFrom(rec)
	if !ok {
		return false, nil
	}
	if !managedSink(rec, spec) {
		return true, nil
	}
	old, err := r.Store.Load(from)
	if err != nil {
		return true, nil
	}
	oldPartial, oldSpec, ok := endedManaged(r.Store, old)
	if !ok || oldSpec.Artifact.Size != spec.Artifact.Size || !sameDigest(oldSpec.Artifact.Digest, spec.Artifact.Digest) {
		return true, nil
	}
	// A link or another kind of file at the old path is never followed.
	if info, err := os.Lstat(oldPartial); err != nil || !info.Mode().IsRegular() {
		return true, nil
	}
	if rec.Progress.Done > 0 {
		// The checkpoint is written before the bytes move, so a crash in
		// between finishes the move here. A successor whose file already
		// exists keeps it.
		if _, err := os.Lstat(partial); errors.Is(err, os.ErrNotExist) {
			_ = movePartial(oldPartial, partial)
		}
		return true, nil
	}
	cp, err := CheckpointOf(old)
	if err != nil {
		return true, nil
	}
	ranges, err := resumable(old, oldPartial)
	if err != nil || len(ranges) == 0 || ctx.Err() != nil {
		return true, ctx.Err()
	}
	cp.Verified = ranges
	_, err = r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
		rr.Progress.Done = ranges.Total()
		rr.Progress.Total = spec.Artifact.Size
		rr.Progress.UpdatedAt = job.At(time.Now())
		return setCheckpoint(rr, cp)
	})
	if err != nil {
		return true, err
	}
	if err := movePartial(oldPartial, partial); err != nil {
		return true, err
	}
	updated, err := r.Store.Load(rec.ID)
	if err != nil {
		return true, err
	}
	*rec = *updated
	return true, nil
}

// movePartial gives dst the bytes of src and removes src's name.
func movePartial(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	_ = os.Remove(dst)
	if err := os.Rename(src, dst); err == nil {
		return nil
	}
	if err := linkPartial(src, dst); err != nil {
		return err
	}
	return os.Remove(src)
}

// globEscape quotes the pattern characters of a literal path for filepath.Glob.
func globEscape(path string) string {
	out := make([]rune, 0, len(path))
	for _, c := range path {
		if c == '*' || c == '?' || c == '[' {
			out = append(out, '[', c, ']')
			continue
		}
		out = append(out, c)
	}
	return string(out)
}

// KeepsPartial reports that rec is an ended download whose bytes stay in
// OA's work folder until the person deletes them or tries again.
func KeepsPartial(rec *job.Record) bool {
	if rec == nil || rec.Kind != Kind || (rec.State != job.StateFailed && rec.State != job.StateCancelled) {
		return false
	}
	spec, err := SpecOf(rec)
	return err == nil && managedSink(rec, spec)
}

// SourceWord is where rec's delivered bytes came from, by its provenance
// record: "internet" when only its own sources delivered.
// Reused bytes carry bounds that do not say whether the network folder or
// this computer held them, and a record without provenance says nothing:
// both answer "".
func SourceWord(rec *job.Record) string {
	if rec == nil || rec.Kind != Kind || rec.State != job.StateComplete {
		return ""
	}
	raw, ok := rec.Extensions[ProvenanceExtension]
	if !ok {
		return ""
	}
	spec, err := SpecOf(rec)
	if err != nil {
		return ""
	}
	doc, err := decodeProvenance(raw, len(spec.Sources))
	if err != nil || len(doc.Sources) == 0 || len(doc.Bounds) != 0 {
		return ""
	}
	return "internet"
}
