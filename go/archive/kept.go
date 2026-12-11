package archive

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"

	cas "github.com/openabstractions/abstraction-cas/go"
	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

// Kept copies (ruling m-2, decisions/RULING-2026-12-05-big-batch.md
// section 2): the person keeps a model file this PC holds in the download
// archive, and may then remove the PC's copy. The copy is the chosen
// write-back (KeepChosen), which resumes its partial after a restart. Kept
// shows a copy as in the archive while this account's archive state holds a
// full hash of the content-name entry <folder>\sha256\<hex> equal to its
// name, taken at the entry's present occurrence: its file and folder
// identities, size and time. That record is for display. A removal proves
// the copy with ProveKept, which hashes the entry in full again.

// Kept states, in ChosenState.State.
const (
	// KeptNoArchive: no download archive is set.
	KeptNoArchive = "no_archive"
	// KeptAbsent: the archive holds no entry of this size under its
	// content name.
	KeptAbsent = "absent"
	// KeptPresent: an entry of this size is there and was not verified.
	KeptPresent = "present"
	// KeptWaiting and KeptCopying: a chosen copy is queued or writing.
	KeptWaiting = "waiting"
	KeptCopying = "copying"
	// KeptNoRoom: the last copy found too little free space.
	KeptNoRoom = "no_room"
	// KeptInArchive: the entry is verified.
	KeptInArchive = "in_archive"
	// KeptVerifying: ProveKept is hashing the entry.
	KeptVerifying = "verifying"
	// KeptUnreachable: the archive folder did not answer in time.
	KeptUnreachable = "unreachable"
	// KeptUnknownSource: the file's download source is unknown, so the
	// archive gets no new entry of it (KeepCopy).
	KeptUnknownSource = "unknown_source"
)

// ErrNotKept refuses an action that needs a verified archive copy.
var ErrNotKept = errors.New("the download archive holds no verified copy of the file")

// ErrKeptBusy: another full hash of the archive holds the archive's single
// proof slot, or proves the same entry.
var ErrKeptBusy = errors.New("the download archive is checking another file")

const keptFolderName = "archive-verified"

type keptRecord struct {
	Folder string `json:"folder"`
	Key    string `json:"key"`
	Size   int64  `json:"size"`
}

func keptPath(sha string) (string, error) {
	dir, err := stateDir()
	if err != nil {
		return "", err
	}
	if !validSHA256Hex(sha) {
		return "", errBadDigest
	}
	return filepath.Join(dir, keptFolderName, sha+".json"), nil
}

// recordKept writes the verification of sha's entry. It runs after every
// full hash that found the entry's bytes equal to sha.
func recordKept(folder, sha, key string, size int64) {
	path, err := keptPath(sha)
	if err != nil || key == "" {
		return
	}
	raw, err := json.Marshal(keptRecord{Folder: folder, Key: key, Size: size})
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		logf("could not record the verified copy %s: %v", sha, err)
		return
	}
	temp := path + ".new"
	if err := os.WriteFile(temp, raw, 0600); err != nil {
		logf("could not record the verified copy %s: %v", sha, err)
		return
	}
	if err := os.Rename(temp, path); err != nil {
		os.Remove(temp)
		logf("could not record the verified copy %s: %v", sha, err)
		return
	}
	signalKept()
}

func readKept(sha string) (keptRecord, bool) {
	path, err := keptPath(sha)
	if err != nil {
		return keptRecord{}, false
	}
	raw, err := cas.ReadLimit(path, 4<<10)
	if err != nil {
		return keptRecord{}, false
	}
	var record keptRecord
	if json.Unmarshal(raw, &record) != nil || record.Folder == "" || record.Key == "" || record.Size <= 0 {
		return keptRecord{}, false
	}
	return record, true
}

// keptSignal wakes WaitKept callers when a chosen copy or a verification
// changes.
var keptSignal struct {
	sync.Mutex
	ch chan struct{}
}

func keptChanged() <-chan struct{} {
	keptSignal.Lock()
	defer keptSignal.Unlock()
	if keptSignal.ch == nil {
		keptSignal.ch = make(chan struct{})
	}
	return keptSignal.ch
}

func signalKept() {
	keptSignal.Lock()
	defer keptSignal.Unlock()
	if keptSignal.ch != nil {
		close(keptSignal.ch)
		keptSignal.ch = nil
	}
}

// Kept is the archive's copy of the file whose SHA-256 is sha and whose
// size is size: a chosen copy's progress from this process's write-back
// queue, or the content-name entry as it is now, read within the probe
// bound and ctx.
func Kept(ctx context.Context, sha string, size int64) (ChosenState, error) {
	if !validSHA256Hex(sha) || size <= 0 {
		return ChosenState{}, errBadDigest
	}
	folder, known := currentFolderContext(ctx)
	if !known {
		return ChosenState{}, errFolderUnreadable
	}
	if folder == "" {
		return ChosenState{State: KeptNoArchive}, nil
	}
	if got, ok := proving.Load(sha); ok {
		p := got.(*keptProof)
		return ChosenState{State: KeptVerifying, Done: p.done.Load(), Total: p.total}, nil
	}
	queue, err := queueDir()
	if err != nil {
		return ChosenState{}, err
	}
	item, err := readChosen(queue, sha)
	if err == nil && item.chosen.Folder == folder {
		state := ChosenState{State: KeptWaiting, Total: item.chosen.Total}
		if got, ok := chosenResults.Load(item.pending); ok {
			if r := got.(*chosenResult); r.folder == folder && r.at.Equal(item.at) && r.err == nil && r.state.State == KeptCopying {
				state = r.state
			}
		}
		return state, nil
	}
	_, info, key, err := openArchiveMember(ctx, folder, "sha256/"+sha, false, probeTimeout)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if got, ok := chosenResults.Load(item.pending); ok {
			if r := got.(*chosenResult); r.folder == folder && r.state.State == KeptNoRoom {
				return ChosenState{State: KeptNoRoom, Total: size}, nil
			}
		}
		return ChosenState{State: KeptAbsent, Total: size}, nil
	case err != nil:
		return ChosenState{State: KeptUnreachable, Total: size}, nil
	case !info.Mode().IsRegular() || info.Size() != size:
		return ChosenState{State: KeptAbsent, Total: size}, nil
	}
	if record, ok := readKept(sha); ok && record.Folder == folder && record.Key == key && record.Size == size {
		return ChosenState{State: KeptInArchive, Done: size, Total: size}, nil
	}
	return ChosenState{State: KeptPresent, Total: size}, nil
}

// proving holds the ProveKept hash of each entry in progress, by SHA-256.
var proving sync.Map

type keptProof struct {
	total   int64
	done    atomic.Int64
	percent atomic.Int64
}

// hashed counts n more bytes hashed and wakes WaitKept at each whole
// percent.
func (p *keptProof) hashed(n int) {
	done := p.done.Add(int64(n))
	if percent := done * 100 / p.total; p.percent.Swap(percent) != percent {
		signalKept()
	}
}

type countedReader struct {
	io.Reader
	count func(int)
}

func (r countedReader) Read(b []byte) (int, error) {
	n, err := r.Reader.Read(b)
	r.count(n)
	return n, err
}

// ProveKept hashes the archive's content-name entry of sha in full, within
// ctx, and answers nil when its bytes are sha's and its size is size. The
// entry's stall bound applies to each read. same then answers nil while the
// entry is still the occurrence that hash read, from the archive alone, and
// an error wrapping ErrNotKept otherwise. ProveKept answers ErrNotKept for
// an entry that is absent or differs, ErrKeptBusy while another full hash
// runs, and the read's error for an archive that stalls or does not answer.
func ProveKept(ctx context.Context, sha string, size int64) (same func(context.Context) error, err error) {
	if !validSHA256Hex(sha) || size <= 0 {
		return nil, errBadDigest
	}
	folder, known := currentFolderContext(ctx)
	if !known {
		return nil, errFolderUnreadable
	}
	if folder == "" {
		return nil, ErrNotKept
	}
	progress := &keptProof{total: size}
	if _, busy := proving.LoadOrStore(sha, progress); busy {
		return nil, ErrKeptBusy
	}
	signalKept()
	defer func() {
		proving.Delete(sha)
		signalKept()
	}()
	result, err := runChosenProof(ctx, func(work *archiveProofWork) (chosenResult, error) {
		return readChosenFinal(ctx, folder, sha, nil, progress.hashed, work)
	})
	switch {
	case errors.Is(err, errSlow):
		return nil, ErrKeptBusy
	case errors.Is(err, errStalled):
		return nil, err
	case ctx.Err() != nil:
		// The deadline may pass after a hash that succeeded: the caller
		// still gets an error, never a nil proof.
		return nil, errors.Join(ctx.Err(), err)
	case err != nil:
		return nil, errors.Join(ErrNotKept, err)
	case result.state.Total != size:
		return nil, ErrNotKept
	}
	key := result.proof.key
	return func(ctx context.Context) error {
		if now, known := currentFolderContext(ctx); !known || now != folder {
			return ErrNotKept
		}
		_, _, now, err := openArchiveMember(ctx, folder, "sha256/"+sha, false, probeTimeout)
		if err != nil || now != key {
			return errors.Join(ErrNotKept, err)
		}
		return nil
	}, nil
}

// KeepCopy keeps the verified local file source, whose SHA-256 is sha, in
// the archive as a chosen copy, and answers Kept's state after queueing it.
// open says the file's download source was open (DL-R54): the copy then
// writes an entry with no bound. A file of unknown source is only verified
// against an entry already there, and answers KeptUnknownSource when there
// is none.
func KeepCopy(ctx context.Context, source, sha string, size int64, open bool) (ChosenState, error) {
	state, err := Kept(ctx, sha, size)
	if err != nil {
		return state, err
	}
	switch state.State {
	case KeptNoArchive, KeptInArchive, KeptWaiting, KeptCopying, KeptUnreachable:
		return state, nil
	case KeptPresent:
		if !open {
			// A file of unknown source makes no entry: the entry already
			// there is hashed where it is, and nothing is written (DL-R62).
			// A queued write would make the entry with open provenance if
			// the entry went before the writer ran.
			verify := func() { _, _ = ProveKept(context.WithoutCancel(ctx), sha, size) }
			if writeAsync {
				go verify()
			} else {
				verify()
			}
			return Kept(ctx, sha, size)
		}
	default:
		if !open {
			return ChosenState{State: KeptUnknownSource, Total: size}, nil
		}
	}
	if _, err := KeepChosen(source, sha, []provenance.Bound{}); err != nil && !errors.Is(err, errChosenHandoff) {
		return ChosenState{}, err
	}
	return Kept(ctx, sha, size)
}

// WaitKept answers Kept's state once it differs from seen's token (Token),
// or when ctx ends.
func WaitKept(ctx context.Context, sha string, size int64, seen string) (ChosenState, error) {
	for {
		changed := keptChanged()
		state, err := Kept(ctx, sha, size)
		if err != nil || seen == "" || state.Token() != seen {
			return state, err
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return state, nil
		}
	}
}

// Token names a state for WaitKept: its name, and for a copy in progress
// the whole percent copied or hashed.
func (s ChosenState) Token() string {
	if (s.State == KeptCopying || s.State == KeptVerifying) && s.Total > 0 {
		return s.State + ":" + strconv.FormatInt(s.Done*100/s.Total, 10)
	}
	return s.State
}
