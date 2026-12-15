package archive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

func chosenSource(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "model.bin")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestKeepChosenCopiesSmallBoundFileWithOrdinaryKeepOff(t *testing.T) {
	folder := fixture(t)
	keepMinBytes = 50 << 20
	if err := SetKeep(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	data := []byte("explicitly chosen ordinary fixture bytes")
	w := wantOf(data)
	source := chosenSource(t, data)
	entry := mustEntry(t, folder, w.SHA256)
	bound := provenance.Bound{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "fixture"}
	bounds := []provenance.Bound{bound}
	KeepBoundedFor(source, w.SHA256, "fixture", bounds)
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ordinary Keep made an archive entry: %v", err)
	}
	oldBefore := beforeRename
	t.Cleanup(func() { beforeRename = oldBefore })
	calls := 0
	beforeRename = func() {
		calls++
		if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("partial was visible as a final entry: %v", err)
		}
		got, err := KeepChosen("", w.SHA256, nil)
		if err != nil || got != (ChosenState{State: "copying", Done: w.Bytes, Total: w.Bytes}) {
			t.Fatalf("state before publication = %+v, %v", got, err)
		}
	}
	want := ChosenState{State: "in_archive", Done: w.Bytes, Total: w.Bytes}
	if got, err := KeepChosen(source, w.SHA256, bounds); err != nil || got != want {
		t.Fatalf("chosen copy = %+v, %v", got, err)
	}
	first, err := os.Stat(entry)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("final bytes differ: %v", err)
	}
	if got, present, err := readSidecar(context.Background(), folder, w.SHA256); err != nil || !present || !slices.Equal(got, bounds) {
		t.Fatalf("final provenance absent or different: %v", err)
	}
	if got, err := os.ReadFile(source); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("local source changed: %v", err)
	}
	chosenResults.Clear()
	forgetRun()
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != want {
		t.Fatalf("final after restart = %+v, %v", got, err)
	}
	if got, err := KeepChosen(source, w.SHA256, bounds); err != nil || got != want {
		t.Fatalf("repeat choice = %+v, %v", got, err)
	}
	last, err := os.Stat(entry)
	if err != nil || !os.SameFile(first, last) || calls != 1 {
		t.Fatalf("final was published again or changed: %v, %d publications", err, calls)
	}
}

func TestKeepChosenRestartReadbackWaitsForAFullFreshHash(t *testing.T) {
	folder := fixture(t)
	data := bytes.Repeat([]byte("stored model readback"), 1024)
	w := wantOf(data)
	putEntry(t, folder, w.SHA256, data)
	oldProbe, oldReader := probeTimeout, archiveMemberHashReader
	probeTimeout = time.Second
	t.Cleanup(func() { probeTimeout, archiveMemberHashReader = oldProbe, oldReader })
	started, held, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(func() {
		release()
		<-finished
	})
	var observations atomic.Int32
	archiveMemberHashReader = func(source io.Reader) io.Reader {
		if observations.Add(1) != 1 {
			return source
		}
		signal := sync.OnceFunc(func() { close(started) })
		return archiveRepairReadFunc(func(buf []byte) (int, error) {
			signal()
			<-held
			return source.Read(buf)
		})
	}
	var first ChosenState
	var firstErr error
	go func() {
		defer close(finished)
		first, firstErr = KeepChosen("", w.SHA256, nil)
	}()
	select {
	case <-started:
	case <-finished:
		t.Fatalf("readback settled before hashing: %+v, %v", first, firstErr)
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	// Let the short metadata window elapse while the one owner still
	// holds an ordinary fixture read. Its own stall bound is unchanged.
	timer := time.NewTimer(probeTimeout)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-finished:
		t.Fatalf("metadata timer settled a live hash: %+v, %v", first, firstErr)
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != (ChosenState{State: "waiting", Total: w.Bytes}) || observations.Load() != 1 {
		t.Fatalf("overlapping readback = %+v, %v, %d observations", got, err, observations.Load())
	}
	release()
	<-finished
	want := ChosenState{State: "in_archive", Done: w.Bytes, Total: w.Bytes}
	if firstErr != nil || first != want {
		t.Fatalf("verified readback = %+v, %v", first, firstErr)
	}
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != want || observations.Load() != 2 {
		t.Fatalf("later query did not hash anew: %+v, %v, %d observations", got, err, observations.Load())
	}
}

func TestKeepChosenRetainsTimedOutMetadataThroughItsNativeReturn(t *testing.T) {
	folder := fixture(t)
	data := []byte("ordinary archive metadata fixture")
	w := wantOf(data)
	putEntry(t, folder, w.SHA256, data)
	oldProbe, oldOpen := probeTimeout, archiveMemberOpen
	probeTimeout, writeAsync = time.Second, true
	ctx, cancel := context.WithTimeout(t.Context(), oldProbe+oldProbe)
	defer cancel()
	started, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	defer release()
	t.Cleanup(func() {
		select {
		case chosenProof <- struct{}{}:
			<-chosenProof
		case <-time.After(oldProbe):
			t.Error("metadata proof did not dispose its held work")
		}
		probeTimeout, archiveMemberOpen = oldProbe, oldOpen
	})
	var opens atomic.Int32
	archiveMemberOpen = func(ctx context.Context, folder, relative string, read bool) (*restoreFile, error) {
		if read && relative == "sha256/"+w.SHA256 {
			if opens.Add(1) == 1 {
				close(started)
			}
			<-held
		}
		return oldOpen(ctx, folder, relative, read)
	}
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != (ChosenState{State: "waiting"}) {
		t.Fatalf("initial admitted probe = %+v, %v", got, err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	request := activeChosenRead(t)
	for range 3 {
		if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != (ChosenState{State: "waiting"}) {
			t.Fatalf("overlapping probe = %+v, %v", got, err)
		}
	}
	select {
	case <-request.done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if got, err := KeepChosen("", w.SHA256, nil); !errors.Is(err, errSlow) || got != (ChosenState{}) {
		t.Fatalf("timed-out metadata = %+v, %v", got, err)
	}
	for range 3 {
		got, err := KeepChosen("", w.SHA256, nil)
		if err != nil && !errors.Is(err, errSlow) || err == nil && got != (ChosenState{State: "waiting"}) {
			t.Fatalf("refused replacement probe = %+v, %v", got, err)
		}
	}
	chosenReader.Lock()
	active := chosenReader.active
	chosenReader.Unlock()
	if active != nil {
		select {
		case <-active.done:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if got := opens.Load(); got != 1 {
		t.Fatalf("timed-out native open was replaced: %d attempts", got)
	}
}

func activeChosenRead(t *testing.T) *chosenObservation {
	t.Helper()
	chosenReader.Lock()
	defer chosenReader.Unlock()
	if chosenReader.active == nil {
		t.Fatal("no chosen archive read is attached")
	}
	return chosenReader.active
}

func TestKeepChosenDelayedObservationRefusesAChangedFinal(t *testing.T) {
	for _, change := range []string{"removed", "replaced", "provenance", "unchanged"} {
		t.Run(change, func(t *testing.T) {
			folder := fixture(t)
			writeAsync = true
			data := []byte("async completed archive observation")
			w := wantOf(data)
			entry := putEntry(t, folder, w.SHA256, data)
			oldReader := archiveMemberHashReader
			started, held := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(held) })
			defer release()
			t.Cleanup(func() { archiveMemberHashReader = oldReader })
			archiveMemberHashReader = func(source io.Reader) io.Reader {
				signal := sync.OnceFunc(func() { close(started) })
				return archiveRepairReadFunc(func(buf []byte) (int, error) {
					signal()
					<-held
					return source.Read(buf)
				})
			}
			ctx, cancel := context.WithTimeout(t.Context(), probeTimeout+probeTimeout)
			defer cancel()
			if got, err := KeepChosen("", w.SHA256, nil); err != nil || got.State != "waiting" {
				t.Fatalf("initial asynchronous readback = %+v, %v", got, err)
			}
			request := activeChosenRead(t)
			t.Cleanup(func() {
				select {
				case <-request.done:
				case <-time.After(probeTimeout):
					t.Error("the archive observation did not settle")
				}
			})
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			release()
			select {
			case <-request.done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			chosenReader.Lock()
			completed := chosenReader.completed
			chosenReader.Unlock()
			if completed == nil || completed.result.proof == nil || completed.result.state.State != "in_archive" {
				t.Fatal("the actual archive hash and provenance read did not complete")
			}
			wantErr := errChosenHandoff
			switch change {
			case "removed":
				if err := os.Remove(entry); err != nil {
					t.Fatal(err)
				}
				wantErr = os.ErrNotExist
			case "replaced":
				if err := os.Rename(entry, entry+".fixture-old"); err != nil {
					t.Fatal(err)
				}
				putEntry(t, folder, w.SHA256, data)
				wantErr = errArchiveOccurrence
			case "provenance":
				bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "fixture"}}
				if err := writeSidecar(ctx, folder, w.SHA256, bounds); err != nil {
					t.Fatal(err)
				}
				wantErr = errChosenEntry
			}
			if got, err := KeepChosen("", w.SHA256, nil); !errors.Is(err, wantErr) || got != (ChosenState{}) {
				t.Fatalf("delayed observation = %+v, %v, want %v", got, err, wantErr)
			}
			chosenReader.Lock()
			completed = chosenReader.completed
			chosenReader.Unlock()
			if completed != nil {
				t.Fatal("the delivered observation remained available")
			}
		})
	}
}

func TestKeepChosenResumesOfflinePartialFromDurableQueue(t *testing.T) {
	folder := fixture(t)
	data := bytes.Repeat([]byte("fixture"), 1024)
	w := wantOf(data)
	source := chosenSource(t, data)
	prefix := data[:len(data)/2]
	partial := putNamed(t, folder, "sha256/"+w.SHA256+".partial", prefix)
	partialInfo, err := os.Stat(partial)
	if err != nil {
		t.Fatal(err)
	}
	// Windows reads a file's identity lazily by path; read it now, before
	// the resumed copy renames the partial to its final name.
	os.SameFile(partialInfo, partialInfo)
	offline := folder + "-offline"
	if err := os.Rename(folder, offline); err != nil {
		t.Fatal(err)
	}
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err != nil || got.State != "waiting" {
		t.Fatalf("offline choice = %+v, %v", got, err)
	}
	if err := SetKeep(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	queue, _ := queueDir()
	item, err := readChosen(queue, w.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	item.chosen.At = time.Now().Add(-8 * 24 * time.Hour)
	raw, err := json.Marshal(item.chosen)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(item.pending, raw, 0600); err != nil {
		t.Fatal(err)
	}
	oldLimit := queueMaxBytes
	queueMaxBytes = 1
	t.Cleanup(func() { queueMaxBytes = oldLimit })
	chosenResults.Clear()
	forgetRun()
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got.State != "waiting" {
		t.Fatalf("offline after restart = %+v, %v", got, err)
	}
	if err := os.Rename(offline, folder); err != nil {
		t.Fatal(err)
	}
	// This volume has room for the verified remainder above its reserve.
	// Reserving the full original size would refuse this actual resume.
	volumeSpace = func(string) (int64, int64, error) {
		return 100 + w.Bytes - int64(len(prefix)), 1000, nil
	}
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got.State != "in_archive" || got.Done != w.Bytes {
		t.Fatalf("resumed = %+v, %v", got, err)
	}
	final, err := os.Stat(mustEntry(t, folder, w.SHA256))
	if err != nil || !os.SameFile(partialInfo, final) {
		t.Fatalf("resume did not use the original partial: %v", err)
	}
	if _, err := os.Lstat(item.pending); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("completed copy still queued: %v", err)
	}
}

func TestKeepChosenFullDropsQueueAndKeepsPartialForNextChoice(t *testing.T) {
	folder := fixture(t)
	data := []byte("a small full-volume fixture")
	w := wantOf(data)
	source := chosenSource(t, data)
	prefix := data[:len(data)/2]
	partial := putNamed(t, folder, "sha256/"+w.SHA256+".partial", prefix)
	space := volumeSpace
	volumeSpace = func(string) (int64, int64, error) { return 0, 1000, nil }
	want := ChosenState{State: "no_room", Done: int64(len(prefix)), Total: w.Bytes}
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err != nil || got != want {
		t.Fatalf("full choice = %+v, %v", got, err)
	}
	queue, _ := queueDir()
	if _, err := readChosen(queue, w.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("full copy is still queued: %v", err)
	}
	volumeSpace = space
	if got, err := KeepChosen("", w.SHA256, nil); err != nil || got != want {
		t.Fatalf("status read enqueued a full copy again: %+v, %v", got, err)
	}
	if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, prefix) {
		t.Fatalf("full copy lost its partial: %v", err)
	}
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err != nil || got.State != "in_archive" {
		t.Fatalf("explicit retry = %+v, %v", got, err)
	}
}

func TestKeepChosenInvalidPartialNeedsSpaceForAFullCopy(t *testing.T) {
	folder := fixture(t)
	data := []byte("partial space must follow verified bytes")
	w := wantOf(data)
	source := chosenSource(t, data)
	wrong := sameSizeWrong(data[:len(data)/2], 0)
	partial := putNamed(t, folder, "sha256/"+w.SHA256+".partial", wrong)
	volumeSpace = func(string) (int64, int64, error) {
		return 100 + w.Bytes - int64(len(wrong)), 1000, nil
	}
	want := ChosenState{State: "no_room", Total: w.Bytes}
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err != nil || got != want {
		t.Fatalf("unverified prefix received space credit: %+v, %v", got, err)
	}
	if got, err := os.ReadFile(partial); err != nil || !bytes.Equal(got, wrong) {
		t.Fatalf("unverified prefix changed before full reserve: %v", err)
	}
	entry := mustEntry(t, folder, w.SHA256)
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("full refusal published an entry: %v", err)
	}
	volumeSpace = func(string) (int64, int64, error) { return 100 + w.Bytes, 1000, nil }
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err != nil || got.State != "in_archive" {
		t.Fatalf("full retry with adequate space: %+v, %v", got, err)
	}
}

func TestKeepChosenRefusesMissingProvenanceAndPreservesExistingEntries(t *testing.T) {
	folder := fixture(t)
	data := []byte("verified ordinary fixture data")
	w := wantOf(data)
	source := chosenSource(t, data)
	bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "fixture"}}
	if got, err := KeepChosen(source, w.SHA256, nil); !errors.Is(err, errUnreadableProvenance) || got != (ChosenState{}) {
		t.Fatalf("missing provenance = %+v, %v", got, err)
	}
	queue, _ := queueDir()
	if _, err := readChosen(queue, w.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("proofless copy queued: %v", err)
	}
	wrong := sameSizeWrong(data, 0)
	entry := putEntry(t, folder, w.SHA256, wrong)
	if got, err := KeepChosen(source, w.SHA256, bounds); !errors.Is(err, errChosenEntry) || got != (ChosenState{}) {
		t.Fatalf("same-size unproved entry = %+v, %v", got, err)
	}
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, wrong) {
		t.Fatalf("unproved existing entry changed: %v", err)
	}
	// Use a separately written, correct member with another recorded bound.
	data = []byte("a different ordinary fixture")
	w = wantOf(data)
	source = chosenSource(t, data)
	entry = putEntry(t, folder, w.SHA256, data)
	other := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "other"}}
	if err := writeSidecar(context.Background(), folder, w.SHA256, other); err != nil {
		t.Fatal(err)
	}
	// Ruling AN: a valid final entry is left as it is, with the provenance
	// its writer left. Its bytes are in the archive.
	if got, err := KeepChosen(source, w.SHA256, bounds); err != nil || got != (ChosenState{State: "in_archive", Done: w.Bytes, Total: w.Bytes}) {
		t.Fatalf("different existing bound = %+v, %v", got, err)
	}
	if got, present, err := readSidecar(context.Background(), folder, w.SHA256); err != nil || !present || !slices.Equal(got, other) {
		t.Fatalf("existing provenance changed: %v", err)
	}
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("existing entry changed: %v", err)
	}
}

func TestKeepChosenDropsAChangedLocalSource(t *testing.T) {
	folder := fixture(t)
	offline := folder + "-offline"
	if err := os.Rename(folder, offline); err != nil {
		t.Fatal(err)
	}
	data := []byte("chosen local source fixture")
	w := wantOf(data)
	source := chosenSource(t, data)
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err != nil || got.State != "waiting" {
		t.Fatalf("initial choice = %+v, %v", got, err)
	}
	if err := os.WriteFile(source, sameSizeWrong(data, 0), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(offline, folder); err != nil {
		t.Fatal(err)
	}
	oldLog := logf
	t.Cleanup(func() { logf = oldLog })
	var notices []string
	logf = func(format string, values ...any) { notices = append(notices, fmt.Sprintf(format, values...)) }
	for range 2 {
		if got, err := KeepChosen("", w.SHA256, nil); !errors.Is(err, errDiffers) || got != (ChosenState{}) {
			t.Fatalf("changed source = %+v, %v", got, err)
		}
	}
	if len(notices) != 1 || !strings.Contains(notices[0], w.SHA256) {
		t.Fatalf("changed source logged %d times", len(notices))
	}
	entry := mustEntry(t, folder, w.SHA256)
	for _, path := range []string{entry, entry + ".partial"} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("refusal left archive bytes: %v", err)
		}
	}
}

func TestKeepChosenStopsOnKnownFolderChangeAndNoFolderQueuesNothing(t *testing.T) {
	folder := fixture(t)
	data := []byte("folder change fixture")
	w := wantOf(data)
	source := chosenSource(t, data)
	other := t.TempDir()
	oldBefore := beforeRename
	t.Cleanup(func() { beforeRename = oldBefore })
	beforeRename = func() {
		if err := SetFolder(context.Background(), other); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err == nil || got != (ChosenState{}) {
		t.Fatalf("interrupted by folder change = %+v, %v", got, err)
	}
	for _, dir := range []string{folder, other} {
		if _, err := os.Lstat(mustEntry(t, dir, w.SHA256)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("folder change published a final entry: %v", err)
		}
	}
	queue, _ := queueDir()
	if _, err := readChosen(queue, w.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old choice followed the folder setting: %v", err)
	}
	if err := SetFolder(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	if got, err := KeepChosen(source, w.SHA256, []provenance.Bound{}); err != nil || got.State != "no_archive" {
		t.Fatalf("no archive = %+v, %v", got, err)
	}
	if _, err := readChosen(queue, w.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("no archive enqueued work: %v", err)
	}
}

// With Keep a copy of new downloads here off, a delivered accepted offer
// member reaches the archive and an automatic pinned member does not.
func TestModelMemberKeepFollowsTheChoiceWithKeepOff(t *testing.T) {
	folder := fixture(t)
	if err := SetKeep(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	accepted := []byte("an accepted offer member delivered by rename")
	w := wantOf(accepted)
	entry := mustEntry(t, folder, w.SHA256)
	(Service{}).KeepModelMember("accepted", chosenSource(t, accepted), "sha256:"+w.SHA256, nil, false)
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, accepted) {
		t.Fatalf("accepted offer member missing from the archive: %v", err)
	}
	pinned := []byte("an automatic pinned member delivered by rename")
	p := wantOf(pinned)
	(Service{}).KeepModelMember("pinned", chosenSource(t, pinned), "sha256:"+p.SHA256, nil, true)
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readChosen(queue, p.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an automatic member was queued with Keep off: %v", err)
	}
}

// A member delivered while the archive setting cannot be read is held and
// reaches the archive once the setting reads again.
func TestModelMemberKeepWaitsForAReadableSetting(t *testing.T) {
	folder := fixture(t)
	var readable atomic.Bool
	UseFolderSetting(func() (string, bool) { return folder, readable.Load() })
	t.Cleanup(func() { UseFolderSetting(nil) })
	retried := make(chan struct{}, 1)
	retriedMembers = func() { retried <- struct{}{} }
	t.Cleanup(func() { retriedMembers = nil })
	data := []byte("an accepted offer member delivered during a settings outage")
	w := wantOf(data)
	entry := mustEntry(t, folder, w.SHA256)
	(Service{}).KeepModelMember("outage", chosenSource(t, data), "sha256:"+w.SHA256, nil, false)
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("an unreadable setting let the member publish: %v", err)
	}
	readable.Store(true)
	Folder()
	select {
	case <-retried:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("held member missing from the archive after the setting read: %v", err)
	}
}

// An automatic member queued while Keep a copy of new downloads here is on is
// dropped by the writer when the person turns Keep off before the copy is
// written; one queued and written with Keep on reaches the archive.
func TestAutomaticMemberQueuedBeforeKeepOffIsDroppedAtWrite(t *testing.T) {
	folder := fixture(t)
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	written := []byte("an automatic member written while Keep is on")
	w := wantOf(written)
	if err := queueChosen(queue, folder, w.SHA256, chosenSource(t, written), []provenance.Bound{}, true); err != nil {
		t.Fatal(err)
	}
	writeQueued()
	if got, err := os.ReadFile(mustEntry(t, folder, w.SHA256)); err != nil || !bytes.Equal(got, written) {
		t.Fatalf("a member written with Keep on is missing from the archive: %v", err)
	}

	dropped := []byte("an automatic member queued before Keep was turned off")
	d := wantOf(dropped)
	if err := queueChosen(queue, folder, d.SHA256, chosenSource(t, dropped), []provenance.Bound{}, true); err != nil {
		t.Fatal(err)
	}
	if err := SetKeep(context.Background(), false); err != nil {
		t.Fatal(err)
	}
	writeQueued()
	if _, err := os.Lstat(mustEntry(t, folder, d.SHA256)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a member queued before Keep was turned off reached the archive: %v", err)
	}
	if _, err := readChosen(queue, d.SHA256); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the dropped member still waits in the queue: %v", err)
	}
}
