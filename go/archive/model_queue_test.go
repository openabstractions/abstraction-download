package archive

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

func TestStagedModelChoiceSurvivesUnresolvedRestartAndReserve(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	setting, ready := "", false
	UseFolderSetting(func() (string, bool) { return setting, ready })
	t.Cleanup(func() { UseFolderSetting(nil) })
	data := []byte("complete verified bytes in owned staging")
	want := wantOf(data)
	bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://hub.example", Credential: "fixture"}}
	source := chosenSource(t, data)
	if err := (Service{}).StageModelKeep(ctx, "pending", source, "sha256:"+want.SHA256, want.Bytes, bounds, false, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	key := modelChoiceKey(want.SHA256, bounds, modelChoiceScope("", "pending"))
	item, err := readChosen(queue, key)
	if err != nil || item.chosen.Folder != "" || !item.chosen.Model || !slices.Equal(item.chosen.Bounds, bounds) {
		t.Fatalf("unresolved durable choice: %+v, %v", item, err)
	}
	stage := item.chosen.Source
	if err := os.Remove(source); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(stage); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("owned stage did not survive the source removal: %v", err)
	}
	chosenResults.Clear()
	forgetRun()
	ResumeStagedModels(ctx)
	if _, err := readChosen(queue, key); err != nil {
		t.Fatalf("unavailable Config lost the pending model: %v", err)
	}
	setting, ready = folder, true
	enough := volumeSpace
	volumeSpace = func(string) (int64, int64, error) { return 0, 1000, nil }
	ResumeWrites()
	if item, err := readChosen(queue, key); err != nil || item.chosen.Folder != folder {
		t.Fatalf("reserve refusal lost the bound queue record: %+v %v", item, err)
	}
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("reserve refusal lost staged source: %v", err)
	}
	value, ok := chosenResults.Load(filepath.Join(queue, key+chosenSuffix))
	if !ok || value.(*chosenResult).state.State != "no_room" {
		t.Fatalf("reserve refusal state: %+v", value)
	}
	volumeSpace = enough
	ResumeWrites()
	entry := mustEntry(t, folder, want.SHA256)
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("archive after restart and reserve recovery: %v", err)
	}
	if got, present, err := readSidecar(ctx, folder, want.SHA256); err != nil || !present || !slices.Equal(got, bounds) {
		t.Fatalf("archive provenance after recovery: %+v, %v", got, err)
	}
	for _, path := range []string{stage, filepath.Join(queue, key+chosenSuffix)} {
		if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("published model left local staging: %v", err)
		}
	}
}

func TestStagedModelChoiceRespectsKeepOffAndExplicitAcceptance(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	if err := SetKeep(ctx, false); err != nil {
		t.Fatal(err)
	}
	setting, ready := "", false
	UseFolderSetting(func() (string, bool) { return setting, ready })
	t.Cleanup(func() { UseFolderSetting(nil) })
	for _, role := range []struct {
		name      string
		automatic bool
	}{
		{"compiled-pin", true},
		{"accepted-offer", false},
	} {
		data := []byte(role.name)
		want := wantOf(data)
		if err := (Service{}).StageModelKeep(ctx, role.name, chosenSource(t, data), "sha256:"+want.SHA256, want.Bytes,
			nil, role.automatic, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	setting, ready = folder, true
	ResumeWrites()
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []struct {
		name     string
		archived bool
	}{
		{"compiled-pin", false},
		{"accepted-offer", true},
	} {
		data := []byte(role.name)
		want := wantOf(data)
		got, err := os.ReadFile(mustEntry(t, folder, want.SHA256))
		if role.archived && (err != nil || !bytes.Equal(got, data)) ||
			!role.archived && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s archive result: %v", role.name, err)
		}
		if _, err := os.Lstat(filepath.Join(queue, modelChoiceKey(want.SHA256, nil, modelChoiceScope("", role.name))+modelStageSuffix)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s staging was not released: %v", role.name, err)
		}
	}
}

func TestStagedModelChoicesKeepConflictingProvenanceAndContinue(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	setting, ready := "", false
	UseFolderSetting(func() (string, bool) { return setting, ready })
	t.Cleanup(func() { UseFolderSetting(nil) })
	same := []byte("the same content admitted by two different authorities")
	digest := wantOf(same)
	authorityA := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://a.example", Credential: "first"}}
	authorityB := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://b.example", Credential: "second"}}
	for _, bounds := range [][]provenance.Bound{authorityA, authorityB} {
		if err := (Service{}).StageModelKeep(ctx, bounds[0].Credential, chosenSource(t, same), "sha256:"+digest.SHA256, digest.Bytes,
			bounds, false, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	for _, bounds := range [][]provenance.Bound{authorityA, authorityB} {
		if got, err := readChosen(queue, modelChoiceKey(digest.SHA256, bounds, modelChoiceScope("", bounds[0].Credential))); err != nil || !slices.Equal(got.chosen.Bounds, bounds) {
			t.Fatalf("independent local obligation lost before delivery: %+v, %v", got, err)
		}
	}
	setting, ready = folder, true
	ordinary := []byte("ordinary download waiting after the incompatible choice")
	ordinaryWant := wantOf(ordinary)
	KeepBoundedFor(chosenSource(t, ordinary), ordinaryWant.SHA256, "fixture", []provenance.Bound{})
	if got, err := os.ReadFile(mustEntry(t, folder, ordinaryWant.SHA256)); err != nil || !bytes.Equal(got, ordinary) {
		t.Fatalf("incompatible choice starved later ordinary write: %v", err)
	}
	actual, present, err := readSidecar(ctx, folder, digest.SHA256)
	if err != nil || !present || !slices.Equal(actual, authorityA) && !slices.Equal(actual, authorityB) {
		t.Fatalf("archive provenance was combined or replaced: %+v, %v", actual, err)
	}
	for _, bounds := range [][]provenance.Bound{authorityA, authorityB} {
		pending, err := readChosen(queue, modelChoiceKey(digest.SHA256, bounds, modelChoiceScope("", bounds[0].Credential)))
		if slices.Equal(actual, bounds) && !errors.Is(err, os.ErrNotExist) ||
			!slices.Equal(actual, bounds) && (err != nil || !slices.Equal(pending.chosen.Bounds, bounds)) {
			t.Fatalf("compatible and incompatible work settled together: %+v, %v", pending, err)
		}
	}
}

func TestStagedModelChoiceRecognizesVerifiedOpenCoverage(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	data := []byte("the exact same bytes were already verified as open")
	want := wantOf(data)
	source := chosenSource(t, data)
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	scope := modelChoiceScope(folder, "")
	bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://fixture.example", Credential: "private"}}
	entry := mustEntry(t, folder, want.SHA256)
	var first os.FileInfo
	for _, c := range []struct {
		operation string
		bounds    []provenance.Bound
	}{
		{"fresh-open", nil},
		{"restricted-covered-by-open", bounds},
	} {
		if err := (Service{}).StageModelKeep(ctx, c.operation, source, "sha256:"+want.SHA256, want.Bytes, c.bounds,
			false, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
		key := modelChoiceKey(want.SHA256, c.bounds, scope)
		if _, err := readChosen(queue, key); err != nil {
			t.Fatalf("%s was not queued: %v", c.operation, err)
		}
		ResumeWrites()
		if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("%s archive bytes: %v", c.operation, err)
		}
		if got, present, err := readSidecar(ctx, folder, want.SHA256); err != nil || present || len(got) != 0 {
			t.Fatalf("%s changed canonical open metadata: %+v, %v", c.operation, got, err)
		}
		for _, path := range []string{key + chosenSuffix, key + modelStageSuffix} {
			if _, err := os.Lstat(filepath.Join(queue, path)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s left a settled obligation: %v", c.operation, err)
			}
		}
		info, err := os.Stat(entry)
		if err != nil || first != nil && !os.SameFile(info, first) {
			t.Fatalf("%s replaced the verified open occurrence: %v", c.operation, err)
		}
		first = info
	}
}

func TestStagedModelChoiceSurvivesRuntimeTeardownBeforePublication(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	account := filepath.Join(t.TempDir(), "account")
	UseFolderSetting(func() (string, bool) { return "", true })
	setAccount := func() { UseAccountFolderSetting(account, func() (string, bool) { return folder, true }) }
	setAccount()
	t.Cleanup(func() { UseFolderSetting(nil); UseAccountFolderSetting("", nil) })
	data := []byte("pending bytes must survive an occurrence stopping before archive publication")
	want := wantOf(data)
	stop := BindModelWrites()
	t.Cleanup(stop)
	if err := (Service{}).StageModelKeep(ctx, "teardown", chosenSource(t, data), "sha256:"+want.SHA256, want.Bytes,
		nil, false, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	previous := beforeRename
	t.Cleanup(func() { beforeRename = previous })
	held := false
	beforeRename = func() {
		held = true
		stop()
		UseAccountFolderSetting("", nil)
	}
	ResumeWrites()
	entry := mustEntry(t, folder, want.SHA256)
	if _, err := os.Lstat(entry); !held || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired writer published before restart: %v", err)
	}
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	key := modelChoiceKey(want.SHA256, nil, modelChoiceScope(folder, ""))
	if item, err := readChosen(queue, key); err != nil || item.chosen.Folder != folder {
		t.Fatalf("retired writer deleted the obligation: %+v, %v", item, err)
	}
	beforeRename = previous
	setAccount()
	t.Cleanup(BindModelWrites())
	ResumeStagedModels(ctx)
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("fresh occurrence did not resume the owned stage: %v", err)
	}
}

func TestStagedModelChoiceKeepsNewDestinationIndependent(t *testing.T) {
	a, b := fixture(t), t.TempDir()
	ctx := t.Context()
	setting := a
	UseFreshFolderSetting(func() (string, bool) { return a, true }, func() (string, bool) { return setting, true })
	t.Cleanup(func() { UseFolderSetting(nil) })
	data := []byte("the same open model for two selected destinations")
	want := wantOf(data)
	source := chosenSource(t, data)
	keep := func(operation string) {
		t.Helper()
		if err := (Service{}).StageModelKeep(ctx, operation, source, "sha256:"+want.SHA256, want.Bytes, nil, false, nil, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	keep("destination-a")
	setting = b
	keep("destination-b")
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	for _, folder := range []string{a, b} {
		key := modelChoiceKey(want.SHA256, nil, modelChoiceScope(folder, ""))
		if item, err := readChosen(queue, key); err != nil || item.chosen.Folder != folder {
			t.Fatalf("destination obligation was reused or redirected: %+v, %v", item, err)
		}
	}
	ResumeWrites()
	if _, err := os.Lstat(mustEntry(t, a, want.SHA256)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired destination got a write: %v", err)
	}
	if got, err := os.ReadFile(mustEntry(t, b, want.SHA256)); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("new destination did not receive independently staged bytes: %v", err)
	}
}

func TestUnresolvedModelChoiceBindsFreshDestination(t *testing.T) {
	a, b := fixture(t), t.TempDir()
	ctx := t.Context()
	fresh, available := "", false
	UseFreshFolderSetting(func() (string, bool) { return a, true }, func() (string, bool) { return fresh, available })
	t.Cleanup(func() { UseFolderSetting(nil) })
	data := []byte("the destination appears after local staging")
	want := wantOf(data)
	const operation = "unresolved-destination"
	if err := (Service{}).StageModelKeep(ctx, operation, chosenSource(t, data), "sha256:"+want.SHA256,
		want.Bytes, nil, false, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	key := modelChoiceKey(want.SHA256, nil, modelChoiceScope("", operation))
	if item, err := readChosen(queue, key); err != nil || item.chosen.Folder != "" {
		t.Fatalf("unknown Config reported a bound destination: %+v, %v", item, err)
	}
	fresh, available = b, true
	enough := volumeSpace
	volumeSpace = func(string) (int64, int64, error) { return 0, 1000, nil }
	ResumeWrites()
	if item, err := readChosen(queue, key); err != nil || item.chosen.Folder != b {
		t.Fatalf("cached Config outran the fresh choice: %+v, %v", item, err)
	}
	volumeSpace = enough
	ResumeWrites()
	if _, err := os.Lstat(mustEntry(t, a, want.SHA256)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cached destination got a write: %v", err)
	}
	if got, err := os.ReadFile(mustEntry(t, b, want.SHA256)); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("fresh destination did not receive owned staged bytes: %v", err)
	}
}

func TestCorruptModelArchiveEntryKeepsItsStageAndLetsOtherWorkProceed(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	data := []byte("correct")
	want := wantOf(data)
	corrupt := []byte("corrupt")
	entry := putNamed(t, folder, "sha256/"+want.SHA256, corrupt)
	if err := (Service{}).StageModelKeep(ctx, "corrupt-existing", chosenSource(t, data), "sha256:"+want.SHA256,
		want.Bytes, nil, false, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	ordinary := []byte("ordinary queue member after corrupt model")
	other := wantOf(ordinary)
	KeepBoundedFor(chosenSource(t, ordinary), other.SHA256, "fixture", []provenance.Bound{})
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	item, err := readChosen(queue, modelChoiceKey(want.SHA256, nil, modelChoiceScope(folder, "")))
	if err != nil {
		t.Fatalf("corrupt entry settled its obligation: %v", err)
	}
	if got, err := os.ReadFile(item.source); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("corrupt entry lost the correct local stage: %v", err)
	}
	if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, corrupt) {
		t.Fatalf("refusal changed the corrupt occurrence: %v", err)
	}
	if got, err := os.ReadFile(mustEntry(t, folder, other.SHA256)); err != nil || !bytes.Equal(got, ordinary) {
		t.Fatalf("later ordinary work was starved: %v", err)
	}
}

func TestModelPublicationAdmissionFencesRetirementAfterFinalCheck(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	stop := BindModelWrites()
	t.Cleanup(stop)
	owner := modelWriterFor(queue)
	data := []byte("the verified archive partial waits at commit admission")
	want := wantOf(data)
	source := chosenSource(t, data)
	bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://fixture.example", Credential: "private"}}
	entry := mustEntry(t, folder, want.SHA256)
	reached := false
	write := &chosenWrite{
		current: func() error { return nil },
		admit: func() error {
			reached = true
			if got, err := os.ReadFile(entry + ".partial"); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("archive partial at commit admission: %v", err)
			}
			stop()
			return owner.admitPublication()
		},
	}
	err = writeEntryWith(source, folder, want.SHA256, want.Bytes, "", bounds, true, write)
	if !reached || !errors.Is(err, errFolderUnreadable) {
		t.Fatalf("retirement at commit admission: %v", err)
	}
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("retired writer started final publication: %v", err)
	}
	if _, present, err := readSidecar(ctx, folder, want.SHA256); err != nil || present {
		t.Fatalf("retired writer touched final provenance: %v", err)
	}
}

func TestAdmittedModelPublicationRetainsJournalAcrossRetirement(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	stop := BindModelWrites()
	t.Cleanup(stop)
	data := []byte("admitted before retirement, settled by the next occurrence")
	want := wantOf(data)
	if err := (Service{}).StageModelKeep(ctx, "admitted", chosenSource(t, data), "sha256:"+want.SHA256,
		want.Bytes, nil, false, nil, nil, nil); err != nil {
		t.Fatal(err)
	}
	original := renameEntry
	t.Cleanup(func() { renameEntry = original })
	renames := 0
	renameEntry = func(source, destination string) error {
		renames++
		stop()
		return original(source, destination)
	}
	ResumeWrites()
	queue, err := queueDir()
	if err != nil {
		t.Fatal(err)
	}
	key := modelChoiceKey(want.SHA256, nil, modelChoiceScope(folder, ""))
	item, err := readChosen(queue, key)
	if err != nil || renames != 1 {
		t.Fatalf("retired writer destructively settled publication: %v, %d renames", err, renames)
	}
	if _, err := os.Stat(item.source); err != nil {
		t.Fatalf("retired writer released local bytes: %v", err)
	}
	t.Cleanup(BindModelWrites())
	ResumeWrites()
	if _, err := readChosen(queue, key); !errors.Is(err, os.ErrNotExist) || renames != 1 {
		t.Fatalf("fresh occurrence did not settle the existing publication: %v, %d renames", err, renames)
	}
}

func TestModelChoiceReverifiesFinalThatAppearsBeforePublicationProbe(t *testing.T) {
	data := []byte("the correct model bytes")
	for _, c := range []struct {
		name      string
		lateBytes []byte
		settles   bool
	}{
		{"late-corrupt", []byte("wrong size"), false},
		{"late-compatible", data, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			folder := fixture(t)
			ctx := t.Context()
			want := wantOf(data)
			bounds := []provenance.Bound{{Kind: provenance.KindCredential, Host: "https://fixture.example", Credential: "private"}}
			if err := (Service{}).StageModelKeep(ctx, c.name, chosenSource(t, data), "sha256:"+want.SHA256,
				want.Bytes, bounds, false, nil, nil, nil); err != nil {
				t.Fatal(err)
			}
			queue, err := queueDir()
			if err != nil {
				t.Fatal(err)
			}
			key := modelChoiceKey(want.SHA256, bounds, modelChoiceScope(folder, ""))
			item, err := readChosen(queue, key)
			if err != nil {
				t.Fatal(err)
			}
			entry := mustEntry(t, folder, want.SHA256)
			if err := os.MkdirAll(filepath.Dir(entry), 0700); err != nil {
				t.Fatal(err)
			}
			var born os.FileInfo
			freshReads := 0
			read := func() (string, bool) { return folder, true }
			UseFreshFolderSetting(read, func() (string, bool) {
				freshReads++
				if freshReads == 3 {
					// The owner has selected its folder and checked it before
					// the initial held read. This is writeEntryWith's next
					// folder check, before the first publication probe.
					if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("the archive name was not initially absent: %v", err)
					}
					if err := writeSidecar(ctx, folder, want.SHA256, bounds); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(entry, c.lateBytes, 0600); err != nil {
						t.Fatal(err)
					}
					var err error
					born, err = os.Stat(entry)
					if err != nil {
						t.Fatal(err)
					}
				}
				return folder, true
			})
			t.Cleanup(func() { UseFolderSetting(nil) })
			ResumeWrites()
			info, err := os.Stat(entry)
			if err != nil || born == nil || !os.SameFile(born, info) {
				t.Fatalf("late archive occurrence was not preserved: %v", err)
			}
			if got, err := os.ReadFile(entry); err != nil || !bytes.Equal(got, c.lateBytes) {
				t.Fatalf("late archive bytes changed: %v", err)
			}
			if got, present, err := readSidecar(ctx, folder, want.SHA256); err != nil || !present || !slices.Equal(got, bounds) {
				t.Fatalf("late archive provenance changed: %+v, %v", got, err)
			}
			_, err = readChosen(queue, key)
			if c.settles {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("compatible verified occurrence left a journal: %v", err)
				}
				if _, err := os.Lstat(item.source); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("compatible verified occurrence left local staging: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("corrupt late occurrence settled the journal: %v", err)
			}
			if staged, err := os.ReadFile(item.source); err != nil || !bytes.Equal(staged, data) {
				t.Fatalf("corrupt late occurrence lost the verified local stage: %v", err)
			}
		})
	}
}
