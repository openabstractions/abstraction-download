package serve

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
	download "github.com/openabstractions/abstraction-download/go"
	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	"github.com/openabstractions/abstraction-identity/go/privatedir"
	job "github.com/openabstractions/abstraction-job/go"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

func TestLegacySinkProfileKeepsNewWorkAndContainsLegacySinks(t *testing.T) {
	e := LegacySinkExecution{}
	if e.Profile() == (HTTPExecution{}).Profile() {
		t.Fatal("legacy sink acceptance needs a separately versioned profile")
	}
	payload := request.Encode(&request.Request{Artifact: request.Artifact{Size: 3}, Sources: []request.Source{{Scheme: "https", Locator: "https://example.test/x"}}})
	fresh, err := e.Prepare("op-1", download.Kind, payload)
	want, _ := (HTTPExecution{}).Prepare("op-1", download.Kind, payload)
	if err != nil || string(fresh) != string(want) {
		t.Fatalf("new submission preparation changed: %s %v", fresh, err)
	}
	legacy := func(final string) []byte {
		b, _ := json.Marshal(download.Spec{Sources: []download.Source{{Scheme: "https", Locator: "https://example.test/x"}}, Sink: download.Sink{Final: final, Partial: final + ".part"}})
		return b
	}
	if work, requires, err := e.PrepareLegacy("legacy-op", download.Kind, legacy("models/caller-chosen.bin"), nil); err != nil || requires != nil || !json.Valid(work) {
		t.Fatal("relative legacy sink refused", err)
	}
	absolute := filepath.Join(t.TempDir(), "outside.bin")
	for name, raw := range map[string][]byte{
		"absolute":  legacy(absolute),
		"escaping":  legacy("../outside.bin"),
		"reserved":  legacy("jobs/x.json"),
		"unknown":   []byte(`{"sources":[{"scheme":"https","locator":"https://example.test/x"}],"sink":{"final":"models/x"},"surprise":1}`),
		"no-source": legacy("models/x"),
	} {
		if name == "no-source" {
			raw = []byte(`{"sink":{"final":"models/x"}}`)
		}
		if _, _, err := e.PrepareLegacy("legacy-op", download.Kind, raw, nil); err == nil {
			t.Fatalf("%s legacy sink accepted", name)
		}
	}
	if _, _, err := e.PrepareLegacy("legacy-op", download.Kind, legacy("models/x"), []string{"extra@1"}); err == nil {
		t.Fatal("legacy preparation accepted execution guarantees")
	}
	if _, _, err := e.PrepareLegacy("legacy-op", "other", legacy("models/x"), nil); err == nil {
		t.Fatal("legacy preparation accepted another kind")
	}

	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "models"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "models", "caller-chosen.bin"), []byte("legacy bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	record := &job.Record{ID: "legacy-op", Kind: download.Kind, State: job.StateComplete, Spec: legacy("models/caller-chosen.bin")}
	data, total, err := e.ReadOperationResult(root, record, 0, 64)
	if err != nil || string(data) != "legacy bytes" || total != 12 {
		t.Fatalf("legacy result %q %d %v", data, total, err)
	}
	record.Spec = legacy("../outside.bin")
	if _, _, err := e.ReadOperationResult(root, record, 0, 64); err == nil {
		t.Fatal("escaping result read")
	}
	if _, _, err := (HTTPExecution{}).ReadOperationResult(root, &job.Record{ID: "legacy-op", Kind: download.Kind, State: job.StateComplete, Spec: legacy("models/caller-chosen.bin")}, 0, 64); err == nil {
		t.Fatal("unmigrated HTTP profile read a caller-chosen sink")
	}
}

type legacySinkTestFetch func(download.Request) (download.Result, error)

func (legacySinkTestFetch) Schemes() []string                   { return []string{"http", "https"} }
func (legacySinkTestFetch) Capabilities() []download.Capability { return nil }
func (f legacySinkTestFetch) Fetch(_ context.Context, req download.Request) (download.Result, error) {
	return f(req)
}

func serveLegacySinkFixture(t *testing.T, run func(context.Context) error, fetch legacySinkTestFetch) {
	t.Helper()
	before := configureRunner
	configureRunner = func(r *download.Runner) {
		fastRunner(r)
		r.Fetchers = download.NewFetchers(fetch)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
		configureRunner = before
	})
}

func awaitLegacySinkFixture(t *testing.T, store job.Store, id string, ready func(*job.Record) bool) {
	t.Helper()
	waitFor(t, id, min(testWait(t), 30*time.Second), func() bool {
		rec, err := store.Load(id)
		if err != nil {
			t.Fatal(err)
		}
		return ready(rec)
	})
}

func TestLegacySinkWithoutMigrationLookupKeepsCallerFiles(t *testing.T) {
	for _, entry := range []string{"plain", "subject"} {
		t.Run(entry, func(t *testing.T) {
			root := t.TempDir()
			store, err := job.NewFileStore(root)
			if err != nil {
				t.Fatal(err)
			}
			const body = "new bytes"
			const ordinary = "https://example.test/ordinary"
			const legacy = "https://example.test/legacy"
			e := LegacySinkExecution{HTTPExecution: HTTPExecution{NetworkCost: noCostSource}}
			fresh, err := e.Prepare("ordinary", download.Kind, request.Encode(&request.Request{Artifact: request.Artifact{Size: int64(len(body))},
				Sources: []request.Source{{Scheme: "https", Locator: ordinary}}}))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Submit(job.Record{ID: "ordinary", Kind: download.Kind, Spec: fresh}); err != nil {
				t.Fatal(err)
			}
			const partial, final = "models/kept.part", "models/kept.bin"
			older, err := json.Marshal(download.Spec{Artifact: download.Artifact{Size: int64(len(body))},
				Sources: []download.Source{{Scheme: "https", Locator: legacy}}, Sink: download.Sink{Partial: partial, Final: final}})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := store.Submit(job.Record{ID: "legacy", Kind: download.Kind, Spec: older}); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(root, "models"), 0700); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{partial, final} {
				if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(name)), []byte(name), 0600); err != nil {
					t.Fatal(err)
				}
			}
			var legacyFetched atomic.Bool
			serveLegacySinkFixture(t, func(ctx context.Context) error {
				if entry == "plain" {
					return e.Serve(ctx, store)
				}
				return e.ServeWithSubjectLookup(ctx, store, nil)
			}, func(req download.Request) (download.Result, error) {
				if req.Source.Locator == legacy {
					legacyFetched.Store(true)
				}
				n, err := io.WriteString(req.Out, body)
				return download.Result{Written: int64(n), Total: int64(len(body))}, err
			})
			awaitLegacySinkFixture(t, store, "ordinary", func(rec *job.Record) bool { return rec.State == job.StateComplete })
			awaitLegacySinkFixture(t, store, "legacy", func(rec *job.Record) bool {
				failure := download.LastFailure(rec)
				return rec.State == job.StatePending && failure != nil && failure.Error() == legacySinkUnchecked
			})
			if legacyFetched.Load() {
				t.Fatal("legacy job opened its source without migration evidence")
			}
			for _, name := range []string{partial, final} {
				if got, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name))); err != nil || string(got) != name {
					t.Errorf("legacy file changed: %q %v", got, err)
				}
			}
			if got, err := os.ReadFile(filepath.Join(root, "results", "ordinary")); err != nil || string(got) != body {
				t.Fatalf("ordinary result: %q %v", got, err)
			}
		})
	}
}

const (
	testLegacyOperation = "legacy-history"
	testLegacyPartial   = "older-work/retained.part"
	testLegacyFinal     = "older-files/retained.bin"
	testLegacySource    = "https://example.test/legacy"
)

func openMigratedSinkFixture(t *testing.T, root string, body string) (*acceptanceprovider.Provider, *job.FileStore, string) {
	t.Helper()
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := json.Marshal(download.Spec{Artifact: download.Artifact{Size: int64(len(body))},
		Sources: []download.Source{{Scheme: "https", Locator: testLegacySource}},
		Sink:    download.Sink{Partial: testLegacyPartial, Final: testLegacyFinal}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Submit(job.Record{ID: testLegacyOperation, Kind: download.Kind, State: job.StateFailed, Spec: spec}); err != nil {
		t.Fatal(err)
	}
	inventory, err := acceptanceprovider.InspectLegacyJobs(root)
	if err != nil || len(inventory) != 1 || inventory[0].Refusal != "" {
		t.Fatal(inventory, err)
	}
	e := LegacySinkExecution{HTTPExecution: HTTPExecution{NetworkCost: noCostSource}}
	result, err := acceptanceprovider.MigrateLegacy(root, e, acceptanceprovider.LegacyMapping{Assignments: []acceptanceprovider.LegacyAssignment{{
		OperationID: testLegacyOperation, RecordSHA256: inventory[0].RecordSHA256, CallerScope: "owner-program@1:legacy-fixture",
		Key: "legacy-migration", Kind: download.Kind, Spec: spec,
	}}})
	if err != nil || len(result.Converted) != 1 {
		t.Fatal(result, err)
	}
	paths, err := filepath.Glob(filepath.Join(root, "acceptance", "requests", "*.json"))
	if err != nil || len(paths) != 1 {
		t.Fatal(paths, err)
	}
	// The migration command only converts terminal work. Model a historical
	// active record in the isolated store to reach the defensive checkpoints;
	// the migration command still supplies the exact, unmodified journal.
	path := filepath.Join(root, "jobs", testLegacyOperation+".json")
	if err := cas.Change(path, func(raw []byte) ([]byte, error) {
		rec, err := job.Decode(raw)
		if err != nil {
			return nil, err
		}
		if rec.State != job.StateFailed {
			return nil, errors.New("migration did not keep terminal state")
		}
		rec.State = job.StatePending
		return rec.Encode()
	}); err != nil {
		t.Fatal(err)
	}
	p, err := acceptanceprovider.OpenManaged(root, e)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.CloseInventory() })
	return p, store, paths[0]
}

func TestMigratedLegacySinkChecksBeforeWriteAndRename(t *testing.T) {
	const body = "download bytes"
	for _, mode := range []string{"ready", "folder-changed", "journal-changed", "journal-missing", "journal-lost-before-delivery", "platform-unavailable"} {
		t.Run(mode, func(t *testing.T) {
			refusedAfterFetch := mode == "folder-changed" || mode == "journal-lost-before-delivery"
			accessAvailable := runtime.GOOS == "windows" || runtime.GOOS == "linux"
			if !accessAvailable && (mode == "ready" || refusedAfterFetch) {
				t.Skip("older sink access checks require Windows or Linux")
			}
			if accessAvailable && mode == "platform-unavailable" {
				t.Skip("this platform checks older sink access")
			}
			root := filepath.Join(t.TempDir(), "owned")
			if err := privatedir.Make(root); err != nil {
				t.Fatal(err)
			}
			p, store, journal := openMigratedSinkFixture(t, root, body)
			partial := filepath.Join(root, filepath.FromSlash(testLegacyPartial))
			final := filepath.Join(root, filepath.FromSlash(testLegacyFinal))
			folder := filepath.Dir(final)
			keep := final
			if mode != "ready" {
				for _, path := range []string{partial, final} {
					if err := privatedir.Make(filepath.Dir(path)); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(path, []byte("kept bytes"), 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			switch mode {
			case "folder-changed":
				keep = filepath.Join(folder+"-kept", filepath.Base(final))
			case "journal-changed":
				if err := cas.Change(journal, func(raw []byte) ([]byte, error) {
					var doc map[string]json.RawMessage
					if err := json.Unmarshal(raw, &doc); err != nil {
						return nil, err
					}
					delete(doc, "Origin")
					return json.Marshal(doc)
				}); err != nil {
					t.Fatal(err)
				}
			case "journal-missing":
				if err := os.Remove(journal); err != nil {
					t.Fatal(err)
				}
			}
			_, ordinary := submitDownload(t, p, "ordinary", 0, []byte(body), true, "http://example.test/ordinary")
			var legacyFetched atomic.Bool
			serveLegacySinkFixture(t, p.Execute, func(req download.Request) (download.Result, error) {
				legacy := req.Source.Locator == testLegacySource
				if legacy {
					if !legacyFetched.CompareAndSwap(false, true) {
						return download.Result{}, errors.New("fixture fetch already ran")
					}
					// The runner has not reached delivery. Both missing parents
					// must already have been made private before this first write.
					for _, path := range []string{filepath.Dir(partial), folder} {
						if err := privatedir.CheckDir(path); err != nil {
							t.Error("legacy parent was not prepared before transfer", err)
							return download.Result{}, err
						}
					}
				}
				n, err := io.WriteString(req.Out, body)
				if err == nil && legacy && refusedAfterFetch {
					switch mode {
					case "folder-changed":
						// Substitute a regular marker after transfer, retaining
						// the prior destination at its old folder's new name.
						if err = os.Rename(folder, folder+"-kept"); err == nil {
							err = os.WriteFile(folder, []byte("folder marker"), 0600)
						}
					case "journal-lost-before-delivery":
						err = os.Remove(journal)
					}
					if err != nil {
						t.Error(err)
					}
				}
				return download.Result{Written: int64(n), Total: int64(len(body))}, err
			})
			awaitLegacySinkFixture(t, store, ordinary, func(rec *job.Record) bool { return rec.State == job.StateComplete })
			if mode == "ready" {
				awaitLegacySinkFixture(t, store, testLegacyOperation, func(rec *job.Record) bool { return rec.State == job.StateComplete })
				if got, err := os.ReadFile(final); err != nil || string(got) != body {
					t.Fatal("migrated result", string(got), err)
				}
				return
			}
			awaitLegacySinkFixture(t, store, testLegacyOperation, func(rec *job.Record) bool {
				failure := download.LastFailure(rec)
				return rec.State == job.StatePending && failure != nil && failure.Error() == legacySinkUnchecked
			})
			if legacyFetched.Load() != refusedAfterFetch {
				t.Fatal("source contacted on the wrong side of the check")
			}
			wantPartial := "kept bytes"
			if refusedAfterFetch {
				wantPartial = body
			}
			if got, err := os.ReadFile(partial); err != nil || string(got) != wantPartial {
				t.Error("partial changed on refusal", string(got), err)
			}
			if got, err := os.ReadFile(keep); err != nil || string(got) != "kept bytes" {
				t.Error("prior destination changed on refusal", string(got), err)
			}
		})
	}
}
