package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"hash"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// holdingSource serves body with ranges. Its first GET sends hold bytes and
// then waits for the request to end; every GET's Range header is logged.
type holdingSource struct {
	body   []byte
	hold   int
	mu     sync.Mutex
	ranges []string
}

func (s *holdingSource) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.ranges = append(s.ranges, r.Header.Get("Range"))
	first := len(s.ranges) == 1
	s.mu.Unlock()
	if first {
		w.Header().Set("Content-Length", fmt.Sprint(len(s.body)))
		w.WriteHeader(http.StatusOK)
		w.Write(s.body[:s.hold])
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		return
	}
	http.ServeContent(w, r, "artifact", time.Time{}, bytes.NewReader(s.body))
}

func (s *holdingSource) log() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.ranges...)
}

// [DL-R2] A single stream this process paused resumes its rolling hash and
// reads none of its proven prefix again. A partial changed while it was
// paused is read again, and every resumed download delivers its exact bytes.
func TestAPausedStreamResumesItsHashWithoutReadingThePrefix(t *testing.T) {
	for _, touched := range []bool{false, true} {
		t.Run(fmt.Sprintf("touched=%v", touched), func(t *testing.T) {
			body, digest := payload(t, 3<<20)
			const hold = 1 << 20
			source := &holdingSource{body: body, hold: hold}
			srv := httptest.NewServer(source)
			t.Cleanup(srv.Close)

			r, store, root := newRunner(t)
			r.Connections = 1
			r.PersistEvery = 1 << 30
			r.PersistInterval = time.Hour
			id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "http", Locator: srv.URL + "/a.bin"})
			partial := partialOf(t, store, id)

			var reads atomic.Int32
			read := readPrefixHash
			readPrefixHash = func(ctx context.Context, path string, n int64, h hash.Hash, beat func()) error {
				reads.Add(1)
				return read(ctx, path, n, h, beat)
			}
			t.Cleanup(func() { readPrefixHash = read })

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- r.Run(ctx, id) }()
			for {
				if st, err := os.Stat(partial); err == nil && st.Size() >= hold {
					break
				}
				if ctx.Err() != nil {
					t.Fatal("the first response never landed")
				}
				time.Sleep(10 * time.Millisecond)
			}
			if _, err := store.SetIntent(id, job.WantPause, "test"); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("pause: %v", err)
			}
			rec, err := store.Load(id)
			if err != nil {
				t.Fatal(err)
			}
			if rec.Progress.Done != hold {
				t.Fatalf("paused at %d bytes, want %d", rec.Progress.Done, hold)
			}
			if touched {
				later := time.Now().Add(time.Minute)
				if err := os.Chtimes(partial, later, later); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := store.SetIntent(id, job.WantRun, "test"); err != nil {
				t.Fatal(err)
			}
			if err := r.Run(ctx, id); err != nil {
				t.Fatalf("resume: %v", err)
			}
			want := int32(0)
			if touched {
				want = 1
			}
			if got := reads.Load(); got != want {
				t.Fatalf("the resume read its prefix %d times, want %d", got, want)
			}
			if log := source.log(); len(log) != 2 || log[1] != fmt.Sprintf("bytes=%d-", hold) {
				t.Fatalf("source requests %q", log)
			}
			got, err := os.ReadFile(filepath.Join(root, "final.bin"))
			if err != nil || sha256.Sum256(got) != sha256.Sum256(body) {
				t.Fatalf("delivered %d bytes, %v", len(got), err)
			}
		})
	}
}

// A kept hash state is used only for exactly the prefix, validators and file
// it was kept for.
func TestAKeptHashStateMatchesItsFileExactly(t *testing.T) {
	dir := t.TempDir()
	partial := filepath.Join(dir, "p")
	data := bytes.Repeat([]byte("x"), 1000)
	if err := os.WriteFile(partial, data, 0o644); err != nil {
		t.Fatal(err)
	}
	h := sha256.New()
	h.Write(data)
	var s hashStates
	v := Validators{ETag: `"a"`}
	s.keep("j", partial, h, 1000, v)
	if s.take("j", partial, 999, v) != nil {
		t.Fatal("taken for another prefix")
	}
	s.keep("j", partial, h, 1000, v)
	if s.take("j", partial, 1000, Validators{ETag: `"b"`}) != nil {
		t.Fatal("taken under other validators")
	}
	s.keep("j", partial, h, 999, v)
	if s.take("j", partial, 999, v) != nil {
		t.Fatal("kept a state whose byte count differs from its prefix")
	}
	s.keep("j", partial, h, 1000, v)
	got := s.take("j", partial, 1000, v)
	if got == nil {
		t.Fatal("not taken for its own prefix")
	}
	if !bytes.Equal(got.Sum(nil), h.Sum(nil)) {
		t.Fatal("taken state differs")
	}
	if s.take("j", partial, 1000, v) != nil {
		t.Fatal("a state is taken once")
	}
}
