package serve

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	download "github.com/openabstractions/abstraction-download/go"
	archive "github.com/openabstractions/abstraction-download/go/archive"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// provenLog keeps what the Proven hook was told.
type provenLog struct {
	mu   sync.Mutex
	told []download.ProvenDelivery
}

func (l *provenLog) hook(d download.ProvenDelivery) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.told = append(l.told, d)
}

func (l *provenLog) all() []download.ProvenDelivery {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]download.ProvenDelivery(nil), l.told...)
}

// [DL-R51] The served download service tells its Proven hook of each file
// it proved against a SHA-256 and delivered, from its source and from the
// download archive: the operation, the delivered file's absolute path, the
// digest and the size. The delivered file holds the proven bytes.
func TestHTTPExecutionTellsProvenOfEachDeliveredFile(t *testing.T) {
	body := testBody(1<<20 + 3)
	sum := sha256.Sum256(body)
	digest := "sha256:" + hex.EncodeToString(sum[:])
	server, _ := countingServer(t, body)
	for _, fromArchive := range []bool{false, true} {
		t.Run(fmt.Sprintf("archive=%v", fromArchive), func(t *testing.T) {
			execution := HTTPExecution{}
			if fromArchive {
				archiveFolder(t, body, hex.EncodeToString(sum[:]))
				execution.Archive = archive.Service{}
			}
			var told provenLog
			execution.Proven = told.hook
			p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "owner", execution)
			if err != nil {
				t.Fatal(err)
			}
			execute(t, p)
			if got := completed(t, p, "proven", body, server.URL+"/model.gguf", true); !bytes.Equal(got, body) {
				t.Fatal("the result is not the source's bytes")
			}
			all := told.all()
			if len(all) != 1 {
				t.Fatalf("Proven was told %d times: %+v", len(all), all)
			}
			d := all[0]
			if d.Digest != digest || d.Size != int64(len(body)) || d.Operation == "" || !filepath.IsAbs(d.Path) {
				t.Fatalf("Proven was told %+v", d)
			}
			if got, err := os.ReadFile(d.Path); err != nil || !bytes.Equal(got, body) {
				t.Fatalf("the delivered file at %s: %v", d.Path, err)
			}
		})
	}
}

// [DL-R51] A Proven hook that panics changes nothing about the download.
func TestHTTPExecutionSurvivesAPanickingProvenHook(t *testing.T) {
	body := testBody(256<<10 + 9)
	server, _ := countingServer(t, body)
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "owner", HTTPExecution{Proven: func(download.ProvenDelivery) { panic("hook") }})
	if err != nil {
		t.Fatal(err)
	}
	execute(t, p)
	if got := completed(t, p, "panicking", body, server.URL+"/model.gguf", true); !bytes.Equal(got, body) {
		t.Fatal("the result is not the source's bytes")
	}
}
