package download

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// An antivirus scan, the indexer or a reader holding the host-wait file open
// for an instant makes Windows deny a rename over it. The write waits that
// out and lands, and the restarted table reads the new holds [DL-R53].
func TestHostWaitsWriteOutlastsAnOpenHandle(t *testing.T) {
	path := filepath.Join(t.TempDir(), HostWaitsName)
	until := time.Now().Add(time.Hour).Truncate(time.Second)
	if err := writeHostWaits(path, hostWaitsFile{Version: 1}); err != nil {
		t.Fatal(err)
	}
	// os.Open shares read and write and withholds delete, which is what a
	// scanner's handle does to a rename over the file.
	held, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	released := make(chan struct{})
	go func() {
		defer close(released)
		time.Sleep(200 * time.Millisecond)
		held.Close()
	}()
	err = writeHostWaits(path, hostWaitsFile{Version: 1, Holds: []hostWait{{Host: "https://a.example", Whole: true, Until: until}}})
	<-released
	if err != nil {
		t.Fatalf("a handle open for 200 ms failed the write: %v", err)
	}
	got := readHostWaits(path, time.Now())
	if len(got) != 1 || got[0].Host != "https://a.example" || !got[0].Until.Equal(until) {
		t.Fatalf("read back %+v", got)
	}
}
