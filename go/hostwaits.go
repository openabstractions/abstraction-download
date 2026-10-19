package download

import (
	"encoding/json"
	"errors"
	"log"
	"path/filepath"
	"slices"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
)

// hostWaitsMax bounds the Retry-After holds kept across a restart. The latest
// ending are kept; a host that asked for less waits in memory alone.
const hostWaitsMax = 256

// hostWaitsFileMax bounds the file read at start. A larger file is refused
// like a corrupt one.
const hostWaitsFileMax = 256 << 10

// hostWaitsLog writes one line about the host-wait file. Tests replace it.
var hostWaitsLog = func(format string, args ...any) { log.Printf(format, args...) }

// hostWaitsFile is the file's form. A hold names its host and, for a 429, the
// account and the name of the credential its requests carried; a 503 names
// Host alone and holds every request [DL-R53]. No secret is written.
type hostWaitsFile struct {
	Version int        `json:"version"`
	Holds   []hostWait `json:"holds"`
}

type hostWait struct {
	Host       string    `json:"host"`
	Whole      bool      `json:"whole,omitempty"`
	Account    string    `json:"account,omitempty"`
	Credential string    `json:"credential,omitempty"`
	Until      time.Time `json:"until"`
}

// UseHostWaits names the file that keeps hosts' Retry-After holds across a
// restart, and replaces the holds this process keeps with the file's [DL-R53].
// The runtime calls it once at start, before any download runs. A missing
// file holds nothing; an unreadable or malformed one writes one log line and
// holds nothing. Expired holds and holds past retryAfterMax are dropped.
// Cooldowns stay in memory. "" keeps the holds in memory alone.
func UseHostWaits(path string) {
	hosts.useWaits(path)
}

func (t *hostTable) useWaits(path string) {
	t.saving.Lock()
	defer t.saving.Unlock()
	if path == "" {
		t.mu.Lock()
		t.waits = ""
		t.mu.Unlock()
		return
	}
	path = filepath.Clean(path)
	loaded := readHostWaits(path, time.Now())
	t.mu.Lock()
	defer t.mu.Unlock()
	t.waits = path
	t.holds = map[holdKey]time.Time{}
	for _, s := range t.hosts {
		s.serverUntil = time.Time{}
	}
	for _, w := range loaded {
		if w.Whole {
			s, ok := t.hosts[w.Host]
			if !ok {
				s = &hostState{slots: make(chan struct{}, HostConnections)}
				t.hosts[w.Host] = s
			}
			if w.Until.After(s.serverUntil) {
				s.serverUntil = w.Until
			}
			continue
		}
		key := holdKey{w.Host, credentialIdentity{account: w.Account, name: w.Credential}}
		if w.Until.After(t.holds[key]) {
			t.holds[key] = w.Until
		}
	}
}

// readHostWaits reads the holds in path that are still ahead of now. The read
// goes through cas, which retries an open a concurrent replacement, an
// antivirus scan or the indexer denies for an instant.
func readHostWaits(path string, now time.Time) []hostWait {
	raw, err := cas.ReadLimit(path, hostWaitsFileMax)
	if err == nil && raw == nil {
		return nil
	}
	if errors.Is(err, cas.ErrTooLarge) {
		err = errors.New("the file is larger than a host-wait file can be")
	}
	var file hostWaitsFile
	if err == nil {
		err = json.Unmarshal(raw, &file)
	}
	if err == nil && file.Version != 1 {
		err = errors.New("unknown version")
	}
	if err != nil {
		hostWaitsLog("download: host waits: %s is unreadable, so no host is held: %v", path, err)
		return nil
	}
	latest := now.Add(retryAfterMax)
	var out []hostWait
	for _, w := range file.Holds {
		if !validHostWait(w) || !w.Until.After(now) {
			continue
		}
		if w.Until.After(latest) {
			w.Until = latest
		}
		out = append(out, w)
	}
	if len(out) > hostWaitsMax {
		slices.SortFunc(out, func(a, b hostWait) int { return b.Until.Compare(a.Until) })
		out = out[:hostWaitsMax]
	}
	return out
}

// validHostWait checks one entry read from the file: a host key of bounded
// length, and a whole-host hold that names no credential.
func validHostWait(w hostWait) bool {
	if w.Host == "" || len(w.Host) > 512 || len(w.Account) > 512 || len(w.Credential) > 128 {
		return false
	}
	return !w.Whole || (w.Account == "" && w.Credential == "")
}

// save writes the table's Retry-After holds still ahead to its file, when it
// has one: to a temporary name beside it, then renamed over it. A failed
// write is one log line; the holds stay in memory.
func (t *hostTable) save() {
	t.saving.Lock()
	defer t.saving.Unlock()
	t.mu.Lock()
	path := t.waits
	if path == "" {
		t.mu.Unlock()
		return
	}
	now := time.Now()
	var holds []hostWait
	for host, s := range t.hosts {
		if s.serverUntil.After(now) {
			holds = append(holds, hostWait{Host: host, Whole: true, Until: s.serverUntil.UTC()})
		}
	}
	for key, until := range t.holds {
		if !until.After(now) {
			delete(t.holds, key)
			continue
		}
		holds = append(holds, hostWait{Host: key.host, Account: key.identity.account, Credential: key.identity.name, Until: until.UTC()})
	}
	t.mu.Unlock()
	slices.SortFunc(holds, func(a, b hostWait) int { return b.Until.Compare(a.Until) })
	if len(holds) > hostWaitsMax {
		holds = holds[:hostWaitsMax]
	}
	if err := writeHostWaits(path, hostWaitsFile{Version: 1, Holds: holds}); err != nil {
		hostWaitsLog("download: host waits: could not keep the hosts' waits in %s; they last until this runtime stops: %v", path, err)
	}
}

// writeHostWaits replaces the file through cas: staged beside it, made
// durable and renamed over it under cas's lock. On Windows the rename is
// retried while an antivirus scan, the indexer or a reader holds the old file
// open; a bare os.Rename failed there with access denied.
func writeHostWaits(path string, file hostWaitsFile) error {
	if file.Holds == nil {
		file.Holds = []hostWait{}
	}
	raw, err := json.Marshal(file)
	if err != nil {
		return err
	}
	return cas.ReplaceLimit(path, hostWaitsFileMax, raw)
}

// HostWaitsName is the host-wait file's name in the runtime's state folder.
const HostWaitsName = "download-host-waits.json"
