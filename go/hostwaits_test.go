package download

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// isolatedHosts gives the test its own host table and restores the process's.
func isolatedHosts(t *testing.T) *hostTable {
	t.Helper()
	saved := hosts
	hosts = &hostTable{hosts: map[string]*hostState{}, holds: map[holdKey]time.Time{}}
	t.Cleanup(func() { hosts = saved })
	return hosts
}

func answer(status int, retryAfter string) *http.Response {
	h := http.Header{}
	if retryAfter != "" {
		h.Set("Retry-After", retryAfter)
	}
	return &http.Response{StatusCode: status, Header: h}
}

// A 429 holds one credential of one account at one host; anonymous requests
// share one key there; a 503 holds the host [DL-R53].
func TestHoldKeyIsCredentialAtHost(t *testing.T) {
	table := isolatedHosts(t)
	const host = "https://models.example"
	hf := credentialIdentity{account: "S-1-5-21-1", name: "hf"}
	otherAccount := credentialIdentity{account: "S-1-5-21-2", name: "hf"}
	otherName := credentialIdentity{account: "S-1-5-21-1", name: "civitai"}
	anonymous := credentialIdentity{}

	table.answered(host, hf, answer(http.StatusTooManyRequests, "60"))
	if until, server := table.until(host, hf); until.IsZero() || !server {
		t.Fatal("a credential's 429 did not hold that credential")
	}
	for _, id := range []credentialIdentity{anonymous, otherAccount, otherName} {
		if until, _ := table.until(host, id); !until.IsZero() {
			t.Fatalf("a 429 for %+v held %+v", hf, id)
		}
	}
	if until, _ := table.until("https://other.example", hf); !until.IsZero() {
		t.Fatal("a 429 held the credential at another host")
	}

	table.answered(host, anonymous, answer(http.StatusTooManyRequests, "60"))
	if until, _ := table.until(host, anonymous); until.IsZero() {
		t.Fatal("an anonymous 429 did not hold anonymous requests")
	}
	if until, _ := table.until(host, otherName); !until.IsZero() {
		t.Fatal("an anonymous 429 held a credentialed request")
	}

	table.answered(host, otherName, answer(http.StatusServiceUnavailable, "60"))
	for _, id := range []credentialIdentity{anonymous, otherAccount, otherName, {account: "x", name: "y"}} {
		if until, server := table.until(host, id); until.IsZero() || !server {
			t.Fatalf("a 503 left %+v unheld", id)
		}
	}
	// The key is the host, the account and the name; no header reaches it.
	for key := range table.holds {
		if fmt.Sprint(key) == "" || strings.Contains(fmt.Sprint(key), "Bearer") {
			t.Fatalf("key %v", key)
		}
	}
}

// A 429 or 503 without Retry-After is a failure in a row for the host, as
// DL-R49 has it, whatever the request carried.
func TestHoldWithoutRetryAfterCoolsTheHost(t *testing.T) {
	table := isolatedHosts(t)
	const host = "https://models.example"
	hf := credentialIdentity{account: "a", name: "hf"}
	table.answered(host, hf, answer(http.StatusTooManyRequests, ""))
	table.answered(host, hf, answer(http.StatusTooManyRequests, ""))
	if until, server := table.until(host, credentialIdentity{}); until.IsZero() || server {
		t.Fatalf("two failures in a row cooled nothing (%v, server %v)", until, server)
	}
	if len(table.holds) != 0 {
		t.Fatal("a 429 without Retry-After held a credential")
	}
}

// The file keeps every Retry-After hold and no cooldown; a restart reads
// them back, drops the expired, caps the far future and bounds the count
// [DL-R53].
func TestHostWaitsRoundTrip(t *testing.T) {
	table := isolatedHosts(t)
	path := filepath.Join(t.TempDir(), HostWaitsName)
	table.useWaits(path)
	hf := credentialIdentity{account: "S-1-5-21-1", name: "hf"}
	at := time.Now().Add(time.Hour).Truncate(time.Second)
	table.holdIdentity("https://a.example", hf, at)
	table.hold("https://b.example", at, true)
	table.hold("https://c.example", at, false) // a cooldown

	var file hostWaitsFile
	raw, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(raw, &file) != nil || len(file.Holds) != 2 {
		t.Fatalf("file %s (%v)", raw, err)
	}

	restarted := isolatedHosts(t)
	restarted.useWaits(path)
	if until, _ := restarted.until("https://a.example", hf); !until.Equal(at) {
		t.Fatalf("the credential's hold came back as %v", until)
	}
	if until, _ := restarted.until("https://a.example", credentialIdentity{}); !until.IsZero() {
		t.Fatal("the credential's hold came back for anonymous requests")
	}
	if until, _ := restarted.until("https://b.example", hf); !until.Equal(at) {
		t.Fatalf("the host's 503 came back as %v", until)
	}
	if until, _ := restarted.until("https://c.example", credentialIdentity{}); !until.IsZero() {
		t.Fatal("a cooldown outlived the restart")
	}

	// Expired, far-future, malformed and excess entries.
	now := time.Now()
	file = hostWaitsFile{Version: 1, Holds: []hostWait{
		{Host: "https://old.example", Until: now.Add(-time.Minute)},
		{Host: "https://far.example", Whole: true, Until: now.Add(100 * time.Hour)},
		{Host: "https://bad.example", Whole: true, Credential: "hf", Until: now.Add(time.Hour)},
		{Host: "", Until: now.Add(time.Hour)},
	}}
	for i := range hostWaitsMax + 10 {
		file.Holds = append(file.Holds, hostWait{Host: fmt.Sprintf("https://h%d.example", i), Credential: "hf", Until: now.Add(time.Duration(i+1) * time.Minute)})
	}
	if err := writeHostWaits(path, file); err != nil {
		t.Fatal(err)
	}
	got := readHostWaits(path, now)
	if len(got) != hostWaitsMax {
		t.Fatalf("read %d holds, want the bound %d", len(got), hostWaitsMax)
	}
	for _, w := range got {
		switch {
		case w.Host == "https://old.example" || w.Host == "https://bad.example" || w.Host == "":
			t.Fatalf("kept %+v", w)
		case w.Until.After(now.Add(retryAfterMax)):
			t.Fatalf("kept %+v past the cap", w)
		}
	}
}

// An unreadable host-wait file is one log line and holds nothing.
func TestHostWaitsCorruptFailsOpen(t *testing.T) {
	table := isolatedHosts(t)
	var lines []string
	saved := hostWaitsLog
	hostWaitsLog = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { hostWaitsLog = saved })
	table.holdIdentity("https://a.example", credentialIdentity{}, time.Now().Add(time.Hour))
	for _, content := range []string{"{not json", `{"version":9,"holds":[]}`, strings.Repeat(" ", hostWaitsFileMax+1)} {
		path := filepath.Join(t.TempDir(), HostWaitsName)
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		lines = nil
		table.useWaits(path)
		if len(lines) != 1 || len(table.holds) != 0 {
			t.Fatalf("content %.20q: %d log lines, %d holds", content, len(lines), len(table.holds))
		}
	}
	// A missing file is no failure.
	lines = nil
	table.useWaits(filepath.Join(t.TempDir(), "missing.json"))
	if len(lines) != 0 {
		t.Fatalf("a missing file logged %q", lines)
	}
}
