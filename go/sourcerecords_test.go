package download

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// freshSourceRecords points the process's records at a new file and a clock
// the test moves.
func freshSourceRecords(t *testing.T) (path string, clock *time.Time) {
	t.Helper()
	now := time.Now()
	clock = &now
	saved, savedAsync := sourceRecords.now, sourceSaveAsync
	sourceRecords.now = func() time.Time { return *clock }
	sourceSaveAsync = false
	path = filepath.Join(t.TempDir(), SourceRecordsName)
	UseSourceRecords(path)
	t.Cleanup(func() {
		UseSourceRecords("")
		sourceRecords.now, sourceSaveAsync = saved, savedAsync
	})
	return path, clock
}

// The records file names host keys and the archive only, survives a
// restart, believes a record for an hour, and an unreadable one starts the
// table empty with one log line [DL-R56].
func TestSourceRecordsRoundTripAgeAndFailOpen(t *testing.T) {
	path, clock := freshSourceRecords(t)
	fast := sourceKeyOf("https://cdn.example/org/private/model.bin?token=sekrit")
	if fast != "https://cdn.example" {
		t.Fatalf("key %q", fast)
	}
	sourceRecords.observe(fast, 50<<20, time.Second)
	sourceRecords.observe(archiveSourceKey, 10<<20, time.Second)
	sourceRecords.failed("https://down.example")
	sourceRecords.failed("https://down.example")
	sourceRecords.save()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, leak := range []string{"sekrit", "private", "model.bin", "token"} {
		if strings.Contains(string(raw), leak) {
			t.Fatalf("the records file holds %q: %s", leak, raw)
		}
	}

	UseSourceRecords(path)
	if rate, ok := sourceRecords.rate(fast); !ok || rate != 50<<20 {
		t.Fatalf("after a restart the rate is %v %v", rate, ok)
	}
	if !sourceRecords.unhealthy("https://down.example") {
		t.Fatal("after a restart the failing source is healthy")
	}

	*clock = clock.Add(sourceRecordAge + time.Minute)
	if _, ok := sourceRecords.rate(fast); ok {
		t.Fatal("a record older than its age is still believed")
	}
	UseSourceRecords(path)
	if _, ok := sourceRecords.rate(archiveSourceKey); ok {
		t.Fatal("an aged record was read back at start")
	}

	var logged []string
	savedLog := sourceRecordsLog
	sourceRecordsLog = func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { sourceRecordsLog = savedLog })
	for _, bad := range []string{"{", `{"version":1,"sources":[{"source":"x"}],"extra":1}`, `{"version":2,"sources":[]}`} {
		logged = nil
		if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
			t.Fatal(err)
		}
		UseSourceRecords(path)
		if len(logged) != 1 || len(sourceRecords.recs) != 0 {
			t.Fatalf("%q: %d records, log %q", bad, len(sourceRecords.recs), logged)
		}
	}
	// A record naming a path or a query is dropped on reading.
	when := clock.Format(time.RFC3339Nano)
	planted := fmt.Sprintf(`{"version":1,"sources":[{"source":"https://h.example/p?q=1","rate":5,"at":%q},{"source":"https://ok.example","rate":5,"at":%q}]}`, when, when)
	if err := os.WriteFile(path, []byte(planted), 0o600); err != nil {
		t.Fatal(err)
	}
	UseSourceRecords(path)
	if len(sourceRecords.recs) != 1 || sourceRecords.recs["https://ok.example"] == nil {
		t.Fatalf("records %v", sourceRecords.recs)
	}
}

// Bytes moving on several bodies at one source make one sample of their
// total rate [DL-R56].
func TestSourceMeterMeasuresTheSourceAcrossConnections(t *testing.T) {
	_, clock := freshSourceRecords(t)
	key := "https://mirror.example"
	sourceRecords.begin(key)
	sourceRecords.begin(key)
	*clock = clock.Add(time.Second)
	sourceRecords.moved(key, 1<<20)
	sourceRecords.moved(key, 1<<20)
	sourceRecords.end(key)
	sourceRecords.end(key)
	if rate, ok := sourceRecords.rate(key); !ok || rate != 2<<20 {
		t.Fatalf("rate %v %v, want 2 MiB/s", rate, ok)
	}
	// A short probe makes no sample.
	sourceRecords.begin("https://probe.example")
	sourceRecords.moved("https://probe.example", 1)
	sourceRecords.end("https://probe.example")
	if _, ok := sourceRecords.rate("https://probe.example"); ok {
		t.Fatal("a one-byte probe was taken as a rate")
	}
}

// OA's own sources go fastest measured first; an unmeasured one keeps its
// place and an unhealthy one goes last. The archive goes after the sources
// only when it is clearly slower than the fastest [DL-R56].
func TestOrderSourcesByRateAndHealth(t *testing.T) {
	freshSourceRecords(t)
	sourceRecords.observe("https://slow.example", 1<<20, time.Second)
	sourceRecords.observe("https://fast.example", 40<<20, time.Second)
	sourceRecords.failed("https://down.example")
	sourceRecords.failed("https://down.example")
	got := orderSources([]Source{
		{Locator: "https://down.example/a", Priority: 0},
		{Locator: "https://slow.example/a", Priority: 1},
		{Locator: "https://unknown.example/a", Priority: 2},
		{Locator: "https://fast.example/a", Priority: 3},
	})
	var order []string
	for i, s := range got {
		if s.Priority != i {
			t.Fatalf("priority %d at %d", s.Priority, i)
		}
		order = append(order, strings.TrimSuffix(strings.TrimPrefix(s.Locator, "https://"), ".example/a"))
	}
	if strings.Join(order, ",") != "fast,unknown,slow,down" {
		t.Fatalf("order %v", order)
	}

	spec := Spec{Sources: []Source{{Locator: "https://fast.example/a"}}}
	if archiveSlowerThanSources(spec) {
		t.Fatal("an unmeasured archive was skipped")
	}
	sourceRecords.observe(archiveSourceKey, 35<<20, time.Second)
	if archiveSlowerThanSources(spec) {
		t.Fatal("an archive nearly as fast as the origin was skipped")
	}
	sourceRecords.use("")
	sourceRecords.observe("https://fast.example", 40<<20, time.Second)
	sourceRecords.observe(archiveSourceKey, 5<<20, time.Second)
	if !archiveSlowerThanSources(spec) {
		t.Fatal("an archive at an eighth of the origin's rate goes first")
	}
}
