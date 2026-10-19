package download

import (
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	cas "github.com/openabstractions/abstraction-cas/go"
)

// SourceRecordsName is the file in the runtime's state folder that keeps each
// source's measured rate and health across a restart [DL-R56].
const SourceRecordsName = "download-sources.json"

// archiveSourceKey is the record key of the download archive (DL-R44). A host key
// always holds "://", so it never names a host.
const archiveSourceKey = "archive"

const (
	// sourceRecordsMax bounds the records kept; the most recent are kept.
	sourceRecordsMax = 256
	// sourceRecordsFileMax bounds the file read at start.
	sourceRecordsFileMax = 256 << 10
	// sourceRecordAge is how long a record is believed. An older one reads
	// as unknown, so a source measured slow once is tried again.
	sourceRecordAge = time.Hour
	// sourceSampleBytes and sourceSampleWindow decide when transfer bytes
	// make a sample: a window of at least this many bytes, closed after
	// sourceSampleWindow or when the last body at the source closes.
	sourceSampleBytes  = 256 << 10
	sourceSampleWindow = 2 * time.Second
	sourceSampleShort  = 200 * time.Millisecond
	// sourceSmoothing weighs a new sample against the record's rate.
	sourceSmoothing = 0.3
	// sourceUnhealthy is the failures in a row after which a source goes
	// after every healthy one.
	sourceUnhealthy = 2
	// archiveSlower is how far below the fastest source's rate the archive's
	// must be before OA's own job skips it: "clearly below".
	archiveSlower = 0.75
	// sourceSaveEvery spaces the file's writes.
	sourceSaveEvery = 5 * time.Second
)

// sourceRecordsLog writes one line about the records file. Tests replace it.
var sourceRecordsLog = func(format string, args ...any) { log.Printf(format, args...) }

// sourceRecord is what the runtime measured at one source: a smoothed rate in
// bytes per second, the failures in a row, and when it last changed.
type sourceRecord struct {
	Source   string    `json:"source"`
	Rate     float64   `json:"rate,omitempty"`
	Failures int       `json:"failures,omitempty"`
	At       time.Time `json:"at"`
}

type sourceRecordsFile struct {
	Version int            `json:"version"`
	Sources []sourceRecord `json:"sources"`
}

// sourceMeter turns the bytes of every body open at one source into samples
// of the source's total rate, however many connections carry them.
type sourceMeter struct {
	active int
	start  time.Time
	bytes  int64
}

type sourceTable struct {
	mu     sync.Mutex
	recs   map[string]*sourceRecord
	meters map[string]*sourceMeter
	path   string
	saved  time.Time
	dirty  bool
	saving sync.Mutex
	now    func() time.Time
}

// sourceRecords is shared by every runner in this process: a source's rate is
// about the source, whichever job measured it.
var sourceRecords = &sourceTable{recs: map[string]*sourceRecord{}, meters: map[string]*sourceMeter{}, now: time.Now}

// UseSourceRecords names the file that keeps sources' measured rates and
// health across a restart, and replaces the records this process keeps with
// the file's [DL-R56]. A missing file holds nothing; an unreadable or
// malformed one writes one log line and holds nothing. "" keeps them in
// memory alone.
func UseSourceRecords(path string) { sourceRecords.use(path) }

func (t *sourceTable) use(path string) {
	t.saving.Lock()
	defer t.saving.Unlock()
	t.mu.Lock()
	defer t.mu.Unlock()
	t.recs = map[string]*sourceRecord{}
	t.meters = map[string]*sourceMeter{}
	t.path = ""
	if path == "" {
		return
	}
	t.path = filepath.Clean(path)
	for _, r := range readSourceRecords(t.path, t.now()) {
		r := r
		t.recs[r.Source] = &r
	}
}

func readSourceRecords(path string, now time.Time) []sourceRecord {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		sourceRecordsLog("download: source records %s unreadable, starting empty: %v", path, err)
		return nil
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, sourceRecordsFileMax+1))
	if err != nil || len(raw) > sourceRecordsFileMax {
		sourceRecordsLog("download: source records %s unreadable, starting empty", path)
		return nil
	}
	var doc sourceRecordsFile
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil || dec.More() || doc.Version != 1 {
		sourceRecordsLog("download: source records %s malformed, starting empty", path)
		return nil
	}
	var out []sourceRecord
	seen := map[string]bool{}
	for _, r := range doc.Sources {
		if !validRecordSource(r.Source) || seen[r.Source] || r.Rate < 0 || r.Failures < 0 || r.At.IsZero() ||
			now.Sub(r.At) > sourceRecordAge || r.At.After(now.Add(time.Minute)) {
			continue
		}
		seen[r.Source] = true
		out = append(out, r)
	}
	if len(out) > sourceRecordsMax {
		sort.Slice(out, func(i, j int) bool { return out[i].At.After(out[j].At) })
		out = out[:sourceRecordsMax]
	}
	return out
}

// validRecordSource admits the archive's key and a host key: a scheme, "://"
// and a host, with no path, query, userinfo or fragment.
func validRecordSource(s string) bool {
	if s == archiveSourceKey {
		return true
	}
	scheme, host, ok := strings.Cut(s, "://")
	if !ok || scheme == "" || host == "" || len(s) > 300 {
		return false
	}
	return !strings.ContainsAny(host, "/?#@ \t\r\n")
}

// fresh is r when it is recent enough to believe. The caller holds mu.
func (t *sourceTable) fresh(key string) *sourceRecord {
	r := t.recs[key]
	if r == nil || t.now().Sub(r.At) > sourceRecordAge {
		return nil
	}
	return r
}

// record is key's record, created. The caller holds mu.
func (t *sourceTable) record(key string) *sourceRecord {
	r := t.fresh(key)
	if r == nil {
		r = &sourceRecord{Source: key}
		t.recs[key] = r
	}
	return r
}

// observe folds a sample of bytes moved in d into key's rate.
func (t *sourceTable) observe(key string, bytes int64, d time.Duration) {
	if bytes <= 0 || d <= 0 || !validRecordSource(key) {
		return
	}
	sample := float64(bytes) / d.Seconds()
	t.mu.Lock()
	r := t.record(key)
	if r.Rate == 0 {
		r.Rate = sample
	} else {
		r.Rate = (1-sourceSmoothing)*r.Rate + sourceSmoothing*sample
	}
	r.At = t.now()
	t.dirty = true
	t.mu.Unlock()
	t.saveSoon()
}

// failed counts a failure in a row at key; answered ends the row.
func (t *sourceTable) failed(key string) {
	if !validRecordSource(key) {
		return
	}
	t.mu.Lock()
	r := t.record(key)
	r.Failures++
	r.At = t.now()
	t.dirty = true
	t.mu.Unlock()
	t.saveSoon()
}

func (t *sourceTable) answered(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if r := t.fresh(key); r != nil && r.Failures > 0 {
		r.Failures = 0
		t.dirty = true
	}
}

// rate is key's measured rate in bytes per second, and whether one is known
// and the source is healthy.
func (t *sourceTable) rate(key string) (float64, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.fresh(key)
	if r == nil || r.Rate <= 0 || r.Failures >= sourceUnhealthy {
		return 0, false
	}
	return r.Rate, true
}

// unhealthy reports a source that failed sourceUnhealthy times in a row
// within the record's age.
func (t *sourceTable) unhealthy(key string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	r := t.fresh(key)
	return r != nil && r.Failures >= sourceUnhealthy
}

// begin, moved and end meter the bodies open at key.
func (t *sourceTable) begin(key string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.meters[key]
	if m == nil {
		m = &sourceMeter{}
		t.meters[key] = m
	}
	if m.active == 0 {
		m.start, m.bytes = t.now(), 0
	}
	m.active++
}

func (t *sourceTable) moved(key string, n int) {
	t.mu.Lock()
	m := t.meters[key]
	if m == nil || n <= 0 {
		t.mu.Unlock()
		return
	}
	m.bytes += int64(n)
	now := t.now()
	d := now.Sub(m.start)
	if d < sourceSampleWindow || m.bytes < sourceSampleBytes {
		t.mu.Unlock()
		return
	}
	bytes := m.bytes
	m.start, m.bytes = now, 0
	t.mu.Unlock()
	t.observe(key, bytes, d)
}

func (t *sourceTable) end(key string) {
	t.mu.Lock()
	m := t.meters[key]
	if m == nil {
		t.mu.Unlock()
		return
	}
	m.active--
	if m.active > 0 {
		t.mu.Unlock()
		return
	}
	delete(t.meters, key)
	d := t.now().Sub(m.start)
	bytes := m.bytes
	t.mu.Unlock()
	if bytes >= sourceSampleBytes && d >= sourceSampleShort {
		t.observe(key, bytes, d)
	}
}

// saveSoon writes the file when the last write is old enough, without
// waiting for another writer.
func (t *sourceTable) saveSoon() {
	t.mu.Lock()
	due := t.path != "" && t.dirty && t.now().Sub(t.saved) >= sourceSaveEvery
	t.mu.Unlock()
	if !due {
		return
	}
	if sourceSaveAsync {
		go t.save()
		return
	}
	t.save()
}

// sourceSaveAsync writes the file in the background. Tests write it in the
// calling goroutine.
var sourceSaveAsync = true

// save replaces the file through cas, under its lock. A failed write leaves
// the last one, and the records stay in memory.
func (t *sourceTable) save() {
	if !t.saving.TryLock() {
		return
	}
	defer t.saving.Unlock()
	t.mu.Lock()
	path := t.path
	now := t.now()
	var out []sourceRecord
	for k, r := range t.recs {
		if now.Sub(r.At) > sourceRecordAge {
			delete(t.recs, k)
			continue
		}
		out = append(out, *r)
	}
	t.saved, t.dirty = now, false
	t.mu.Unlock()
	if path == "" {
		return
	}
	sort.Slice(out, func(i, j int) bool { return out[i].At.After(out[j].At) })
	if len(out) > sourceRecordsMax {
		out = out[:sourceRecordsMax]
	}
	slices.SortFunc(out, func(a, b sourceRecord) int { return strings.Compare(a.Source, b.Source) })
	raw, err := json.Marshal(sourceRecordsFile{Version: 1, Sources: out})
	if err != nil {
		return
	}
	if err := cas.ReplaceLimit(path, sourceRecordsFileMax, raw); err != nil {
		sourceRecordsLog("download: source records: could not keep them in %s; they stay in memory: %v", path, err)
	}
}

// sourceKeyOf is the record key of an HTTP(S) source's locator, or "".
func sourceKeyOf(locator string) string {
	u, err := url.Parse(locator)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return ""
	}
	return hostKey(u)
}

// originKey is the host key of the request that started req's redirect
// chain: a source's rate and health are recorded under the host its job
// names, wherever it redirects.
func originKey(req *http.Request) string {
	first := req
	for first.Response != nil && first.Response.Request != nil {
		first = first.Response.Request
	}
	return hostKey(first.URL)
}

// meteredBody counts the bytes read from a response at its source.
type meteredBody struct {
	io.ReadCloser
	key  string
	once sync.Once
}

func (b *meteredBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	sourceRecords.moved(b.key, n)
	return n, err
}

func (b *meteredBody) Close() error {
	err := b.ReadCloser.Close()
	b.once.Do(func() { sourceRecords.end(b.key) })
	return err
}

// meter records what a response says about its source's health and meters
// its body.
func meter(req *http.Request, resp *http.Response) {
	key := originKey(req)
	switch {
	case resp.StatusCode >= 500:
		sourceRecords.failed(key)
	case resp.StatusCode < 400:
		sourceRecords.answered(key)
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return
	}
	sourceRecords.begin(key)
	resp.Body = &meteredBody{ReadCloser: resp.Body, key: key}
}

// orderSources is sources in the order OA tries them for a request it built
// itself [DL-R56]: every source is given a priority by its place in the
// result. Sources with a measured rate trade places among themselves, fastest
// first; a source with no measurement keeps its place; an unhealthy one goes
// after every healthy one. A source that is no HTTP(S) URL keeps its place.
func orderSources(sources []Source) []Source {
	out := byPriority(sources)
	var places []int
	var known []Source
	rates := map[int]float64{}
	for i, s := range out {
		if rate, ok := sourceRecords.rate(sourceKeyOf(s.Locator)); ok {
			places = append(places, i)
			known = append(known, s)
			rates[len(known)-1] = rate
		}
	}
	order := make([]int, len(known))
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return rates[order[a]] > rates[order[b]] })
	for i, place := range places {
		out[place] = known[order[i]]
	}
	sort.SliceStable(out, func(a, b int) bool {
		return !sourceRecords.unhealthy(sourceKeyOf(out[a].Locator)) && sourceRecords.unhealthy(sourceKeyOf(out[b].Locator))
	})
	for i := range out {
		out[i].Priority = i
	}
	return out
}

// archiveSlowerThanSources reports that the archive's measured rate is
// clearly below the fastest measured source of spec, for OA's own job that
// then goes to its sources first [DL-R56].
func archiveSlowerThanSources(spec Spec) bool {
	archive, ok := sourceRecords.rate(archiveSourceKey)
	if !ok {
		return false
	}
	best := 0.0
	for _, s := range spec.Sources {
		if rate, ok := sourceRecords.rate(sourceKeyOf(s.Locator)); ok && rate > best {
			best = rate
		}
	}
	return best > 0 && archive < archiveSlower*best
}

// archiveMeter turns the archive copy's progress into samples of the
// archive's rate. start and base are where the copy began: the bytes the
// partial already held are rehashed within its time.
type archiveMeter struct {
	mu    sync.Mutex
	start time.Time
	base  int64
	last  int64
}

func (m *archiveMeter) progress(done int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := sourceRecords.now()
	if m.start.IsZero() {
		// The first report includes bytes rehashed from the partial.
		m.start, m.base, m.last = now, done, done
		return
	}
	m.last = done
	if d := now.Sub(m.start); d >= sourceSampleWindow && m.last-m.base >= sourceSampleBytes {
		sourceRecords.observe(archiveSourceKey, m.last-m.base, d)
		m.start, m.base = now, m.last
	}
}

func (m *archiveMeter) finish() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.start.IsZero() {
		return
	}
	// A whole copy is a sample however quickly it went: a local archive is
	// that fast.
	if d := sourceRecords.now().Sub(m.start); d > 0 && m.last-m.base >= sourceSampleBytes {
		sourceRecords.observe(archiveSourceKey, m.last-m.base, d)
	}
}
