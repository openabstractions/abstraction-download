package download

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/json"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	identity "github.com/openabstractions/abstraction-identity"
	job "github.com/openabstractions/abstraction-job/go"
)

// ProvenanceExtension is the record extension in which the runner names the
// sources that delivered a finished file's bytes [DL-R54].
var ProvenanceExtension = request.ProvenanceExtensions[0]

// Bound is one delivering source's bound on who may take the bytes it
// delivered: a credential name at a host, or an exact locator by its SHA-256.
// An open source carries none [DL-R54].
type Bound = provenance.Bound

// provenanceDoc is provenance@1: the indices into the spec's sources that
// delivered bytes in any attempt, and the bounds of bytes taken from another
// record or the archive.
type provenanceDoc struct {
	Sources []int   `json:"sources"`
	Bounds  []Bound `json:"bounds,omitempty"`
}

// sourceBound is src's bound, and false for an open source: no credential,
// no userinfo and no query. A locator that does not parse is bound to itself.
func sourceBound(src Source) (Bound, bool) {
	u, err := url.Parse(src.Locator)
	if name := src.Attrs[CredentialAttr]; name != "" {
		host := ""
		if err == nil {
			host = hostKey(u)
		}
		return Bound{Kind: provenance.KindCredential, Host: host, Credential: name}, true
	}
	if err != nil || u.User != nil || u.RawQuery != "" || u.ForceQuery {
		return Bound{Kind: provenance.KindLocator, LocatorSHA256: provenance.LocatorDigest(src.Locator)}, true
	}
	return Bound{}, false
}

// specBounds is the bound of every listed source of spec.
func specBounds(spec Spec, indices []int) []Bound {
	var out []Bound
	for _, i := range indices {
		if b, bound := sourceBound(spec.Sources[i]); bound {
			out = append(out, b)
		}
	}
	return provenance.Canonical(out)
}

func allIndices(spec Spec) []int {
	out := make([]int, len(spec.Sources))
	for i := range out {
		out[i] = i
	}
	return out
}

// recordBounds is the provenance of a finished record's bytes. A record
// without provenance@1, every record from before 0.9.0 among them, takes the
// bound of every source in its spec. ok is false for a provenance@1 that is
// not exactly what the runner writes; nothing is reused under it [DL-R54].
func recordBounds(rec *job.Record, spec Spec) (bounds []Bound, ok bool) {
	raw, present := rec.Extensions[ProvenanceExtension]
	if !present {
		return specBounds(spec, allIndices(spec)), true
	}
	doc, err := decodeProvenance(raw, len(spec.Sources))
	if err != nil {
		return nil, false
	}
	return provenance.Canonical(append(specBounds(spec, doc.Sources), doc.Bounds...)), true
}

func decodeProvenance(raw []byte, sources int) (provenanceDoc, error) {
	var doc provenanceDoc
	if len(raw) > provenance.MaxBytes {
		return doc, provenance.ErrUnreadable
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&doc); err != nil || dec.More() {
		return doc, provenance.ErrUnreadable
	}
	seen := map[int]bool{}
	for _, i := range doc.Sources {
		if i < 0 || i >= sources || seen[i] {
			return doc, provenance.ErrUnreadable
		}
		seen[i] = true
	}
	if err := provenance.Check(doc.Bounds); err != nil {
		return doc, err
	}
	return doc, nil
}

// strictestProvenance writes provenance@1 naming every source of rr's spec:
// the bound of bytes a delegate delivered or left behind, since it may have
// fetched from any source. The bounds the job already inherited from the
// archive or another record stay, and an unreadable value stays unreadable,
// which only the job's owner meets [DL-R54].
func strictestProvenance(rr *job.Record) error {
	spec, err := SpecOf(rr)
	if err != nil {
		return err
	}
	doc := provenanceDoc{Sources: allIndices(spec)}
	if raw, present := rr.Extensions[ProvenanceExtension]; present {
		kept, err := decodeProvenance(raw, len(spec.Sources))
		if err != nil {
			return nil
		}
		doc.Bounds = kept.Bounds
	}
	if rr.Extensions == nil {
		rr.Extensions = map[string]json.RawMessage{}
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	rr.Extensions[ProvenanceExtension] = raw
	return nil
}

// ownerOf is the authenticated owner of job id, the identity.Subject the job
// provider authenticated for it. An empty Program names no authenticated
// owner. An owner found is kept
// while the job is this runner's (forgetJob); an answer naming none, which a
// failed lookup also gives, is asked again next time.
func (r *Runner) ownerOf(id string) identity.Subject {
	if r.OwnerOf == nil {
		return identity.Subject{}
	}
	if o, ok := r.owners.Load(id); ok {
		return o.(identity.Subject)
	}
	o := r.OwnerOf(id)
	if o.Program != "" {
		r.owners.Store(id, o)
	}
	return o
}

// ownerOfRecord is the authenticated owner of another job whose bytes are
// offered, asked each time and kept nowhere.
func (r *Runner) ownerOfRecord(id string) identity.Subject {
	if r.OwnerOf == nil {
		return identity.Subject{}
	}
	return r.OwnerOf(id)
}

// accountTag names the account of job id's owner in the bound of the
// archive entry for digest: the HMAC tag under that account's key, or "" when
// the runner has no key for it [DL-R54].
func (r *Runner) accountTag(id, digest string) string {
	if r.AccountKey == nil {
		return ""
	}
	key, ok := r.AccountKey(r.ownerOf(id))
	if !ok {
		return ""
	}
	return provenance.AccountTag(key, digest)
}

// stampAccount stamps each credential bound without an account with the tag
// of job id's owner account for the entry digest: the account whose
// credential fetched the bytes. A job whose account has no key stamps
// nothing, and the archive then reuses its credentialed bytes for no job
// [DL-R54].
func (r *Runner) stampAccount(id, digest string, bounds []Bound) []Bound {
	tag := r.accountTag(id, digest)
	out := slices.Clone(bounds)
	for i, b := range out {
		if b.Kind == provenance.KindCredential && b.Account == "" {
			out[i].Account = tag
		}
	}
	return provenance.Canonical(out)
}

// forgetJob drops what this runner kept about job id while it ran it.
func (r *Runner) forgetJob(id string) {
	r.owners.Delete(id)
	r.accounts.Delete(id)
}

// sameOwner is rule 1 of DL-R54: both jobs have the same authenticated
// owner, program and account, read from the provider and never a record.
func (r *Runner) sameOwner(a, b string) bool {
	x, y := r.ownerOf(a), r.ownerOfRecord(b)
	return x.Program != "" && x == y
}

// credentialAllowed asks CheckCredential whether job id may apply src's
// credential to host now. A runner without the hook applies its own
// credentials to every job it runs.
func (r *Runner) credentialAllowed(id string, src Source, u *url.URL) bool {
	if r.CheckCredential == nil {
		return true
	}
	return r.CheckCredential(id, src, strings.ToLower(u.Hostname())) == nil
}

// meets reports whether the job asking, rec with spec, satisfies bound b of
// bytes fetched under account: an identical locator for a locator bound; for
// a credential bound, a source on that host naming that credential, in the
// same account, that its Check allows now [DL-R54, conditions 3 and 4].
// sameAccount true compares account with the asking job's owner account, for
// store records. A bound that names an account tag, as an archive entry's
// does, is met only by a job whose own account key gives that tag for the
// entry's digest; with sameAccount false, a
// credential bound naming no account is met by no job.
func (r *Runner) meets(id string, spec Spec, b Bound, account string, sameAccount bool) bool {
	switch b.Kind {
	case provenance.KindLocator:
		for _, s := range spec.Sources {
			if provenance.LocatorDigest(s.Locator) == b.LocatorSHA256 {
				return true
			}
		}
	case provenance.KindCredential:
		if b.Account != "" {
			// The tag is over the entry's digest, which is the asking
			// job's own.
			if tag := r.accountTag(id, spec.Artifact.Digest); tag == "" || !hmac.Equal([]byte(b.Account), []byte(tag)) {
				return false
			}
		} else if !sameAccount {
			return false
		}
		if sameAccount && r.ownerOf(id).Account != account {
			return false
		}
		// A runner that names owners matches no unknown account with
		// another unknown one: a failed lookup on both sides says nothing
		// about whether they share an account.
		if sameAccount && account == "" && r.OwnerOf != nil {
			return false
		}
		for _, s := range spec.Sources {
			if s.Attrs[CredentialAttr] != b.Credential {
				continue
			}
			u, err := url.Parse(s.Locator)
			if err != nil || hostKey(u) != b.Host {
				continue
			}
			if r.credentialAllowed(id, s, u) {
				return true
			}
		}
	}
	return false
}

// meetsAll reports whether the asking job satisfies every bound.
func (r *Runner) meetsAll(id string, spec Spec, bounds []Bound, account string, sameAccount bool) bool {
	for _, b := range bounds {
		if !r.meets(id, spec, b, account, sameAccount) {
			return false
		}
	}
	return true
}

// provenFor is DL-R28's proven files that job rec may take: those its own app
// fetched (rule 1), and those whose provenance it meets (rules 2 to 4). A
// file it may not take leaves no trace: it is not offered, and nothing is
// logged [DL-R54].
func (r *Runner) provenFor(rec *job.Record, spec Spec) []Source {
	var out []Source
	// A box takes only its own box's bytes: naming a digest never gives it a
	// file another owner fetched (box admission ruling §3).
	boxed := r.boxOwned(rec.ID)
	for _, c := range provenCopies(r.Store, spec.Artifact.Digest, rec.ID) {
		bounds, ok := recordBounds(c.rec, c.spec)
		switch {
		case r.sameOwner(rec.ID, c.rec.ID):
			if !ok {
				bounds = specBounds(c.spec, allIndices(c.spec))
			}
		case boxed || !ok || !r.meetsAll(rec.ID, spec, bounds, r.ownerOfRecord(c.rec.ID).Account, true):
			continue
		}
		c.src.Priority = -200 + len(out)
		c.src.inherited = bounds
		out = append(out, c.src)
	}
	return out
}

// provenanceMarks accumulates, durably, the sources that may have delivered
// bytes to one job, before any of them sends a byte. A superset is recorded
// where a subset is not: a source is marked before it is opened [DL-R54].
type provenanceMarks struct {
	store job.Store
	id    string
	epoch int64

	mu      sync.Mutex
	doc     provenanceDoc
	written bool
}

// startMarks begins a run's provenance. A job with no proven bytes starts
// empty, which drops any provenance@1 the record carries from elsewhere:
// only this runner writes it. A job resuming proven bytes keeps its own;
// without one, or with one it cannot read, it takes every spec source.
func (r *Runner) startMarks(rec *job.Record, spec Spec, epoch int64) *provenanceMarks {
	m := &provenanceMarks{store: r.Store, id: rec.ID, epoch: epoch, doc: provenanceDoc{Sources: []int{}}}
	cp, err := CheckpointOf(rec)
	have := int64(0)
	if err == nil {
		if rs, err := cp.Proven(); err == nil {
			have = rs.Total()
		}
	}
	if err != nil || have > 0 || rec.Progress.Done > 0 {
		raw, present := rec.Extensions[ProvenanceExtension]
		doc, derr := decodeProvenance(raw, len(spec.Sources))
		if !present || derr != nil {
			doc = provenanceDoc{Sources: allIndices(spec)}
		}
		m.doc = doc
		m.written = present && derr == nil
	}
	r.marks.Store(rec.ID, m)
	return m
}

func (r *Runner) marksFor(id string) *provenanceMarks {
	if m, ok := r.marks.Load(id); ok {
		return m.(*provenanceMarks)
	}
	return nil
}

// mark records that src may deliver bytes, before it is opened. A store that
// refuses the write stops the source from being opened.
func (m *provenanceMarks) mark(src Source) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	grew := m.add(src.index-1, src.inherited)
	if !grew && m.written {
		return nil
	}
	_, err := m.store.Update(m.id, m.epoch, func(rr *job.Record) error {
		m.set(rr)
		return nil
	})
	m.written = err == nil
	return err
}

// inherit adds the bounds of bytes taken from the archive. The completion
// write records them.
func (m *provenanceMarks) inherit(bounds []Bound) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.add(-1, bounds) {
		m.written = false
	}
}

// inheritNow adds the bounds of an archive entry and writes them down before
// its first byte is copied, as mark does for a source: bytes it leaves behind
// for the sources to continue keep its bounds across a crash [DL-R57].
func (m *provenanceMarks) inheritNow(bounds []Bound) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.add(-1, bounds) && m.written {
		return nil
	}
	_, err := m.store.Update(m.id, m.epoch, func(rr *job.Record) error {
		m.set(rr)
		return nil
	})
	m.written = err == nil
	return err
}

// add puts index and bounds into the document, and reports whether it grew.
func (m *provenanceMarks) add(index int, bounds []Bound) bool {
	grew := false
	if index >= 0 && !slices.Contains(m.doc.Sources, index) {
		m.doc.Sources = append(m.doc.Sources, index)
		slices.Sort(m.doc.Sources)
		grew = true
	}
	for _, b := range bounds {
		if !slices.Contains(m.doc.Bounds, b) {
			m.doc.Bounds = provenance.Canonical(append(m.doc.Bounds, b))
			grew = true
		}
	}
	return grew
}

// set writes the document into rr. The caller holds mu, or owns m alone.
func (m *provenanceMarks) set(rr *job.Record) {
	if rr.Extensions == nil {
		rr.Extensions = map[string]json.RawMessage{}
	}
	//unchecked: a struct of ints and strings cannot fail to marshal
	raw, _ := json.Marshal(m.doc)
	rr.Extensions[ProvenanceExtension] = raw
}

// record writes the document into rr at completion.
func (m *provenanceMarks) record(rr *job.Record) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.set(rr)
}

// inherited is the bounds of bytes this job took from the archive or another
// record so far.
func (m *provenanceMarks) inherited() []Bound {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.doc.Bounds)
}

// bounds is the provenance the document names for spec.
func (m *provenanceMarks) bounds(spec Spec) []Bound {
	if m == nil {
		return specBounds(spec, allIndices(spec))
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return provenance.Canonical(append(specBounds(spec, m.doc.Sources), m.doc.Bounds...))
}

// BoundedArchive is a DownloadArchive that keeps each entry's provenance. A
// runner whose archive implements it fills a job only from an entry whose
// bounds the job meets, and keeps the job's bounds with its copy [DL-R54].
// An archive without it is read as open.
type BoundedArchive interface {
	DownloadArchive
	// FillBounded is Fill taking only an entry whose bounds allow accepts,
	// and returning the bounds of the entry it filled from.
	FillBounded(ctx context.Context, digest string, size int64, partial string, allow func([]Bound) bool, progress func(done, total int64)) (int64, bool, []Bound)
	// KeepBounded is Keep with the bounds of the delivered bytes.
	KeepBounded(operation, final, digest string, bounds []Bound)
}

// credentialCheckCache keeps a credential Check's answer for a scheduler's
// join decision a short while; a reuse itself always asks again.
type credentialCheckCache struct {
	mu      sync.Mutex
	answers map[string]credentialAnswer
	// asking holds the keys whose Check is still running.
	asking map[string]bool
}

type credentialAnswer struct {
	ok bool
	at time.Time
}

const credentialCheckFresh = 10 * time.Second

// joinCheckBudget is the longest a join decision waits for a credential
// Check. A Check still running then counts as not met for this pass, and its
// answer is kept for the next one.
var joinCheckBudget = 500 * time.Millisecond

// joinMeets is meets for a scheduler's join decision: the same rules, with a
// credential Check answered within the last ten seconds reused, and a Check
// that takes longer than joinCheckBudget read as not met for now.
func (r *Runner) joinMeets(id string, spec Spec) func(Bound, string) bool {
	return func(b Bound, account string) bool {
		if b.Kind != provenance.KindCredential || r.CheckCredential == nil {
			return r.meets(id, spec, b, account, true)
		}
		key := id + "\x00" + b.Host + "\x00" + b.Credential + "\x00" + b.Account + "\x00" + account
		c := &r.joinChecks
		c.mu.Lock()
		got, ok := c.answers[key]
		asking := c.asking[key]
		if !ok || time.Since(got.at) >= credentialCheckFresh {
			if c.asking == nil {
				c.asking = map[string]bool{}
			}
			c.asking[key] = true
		}
		c.mu.Unlock()
		if ok && time.Since(got.at) < credentialCheckFresh {
			return got.ok
		}
		if asking {
			return false
		}
		answer := make(chan bool, 1)
		go func() {
			yes := r.meets(id, spec, b, account, true)
			c.mu.Lock()
			if c.answers == nil || len(c.answers) > 4096 {
				c.answers = map[string]credentialAnswer{}
			}
			c.answers[key] = credentialAnswer{ok: yes, at: time.Now()}
			delete(c.asking, key)
			c.mu.Unlock()
			answer <- yes
		}()
		timer := time.NewTimer(joinCheckBudget)
		defer timer.Stop()
		select {
		case yes := <-answer:
			return yes
		case <-timer.C:
			return false
		}
	}
}

// boxOwned reports a job an OA box submitted (identity ID-O1). Such a job
// fills from neither the archive nor another owner's proven bytes.
func (r *Runner) boxOwned(id string) bool {
	return identity.ValidOneBoxSubject(r.ownerOf(id).Program)
}
