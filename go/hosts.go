package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// HostConnections is the most requests this process keeps open to one host at
// once, counted across every job and every range of each [DL-R48]. It is the
// browsers' limit, and it keeps downloads within hosts' rate limits.
const HostConnections = 6

// waitInPlace is the longest a request waits at a host's gate while its job
// keeps its slot. A longer wait ends the attempt, and the job is adopted again
// when the host's time comes [DL-R49].
var waitInPlace = 30 * time.Second

// retryAfterMax is the longest a host's Retry-After holds it. A longer ask is
// held this long, so one answer cannot stop a host for the life of the runtime.
const retryAfterMax = 24 * time.Hour

// Cooldown bounds for a host that fails several requests in a row [DL-R49].
var (
	cooldownBase = time.Second
	cooldownMax  = 30 * time.Second
)

// ErrServerAskedToWait is a request that was not sent because its host asked,
// with Retry-After, for no request before a time still ahead, or because the
// host is cooling down after failures in a row. The attempt stays retryable.
var ErrServerAskedToWait = errors.New("download: server asked to wait")

// HostWaitError names the host and the time before which nothing is sent to
// it. Server says the host asked with Retry-After; otherwise this runner is
// cooling the host down.
type HostWaitError struct {
	Host   string
	Until  time.Time
	Server bool
}

func (e *HostWaitError) Error() string {
	wait := max(time.Until(e.Until).Round(time.Second), time.Second)
	if e.Server {
		return fmt.Sprintf("%v %s (%s)", ErrServerAskedToWait, wait, e.Host)
	}
	return fmt.Sprintf("download: %s failed several times in a row; the next try is in %s", e.Host, wait)
}

func (e *HostWaitError) Unwrap() error { return ErrServerAskedToWait }

// hostState is what this process knows about one host.
type hostState struct {
	slots chan struct{}
	// serverUntil is the host's own 503 Retry-After, which holds every
	// request to it [DL-R53].
	serverUntil time.Time
	// cooldownUntil is this runner cooling the host down after failures in
	// a row [DL-R49].
	cooldownUntil time.Time
	failures      int // requests failed in a row
}

// holdKey is one credential at one host: the host and the identity of the
// credential its requests carry, the account and the credential's name. An
// anonymous request's identity is empty, so anonymous requests share one key
// per host. No secret is part of it [DL-R53].
type holdKey struct {
	host     string
	identity credentialIdentity
}

// credentialIdentity names a credential without its secret: the account that
// holds it and its name, the pair the credential store seals under. The zero
// value is an anonymous request.
type credentialIdentity struct {
	account, name string
}

type hostTable struct {
	mu    sync.Mutex
	hosts map[string]*hostState
	// holds are the 429 Retry-After holds, one per credential at one host
	// [DL-R53].
	holds map[holdKey]time.Time
	// waits is the file the Retry-After holds are kept in across a restart,
	// or "" when they live in memory alone. saving orders its writes.
	waits  string
	saving sync.Mutex
}

// hosts is shared by every runner and fetcher in this process: a host's limit
// and its Retry-After are about the host, whoever is asking.
var hosts = &hostTable{hosts: map[string]*hostState{}, holds: map[holdKey]time.Time{}}

// hostKey names a host for its limit and its gate: the scheme, the lowercased
// name without a trailing dot, and the port unless it is the scheme's default.
// A plaintext answer never holds the same name's https requests.
func hostKey(u *url.URL) string {
	scheme := strings.ToLower(u.Scheme)
	name := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	port := u.Port()
	if (scheme == "https" && port == "443") || (scheme == "http" && port == "80") {
		port = ""
	}
	if port != "" {
		name = net.JoinHostPort(name, port)
	} else if strings.Contains(name, ":") {
		name = "[" + name + "]"
	}
	return scheme + "://" + name
}

func (t *hostTable) state(host string) *hostState {
	t.mu.Lock()
	defer t.mu.Unlock()
	s, ok := t.hosts[host]
	if !ok {
		s = &hostState{slots: make(chan struct{}, HostConnections)}
		t.hosts[host] = s
	}
	return s
}

// until is the time before which nothing goes to host from a request
// carrying identity, and whether the host asked for it: the later of the
// host's 503, the identity's 429 and the host's cooldown.
func (t *hostTable) until(host string, identity credentialIdentity) (time.Time, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	now := time.Now()
	var at time.Time
	server := false
	if s, ok := t.hosts[host]; ok {
		if s.serverUntil.After(now) {
			at, server = s.serverUntil, true
		}
		if s.cooldownUntil.After(now) && s.cooldownUntil.After(at) {
			at, server = s.cooldownUntil, false
		}
	}
	if held := t.holds[holdKey{host, identity}]; held.After(now) && held.After(at) {
		at, server = held, true
	}
	return at, server
}

// gate waits until host may be asked by a request carrying identity, or
// returns a *HostWaitError when the wait is longer than waitInPlace or runs
// past ctx's deadline.
func (t *hostTable) gate(ctx context.Context, host string, identity credentialIdentity) error {
	for {
		until, server := t.until(host, identity)
		if until.IsZero() {
			return nil
		}
		wait := time.Until(until)
		deadline, bounded := ctx.Deadline()
		if wait > waitInPlace || (bounded && deadline.Before(until)) {
			return &HostWaitError{Host: host, Until: until, Server: server}
		}
		// The job waits here, and says what for [DL-R60].
		word := WaitRetry
		if server {
			word = WaitServer
		}
		noteHostWait(ctx, waitUntil(word, until))
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// acquire takes one of host's connection slots, waiting for one to free.
func (t *hostTable) acquire(ctx context.Context, host string) (release func(), err error) {
	s := t.state(host)
	select {
	case s.slots <- struct{}{}:
	default:
		// Six requests are open at this host: the job waits for one to
		// close, and says so [DL-R48, DL-R60].
		noteHostWait(ctx, WaitHostLimit)
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	noteHostWait(ctx, "")
	var once sync.Once
	return func() { once.Do(func() { <-s.slots }) }, nil
}

// answered records what host said to a request carrying identity. A 429 with
// Retry-After holds that credential at host until that time, and a 503 with
// Retry-After holds every request to host [DL-R53]. Any other 5xx, and a 429
// or 503 without one, is a failure in a row; any other answer ends the row.
func (t *hostTable) answered(host string, identity credentialIdentity, resp *http.Response) {
	switch {
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable:
		at, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now())
		if !ok {
			t.failed(host)
			return
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			t.holdIdentity(host, identity, at)
		} else {
			t.hold(host, at, true)
		}
	case resp.StatusCode >= 500:
		t.failed(host)
	default:
		t.mu.Lock()
		if s, ok := t.hosts[host]; ok {
			s.failures = 0
		}
		t.mu.Unlock()
	}
}

// hold keeps every request from host until at: the host's own Retry-After
// when server, else a cooldown. A later time wins.
func (t *hostTable) hold(host string, at time.Time, server bool) {
	s := t.state(host)
	t.mu.Lock()
	changed := false
	if server && at.After(s.serverUntil) {
		s.serverUntil, changed = at, true
	} else if !server && at.After(s.cooldownUntil) {
		s.cooldownUntil = at
	}
	t.mu.Unlock()
	if changed {
		t.save()
	}
}

// holdIdentity keeps requests carrying identity from host until at. A later
// time wins.
func (t *hostTable) holdIdentity(host string, identity credentialIdentity, at time.Time) {
	t.mu.Lock()
	key := holdKey{host, identity}
	changed := at.After(t.holds[key])
	if changed {
		t.holds[key] = at
	}
	t.mu.Unlock()
	if changed {
		t.save()
	}
}

// failed counts a failure in a row. From the second on, the host cools down
// for a fully jittered time that doubles with each failure, up to cooldownMax.
func (t *hostTable) failed(host string) {
	s := t.state(host)
	t.mu.Lock()
	s.failures++
	n := s.failures
	t.mu.Unlock()
	if n < 2 {
		return
	}
	bound := cooldownBase
	for i := 2; i < n && bound < cooldownMax; i++ {
		bound *= 2
	}
	bound = min(bound, cooldownMax)
	t.hold(host, time.Now().Add(rand.N(bound)+1), false)
}

// retryAfter reads a Retry-After value, delay-seconds or an HTTP-date
// (RFC 9110 §10.2.3). A time already past is no wait, and a wait longer than
// retryAfterMax is that long.
func retryAfter(value string, now time.Time) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, false
	}
	var at time.Time
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds <= 0 {
			return time.Time{}, false
		}
		at = now.Add(time.Duration(min(seconds, int64(retryAfterMax/time.Second))) * time.Second)
	} else if date, err := http.ParseTime(value); err == nil {
		at = date
	} else {
		return time.Time{}, false
	}
	if latest := now.Add(retryAfterMax); at.After(latest) {
		at = latest
	}
	return at, at.After(now)
}

// hostLimited is the round trip every HTTP request of a download takes, each
// redirect hop included: it waits at the host's gate, holds one of the host's
// connection slots until the response body is closed, and records what the
// host answered. It decides nothing about whether a request may be sent; the
// egress checks before and around it do.
//
// identity names the credential a request carries, decided per hop by whether
// the hop carries it; nil or an empty answer is an anonymous request
// [DL-R53].
type hostLimited struct {
	next     http.RoundTripper
	identity func(*http.Request) credentialIdentity
}

func (h hostLimited) RoundTrip(req *http.Request) (*http.Response, error) {
	ctx, host := req.Context(), hostKey(req.URL)
	var identity credentialIdentity
	if h.identity != nil {
		identity = h.identity(req)
	}
	var release func()
	for {
		if err := hosts.gate(ctx, host, identity); err != nil {
			return nil, err
		}
		r, err := hosts.acquire(ctx, host)
		if err != nil {
			return nil, err
		}
		// A host may have answered with a Retry-After while this request
		// waited for its slot.
		if until, _ := hosts.until(host, identity); until.IsZero() {
			release = r
			break
		}
		r()
	}
	next := h.next
	if next == nil {
		next = http.DefaultTransport
	}
	resp, err := next.RoundTrip(req)
	if err != nil {
		release()
		// This machine refusing the address is no failure of the host.
		if ctx.Err() == nil && !errors.Is(err, ErrUnreachable) {
			hosts.failed(host)
			sourceRecords.failed(originKey(req))
		}
		return nil, err
	}
	hosts.answered(host, identity, resp)
	resp.Body = &releasingBody{ReadCloser: resp.Body, release: release}
	// The source's rate and health are recorded for OA's ordering [DL-R56].
	meter(req, resp)
	return resp, nil
}

// releasingBody gives the host's slot back when the body is closed.
type releasingBody struct {
	io.ReadCloser
	release func()
}

func (b *releasingBody) Close() error {
	err := b.ReadCloser.Close()
	b.release()
	return err
}

// serverWait is the latest time a host asked an attempt's job to wait until,
// read from the error that ended the attempt.
func serverWait(err error) time.Time {
	var latest time.Time
	var walk func(error)
	walk = func(err error) {
		if err == nil {
			return
		}
		var wait *HostWaitError
		var status *StatusError
		switch e := err.(type) {
		case *HostWaitError:
			wait = e
		case *StatusError:
			status = e
		}
		if wait != nil && wait.Until.After(latest) {
			latest = wait.Until
		}
		if status != nil && status.RetryAt.After(latest) {
			latest = status.RetryAt
		}
		switch u := err.(type) {
		case interface{ Unwrap() []error }:
			for _, e := range u.Unwrap() {
				walk(e)
			}
		case interface{ Unwrap() error }:
			walk(u.Unwrap())
		}
	}
	walk(err)
	return latest
}
