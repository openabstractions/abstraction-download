package download

import (
	"encoding/json"
	"sync"

	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	job "github.com/openabstractions/abstraction-job/go"
)

// ScheduleExtension is the record extension key that carries a download's
// scheduling hints, a JSON object with an optional class [DL-R46].
var ScheduleExtension = request.ScheduleExtensions[0]

// Class is a download's schedule@1 class. The runner starts interactive work
// first, then normal, then background [DL-R46].
type Class string

const (
	// ClassInteractive is work a person or an app is waiting for.
	ClassInteractive Class = "interactive"
	// ClassNormal is the default.
	ClassNormal Class = "normal"
	// ClassBackground is prefetch, predictive residency and updates.
	ClassBackground Class = "background"
)

// rank orders classes for the scheduler: lower starts first.
func (c Class) rank() int {
	switch c {
	case ClassInteractive:
		return 0
	case ClassBackground:
		return 2
	}
	return 1
}

// ParseClass reads a class word. A word schedule@1 does not list reads as
// normal [DL-R46].
func ParseClass(word string) Class {
	switch Class(word) {
	case ClassInteractive, ClassBackground:
		return Class(word)
	}
	return ClassNormal
}

type scheduleHint struct {
	Class string `json:"class,omitempty"`
}

// ClassOf is the class a record's schedule@1 extension names, or normal.
func ClassOf(r *job.Record) Class {
	if r == nil {
		return ClassNormal
	}
	raw, ok := r.Extensions[ScheduleExtension]
	if !ok {
		return ClassNormal
	}
	var s scheduleHint
	if json.Unmarshal(raw, &s) != nil {
		return ClassNormal
	}
	return ParseClass(s.Class)
}

// SetClass writes class into a record's schedule@1 extension. A writer calls
// it on a record before submitting it, or under the record's lease. Normal is
// written as an absent extension.
func SetClass(r *job.Record, class Class) {
	if class = ParseClass(string(class)); class == ClassNormal {
		delete(r.Extensions, ScheduleExtension)
		return
	}
	if r.Extensions == nil {
		r.Extensions = map[string]json.RawMessage{}
	}
	//unchecked: a struct of one string cannot fail to marshal
	raw, _ := json.Marshal(scheduleHint{Class: string(class)})
	r.Extensions[ScheduleExtension] = raw
}

// Classes holds classes the runtime sets for jobs it already accepted: the
// Panel's "Download now" for the person, and OA's own background work. A
// class set here outranks the record's own until the job transfers, and the runner
// writes it into the record when it next holds the job's lease, so a restart
// keeps it [DL-R46]. The zero value is ready to use and safe for concurrent use.
type Classes struct {
	mu      sync.Mutex
	set     map[string]Class
	changes changeSignal
}

// Set gives job id class, ahead of the record's own.
func (c *Classes) Set(id string, class Class) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.set == nil {
		c.set = map[string]Class{}
	}
	c.set[id] = ParseClass(string(class))
	c.changes.fire()
}

// changed is closed at the next Set. A nil Classes never changes.
func (c *Classes) changed() <-chan struct{} {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.changes.next()
}

// changeSignal wakes everyone waiting for the next change of its owner. The
// owner's lock guards it; the zero value is ready.
type changeSignal struct{ ch chan struct{} }

// next is closed at the next fire.
func (s *changeSignal) next() <-chan struct{} {
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

func (s *changeSignal) fire() {
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}

// Raise sets job id to interactive: the Panel's "Download now".
func (c *Classes) Raise(id string) { c.Set(id, ClassInteractive) }

func (c *Classes) get(id string) (Class, bool) {
	if c == nil {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	class, ok := c.set[id]
	return class, ok
}

func (c *Classes) forget(id string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.set, id)
}

// classOf is the class the scheduler uses for rec: the runtime's, else the
// record's own.
func (r *Runner) classOf(rec *job.Record) Class {
	return EffectiveClass(rec, r.Raises, r.Classes)
}

// InteractivePerApp is how many of one app's jobs read as interactive at once,
// running or waiting. Four covers the model set or template files one person
// waits on [DL-R52].
const InteractivePerApp = 4

// capInteractive reads an app's interactive jobs beyond InteractivePerApp as
// normal, until one of its four ends. Its running interactive jobs count first,
// then its waiting ones in the store's order. A class the runtime set, such as
// the Panel's "Download now", is outside the four. A job read as normal this
// way writes one log line [DL-R52].
func (r *Runner) capInteractive(cands []candidate, active []activeJob) {
	raised := func(id string) bool {
		_, ok := r.Classes.get(id)
		_, record := r.raisedRecords.Load(id)
		return ok || record || r.Raises.Has(id)
	}
	held := map[string]int{}
	for _, a := range active {
		if !a.paused && a.view.class == ClassInteractive && !raised(a.view.id) {
			held[a.view.app]++
		}
	}
	for i := range cands {
		c := &cands[i]
		if c.class != ClassInteractive || raised(c.id) {
			continue
		}
		if held[c.app] < InteractivePerApp {
			held[c.app]++
			r.capped.Delete(c.id)
			continue
		}
		c.class = ClassNormal
		if _, logged := r.capped.LoadOrStore(c.id, true); !logged && r.Logf != nil {
			r.Logf("download %s reads as normal: its app already has %d interactive downloads", c.id, InteractivePerApp)
		}
	}
}
