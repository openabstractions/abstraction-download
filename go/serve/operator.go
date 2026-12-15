package serve

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	download "github.com/openabstractions/abstraction-download/go"
	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// operatorContract is the wire name of the person's download operator.
const operatorContract = "abstraction.download/operator@1"

// Fallback titles for an app the directory does not name.
const (
	titleOwn     = "OpenAbstractions"
	titleUnknown = "Another program"
)

// KindOperatorContract names the operator service the download execution
// serves on the job provider endpoint.
func (HTTPExecution) KindOperatorContract() string { return operatorContract }

// KindOperatorService serves abstraction.download/operator@1 for one
// connection. Every call asks view for its decision before reading anything.
func (e HTTPExecution) KindOperatorService(view *acceptanceprovider.KindView) api.ServedService {
	return &operators.DownloadOperatorDispatcher{
		Handler: downloadOperator{view: view, e: e},
		// Each call's checks take the caller's deadline.
		HandlerFor: func(ctx context.Context) operators.DownloadOperator {
			return downloadOperator{view: view.WithContext(ctx), e: e}
		},
	}
}

type downloadOperator struct {
	view *acceptanceprovider.KindView
	e    HTTPExecution
}

// ListDownloads lists the units of work holding a download, with the app
// that asked and the service's live figures.
func (o downloadOperator) ListDownloads(cursor string, limit int64) (operators.DownloadPage, error) {
	refused := func(outcome api.InventoryOutcome) (operators.DownloadPage, error) {
		return operators.DownloadPage{Outcome: outcome, Rows: []operators.DownloadRow{}}, nil
	}
	switch o.view.Decide("ListDownloads") {
	case acceptanceprovider.KindUnavailable:
		return refused(api.InventoryOutcomeUnavailable)
	case acceptanceprovider.KindForbidden:
		return refused(api.InventoryOutcomeForbidden)
	}
	now := time.Now()
	store := o.view.Store()
	page := acceptanceprovider.ListKindUnits(o.view, cursor, limit, func(u acceptanceprovider.KindUnit) (operators.DownloadRow, bool) {
		row, keep := o.e.downloadRow(u, now)
		if keep {
			// The bytes ended downloads keep in OA's work folder.
			words := map[string]bool{}
			for _, n := range u.Nodes {
				row.PartialBytes += download.KeptBytes(store, n.Record)
				if n.Record != nil && n.Record.Kind == download.Kind {
					words[download.SourceWord(n.Record)] = true
				}
			}
			// A unit names where its bytes came from only when every
			// download in it names the same place.
			if len(words) == 1 {
				for word := range words {
					row.Source = word
				}
			}
		}
		return row, keep
	})
	return operators.DownloadPage{Outcome: page.Outcome, Rows: page.Rows, Next: page.Next, Complete: page.Complete}, nil
}

// terminalState reports a snapshot state with nothing left to do.
func terminalState(s api.WorkState) bool {
	return s == api.WorkStateComplete || s == api.WorkStateFailed || s == api.WorkStateCancelled
}

// downloadRow is one unit's row, or false when the unit holds no download.
// A row carries no host, locator, credential name, path, subject or
// account.
func (e HTTPExecution) downloadRow(u acceptanceprovider.KindUnit, now time.Time) (operators.DownloadRow, bool) {
	var downloads []acceptanceprovider.KindNode
	for _, n := range u.Nodes {
		if n.Record != nil && n.Record.Kind == download.Kind {
			downloads = append(downloads, n)
		}
	}
	if len(downloads) == 0 {
		return operators.DownloadRow{}, false
	}
	slices.SortFunc(downloads, func(a, b acceptanceprovider.KindNode) int { return strings.Compare(a.Record.ID, b.Record.ID) })
	row := operators.DownloadRow{
		Head: u.Unit.Head, Group: u.Unit.Group, ApplicationTitle: e.appTitle(u.Owner), State: u.Unit.State, Progress: u.Unit.Progress,
		Operations: int64(len(downloads)), Complete: u.Unit.Complete, CancellationRequested: u.Unit.CancellationRequested,
		Label: rowLabel(u), Failure: u.Unit.Failure, ScheduleClass: string(download.ClassNormal),
	}
	// unfinished are the downloads with work left, by their records: a
	// complete member staged for its group reads running in its snapshot and
	// takes no intent. pending are the downloads whose snapshot is not yet
	// terminal, the staged ones among them, for the waiting word.
	var unfinished, pending []acceptanceprovider.KindNode
	for _, n := range downloads {
		if !n.Record.State.Terminal() {
			unfinished = append(unfinished, n)
		}
		if !terminalState(n.Snapshot.State) {
			pending = append(pending, n)
		}
	}
	best := download.ClassBackground
	paused := len(unfinished) > 0
	var rate, left int64
	totalsKnown := len(unfinished) > 0
	moving := false
	for _, n := range unfinished {
		class := download.EffectiveClass(n.Record, e.Raises, e.Classes)
		if classRank(class) < classRank(best) {
			best = class
		}
		row.Raised = row.Raised || e.Raises.IsRaised(n.Record)
		paused = paused && n.Record.Intent != nil && n.Record.Intent.Want == job.WantPause
		done, total := n.Snapshot.Progress.Done, n.Snapshot.Progress.Total
		if p, ok := e.Live.Progress(n.Record.ID); ok {
			if p.Moving && p.Rate > 0 {
				rate += p.Rate
			}
			moving = moving || p.Moving
			done = max(done, p.Done)
			if p.Total > 0 {
				total = p.Total
			}
		}
		if total <= 0 {
			totalsKnown = false
		} else {
			left += max(0, total-done)
		}
	}
	if len(unfinished) > 0 {
		row.ScheduleClass = string(best)
	}
	row.Paused = paused
	row.BytesPerSecond = rate
	// The ETA appears only once every total is known and a rate exists,
	// which DL-R59 gives after 3 s of transfer.
	if totalsKnown && rate > 0 {
		row.SecondsLeft = (left + rate - 1) / rate
	}
	// The first unfinished download's word, skipping a staged member while
	// another still moves; the person reads pool:ahead with its count.
	for _, n := range pending {
		word := n.Snapshot.Waiting
		if word == "group:staged" && moving {
			continue
		}
		if word == download.WaitAhead {
			if full := e.Live.Waiting(n.Record.ID); strings.HasPrefix(full, download.WaitAhead+":") {
				word = full
			}
		}
		row.Waiting = word
		break
	}
	if word := finishWaiting(u, len(unfinished) > 0); word != "" {
		row.Waiting = word
	}
	row.Reason = download.WaitingReason(row.Waiting, now)
	for _, n := range downloads {
		if err := download.LastFailure(n.Record); err != nil {
			if rule := download.EgressRule(err.Error()); rule != "" {
				row.Refusal = rule
				break
			}
		}
	}
	row.Failure = rowFailure(u.Unit.Failure, row.Refusal)
	var latest time.Time
	for _, n := range downloads {
		if t := n.Record.UpdatedAt.Time; t.After(latest) {
			latest = t
		}
	}
	if !latest.IsZero() {
		row.UpdatedAt = latest.UTC().Format("2006-01-02T15:04:05.000000Z07:00")
	}
	if len(downloads) == 1 && downloads[0].Record.State == job.StateComplete {
		if spec, err := download.SpecOf(downloads[0].Record); err == nil {
			row.Digest = spec.Artifact.Digest
		}
	}
	return row, true
}

// rowFailure is the unit's failure with a message of closed text: DL-G8's
// plain reason for an egress refusal, the disk floor's sizes, or the cause
// in words. The unit's own message can name a host, a locator, a person's
// note or a credential, which a row never carries.
func rowFailure(f *api.WorkFailure, refusal string) *api.WorkFailure {
	if f == nil {
		return nil
	}
	c := *f
	switch {
	case refusal != "":
		c.Message = download.EgressRefusalReason(refusal, f.Message)
	case strings.HasPrefix(f.Message, "not enough disk space: "):
		c.Message = plainDiskSpace(f.Message)
	case download.PlainFailure(f.Message) != "":
		c.Message = download.PlainFailure(f.Message)
	default:
		c.Message = "download attempt failed"
		if f.Cause != "" {
			c.Message += ": " + strings.ReplaceAll(string(f.Cause), "_", " ")
		}
	}
	return &c
}

// rowLabel is the unit's label. A label the provider derived names the
// source's host (DeriveLabel), which a row never carries, so the row reads
// the file's name alone.
func rowLabel(u acceptanceprovider.KindUnit) string {
	if len(u.Nodes) == 0 || !u.Nodes[0].Snapshot.LabelDerived || u.Unit.Label != u.Nodes[0].Snapshot.Label {
		return u.Unit.Label
	}
	// A derived label reads "<host> · <file>"; a source with no path
	// segment derived the host alone.
	_, file, ok := strings.Cut(u.Unit.Label, LabelSeparator)
	if !ok {
		return ""
	}
	return file
}

func classRank(c download.Class) int {
	switch c {
	case download.ClassInteractive:
		return 0
	case download.ClassBackground:
		return 2
	}
	return 1
}

// titleFallbacks keeps one log line per program per process for an app the
// directory does not name.
var titleFallbacks sync.Map

// appTitle is the display title of the program the provider authenticated
// for a unit: the directory's title; OpenAbstractions for the runtime and its
// operator programs; the program file's base name without its extension;
// or "Another program" for a subject with no local file. It never carries a
// path, an account or a subject.
func (e HTTPExecution) appTitle(owner *acceptanceprovider.AuthenticatedSubject) string {
	if owner == nil || owner.Program == "" {
		return titleUnknown
	}
	if e.OwnRequest != nil && e.OwnRequest(owner.Account, owner.Program) {
		return titleOwn
	}
	if e.AppTitle != nil {
		if title, ok := e.AppTitle(owner.Program); ok {
			if title = displayTitle(title); title != "" {
				return title
			}
		}
	}
	// The base name of a local program file; a subject with none, such
	// as a package family name or a remote subject, reads as another
	// program.
	file := owner.Executable
	if file == "" && !strings.HasPrefix(owner.Program, "remote:") {
		file = owner.Program
	}
	title := titleUnknown
	if file != "" && filepath.IsAbs(file) {
		base := filepath.Base(file)
		if name := displayTitle(strings.TrimSuffix(base, filepath.Ext(base))); name != "" && base != "." && base != string(filepath.Separator) {
			title = name
		}
	}
	if _, logged := titleFallbacks.LoadOrStore(owner.Program, true); !logged && e.OnError != nil {
		e.OnError(fmt.Errorf("download operator: a program the applications directory does not name reads %q", title))
	}
	return title
}

// displayTitle is a title of 1 to 128 bytes with no control character, or "".
func displayTitle(title string) string {
	title = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return -1
		}
		return r
	}, strings.TrimSpace(title))
	for len(title) > 128 {
		_, size := utf8.DecodeLastRuneInString(title)
		title = title[:len(title)-size]
	}
	return title
}

// operationID accepts CancelOperation's ids: 1 to 128 bytes of lowercase
// ASCII letters, digits and '-'.
func operationID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for _, c := range []byte(id) {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// RaiseOperation raises every unfinished download in reach of id to
// interactive, for the person.
func (o downloadOperator) RaiseOperation(id string) (api.OperatorIntent, error) {
	answer := func(outcome api.OperatorIntentOutcome) (api.OperatorIntent, error) {
		return api.OperatorIntent{Outcome: outcome}, nil
	}
	if !operationID(id) {
		return answer(api.OperatorIntentOutcomeInvalid)
	}
	switch o.view.Decide("RaiseOperation") {
	case acceptanceprovider.KindUnavailable:
		return answer(api.OperatorIntentOutcomeUnavailable)
	case acceptanceprovider.KindForbidden:
		return answer(api.OperatorIntentOutcomeForbidden)
	}
	reached, held := o.view.Reach(id)
	if !held {
		return answer(api.OperatorIntentOutcomeUnknown)
	}
	if len(reached) == 0 {
		return answer(api.OperatorIntentOutcomeUnavailable)
	}
	var raise []*job.Record
	live := false
	for _, r := range reached {
		if r.State.Terminal() {
			continue
		}
		live = true
		if r.Intent != nil && r.Intent.Want == job.WantCancel {
			return answer(api.OperatorIntentOutcomeCancelRequested)
		}
		if r.Kind == download.Kind {
			raise = append(raise, r)
		}
	}
	switch {
	case !live:
		return answer(api.OperatorIntentOutcomeAlreadyTerminal)
	case len(raise) == 0:
		return answer(api.OperatorIntentOutcomeUnsupported)
	}
	for _, r := range raise {
		if o.e.Raises.IsRaised(r) {
			continue
		}
		if err := o.e.Raises.Raise(r.ID); err != nil {
			if errors.Is(err, download.ErrRaiseNotKept) {
				// The raise holds; only its survival across a restart
				// was lost.
				if o.e.OnError != nil {
					o.e.OnError(fmt.Errorf("download operator: raise %s: %w", r.ID, err))
				}
				continue
			}
			if o.e.OnError != nil {
				o.e.OnError(fmt.Errorf("download operator: raise %s: %w", r.ID, err))
			}
			return answer(api.OperatorIntentOutcomeUnavailable)
		}
	}
	return answer(api.OperatorIntentOutcomeRequested)
}
