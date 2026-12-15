package serve

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"

	download "github.com/openabstractions/abstraction-download/go"
	operators "github.com/openabstractions/abstraction-download/go/abstraction/download/operators"
	job "github.com/openabstractions/abstraction-job/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// reachEnded reads the download records an operator action on id reaches,
// after decide allowed method. It answers the outcome word to return when the
// action stops there: "" to go on.
func (o downloadOperator) reachEnded(id, method string) (downloads []*job.Record, stop string) {
	if !operationID(id) {
		return nil, "invalid"
	}
	switch o.view.Decide(method) {
	case acceptanceprovider.KindUnavailable:
		return nil, "unavailable"
	case acceptanceprovider.KindForbidden:
		return nil, "forbidden"
	}
	reached, held := o.view.Reach(id)
	if !held {
		return nil, "unknown"
	}
	if len(reached) == 0 {
		return nil, "unavailable"
	}
	for _, r := range reached {
		if r.Kind != download.Kind {
			continue
		}
		if !r.State.Terminal() {
			return nil, "unfinished"
		}
		downloads = append(downloads, r)
	}
	if len(downloads) == 0 {
		return nil, "unsupported"
	}
	return downloads, ""
}

// RestartOperation submits one successor per cancelled or failed download in
// the unit, in its owner's scope, each continuing from the bytes its
// predecessor kept.
func (o downloadOperator) RestartOperation(id string) (operators.RestartResult, error) {
	answer := func(outcome operators.RestartOutcome) (operators.RestartResult, error) {
		return operators.RestartResult{Outcome: outcome}, nil
	}
	ended, stop := o.reachEnded(id, "RestartOperation")
	if stop != "" {
		return answer(operators.RestartOutcome(stop))
	}
	store := o.view.Store()
	if slices.ContainsFunc(ended, func(r *job.Record) bool { return r.GroupID() != "" }) {
		return o.restartGroup(store, ended)
	}
	var result operators.RestartResult
	for _, r := range ended {
		if r.State != job.StateFailed && r.State != job.StateCancelled {
			continue
		}
		successor, _, err := successors(store, r.ID)
		if err != nil {
			return answer(operators.RestartOutcomeUnavailable)
		}
		if successor != "" {
			// A second press answers the successor already running.
			if result.Operation == "" {
				result.Operation = successor
			}
			continue
		}
		kept := download.KeptBytes(store, r)
		accepted, err := o.view.Successor(r.ID, map[string]json.RawMessage{download.RestartExtension: download.RestartedValue(r.ID)})
		if err != nil || accepted.Receipt == nil || (accepted.Outcome != api.AcceptanceOutcomeAccepted) {
			if o.e.OnError != nil {
				o.e.OnError(fmt.Errorf("download operator: restart %s: outcome %v: %w", r.ID, accepted.Outcome, err))
			}
			if result.Operation != "" {
				// The successors already accepted stand.
				break
			}
			if accepted.Outcome == api.AcceptanceOutcomeForbidden {
				return o.ownerRefused(r.ID), nil
			}
			return answer(operators.RestartOutcomeUnavailable)
		}
		if result.Operation == "" {
			result.Operation = accepted.Receipt.OperationID
		}
		result.KeptBytes += kept
	}
	if result.Operation == "" {
		return answer(operators.RestartOutcomeComplete)
	}
	result.Outcome = operators.RestartOutcomeRestarted
	o.activity(activityRestarted, o.unitLabel(ended), result.KeptBytes)
	return result, nil
}

// DeletePartial removes the bytes the unit's ended downloads keep in OA's
// work folder; the records stay.
func (o downloadOperator) DeletePartial(id string) (operators.DeletePartialResult, error) {
	answer := func(outcome operators.DeletePartialOutcome) (operators.DeletePartialResult, error) {
		return operators.DeletePartialResult{Outcome: outcome}, nil
	}
	ended, stop := o.reachEnded(id, "DeletePartial")
	if stop == "forbidden" {
		const reason = "Use the OpenAbstractions Panel for this."
		asker := ""
		if caller := o.view.Caller(); caller != nil {
			asker = caller.Program
		}
		slog.Info("download operator: Delete partial file refused: the caller lacks "+partialDeleteAction, "asker.private", asker, "reason", reason)
		return operators.DeletePartialResult{Outcome: operators.DeletePartialOutcomeForbidden, Reason: reason}, nil
	}
	if stop != "" {
		return answer(operators.DeletePartialOutcome(stop))
	}
	store := o.view.Store()
	if inUse(store, ended) {
		return answer(operators.DeletePartialOutcomeInUse)
	}
	var kept int64
	for _, r := range ended {
		kept += download.KeptBytes(store, r)
	}
	if kept == 0 {
		return answer(operators.DeletePartialOutcomeNothingKept)
	}
	if o.e.Confirm == nil {
		return o.deletePartial(ended, 0), nil
	}
	// The bytes cannot be brought back: the caller's route decides, and on
	// the person's yes the delete runs once.
	// A derived label reads "<host> · <file>"; the question names the file.
	label := o.unitLabel(ended)
	if _, file, ok := strings.Cut(label, LabelSeparator); ok && file != "" {
		label = file
	}
	if label == "" {
		label = "a model"
	}
	size := sizeWords(kept)
	done, err := o.e.Confirm(o.view.Context(), o.view.Peer(), o.view.Caller(), HeldAct{Key: "download.partial_delete\x00" + id + "\x00" + strconv.FormatInt(kept, 10),
		Words:  "delete the " + size + " kept from " + label + "'s download",
		Detail: "Deletes: " + size + " kept from " + label + "'s download",
		Action: partialDeleteAction, Resource: operatorResource},
		func(context.Context) any { return o.deletePartial(ended, kept) })
	if err != nil {
		return operators.DeletePartialResult{Outcome: operators.DeletePartialOutcomeForbidden, Reason: err.Error()}, nil
	}
	return done.(operators.DeletePartialResult), nil
}

// sizeWords is n bytes as the person reads them: GB with one decimal from
// 1 GB, whole MB below.
func sizeWords(n int64) string {
	if n >= 1e9 {
		return strconv.FormatFloat(float64(n)/1e9, 'f', 1, 64) + " GB"
	}
	return strconv.FormatInt(max(1, (n+5e5)/1e6), 10) + " MB"
}

// HeldAct is an act Confirm holds for the person: its key, a repeated
// identical act joining it; the words completing "Let <requester> ...?";
// the act in person words for the details; and the action and resource
// the runtime's log names.
type HeldAct struct {
	Key, Words, Detail, Action, Resource string
}

// The right Delete partial file needs and its resource.
const (
	partialDeleteAction = "abstraction.download/partial.delete"
	operatorResource    = "abstraction.download/operator@1"
)

// deletePartial deletes what ended keep and writes the Activity line. With
// shown above zero it deletes nothing when they keep more than the person
// was shown.
func (o downloadOperator) deletePartial(ended []*job.Record, shown int64) operators.DeletePartialResult {
	answer := func(outcome operators.DeletePartialOutcome) operators.DeletePartialResult {
		return operators.DeletePartialResult{Outcome: outcome}
	}
	store := o.view.Store()
	if inUse(store, ended) {
		return answer(operators.DeletePartialOutcomeInUse)
	}
	if shown > 0 {
		var now int64
		for _, r := range ended {
			now += download.KeptBytes(store, r)
		}
		if now > shown {
			return operators.DeletePartialResult{Outcome: operators.DeletePartialOutcomeInUse, Reason: "The download kept more since you were asked. Try again."}
		}
	}
	var freed int64
	for _, r := range ended {
		n, err := download.DeleteKept(store, r)
		if err != nil {
			if o.e.OnError != nil {
				o.e.OnError(fmt.Errorf("download operator: delete partial %s: %w", r.ID, err))
			}
			return answer(operators.DeletePartialOutcomeUnavailable)
		}
		freed += n
	}
	if freed == 0 {
		return answer(operators.DeletePartialOutcomeNothingKept)
	}
	o.activity(activityPartialDeleted, o.unitLabel(ended), freed)
	return operators.DeletePartialResult{Outcome: operators.DeletePartialOutcomeDeleted, Freed: freed}
}

// inUse reports that an unfinished download continues one of ended's bytes:
// a successor that has not moved them yet.
func inUse(store job.Store, ended []*job.Record) bool {
	all, err := store.List()
	if err != nil {
		return true
	}
	for _, r := range all {
		if r == nil || r.State.Terminal() {
			continue
		}
		from, ok := download.RestartedFrom(r)
		if !ok {
			continue
		}
		for _, e := range ended {
			if e.ID == from {
				return true
			}
		}
	}
	return false
}

var _ acceptanceprovider.PartialKeeper = HTTPExecution{}

// KeepsPartial keeps an ended download's bytes through collection passes.
func (HTTPExecution) KeepsPartial(rec *job.Record) bool { return download.KeepsPartial(rec) }

// successors names the download that continues predecessor and has not
// stopped (running, pending or delivered), "" when none does, and counts
// the ones that stopped.
func successors(store job.Store, predecessor string) (live string, stopped int, err error) {
	all, err := store.List()
	if err != nil {
		return "", 0, err
	}
	for _, r := range all {
		if r == nil {
			continue
		}
		if from, ok := download.RestartedFrom(r); !ok || from != predecessor {
			continue
		}
		if r.State == job.StateFailed || r.State == job.StateCancelled {
			stopped++
			continue
		}
		live = r.ID
	}
	return live, stopped, nil
}

// ownerRefused answers a Try again the owner's own rule refused: the app was
// removed, or its permission to download is off (DL-O5a). The person's click
// asks nothing.
func (o downloadOperator) ownerRefused(id string) operators.RestartResult {
	owner := o.view.Owner(id)
	title := o.e.appTitle(owner)
	if owner != nil && o.e.AppTitle != nil && (o.e.OwnRequest == nil || !o.e.OwnRequest(owner.Account, owner.Program)) {
		if _, known := o.e.AppTitle(owner.Program); !known {
			return operators.RestartResult{Outcome: operators.RestartOutcomeAppRemoved, Reason: title + " was removed. Its downloads can't start again."}
		}
	}
	return operators.RestartResult{Outcome: operators.RestartOutcomeNotPermitted, Reason: title + " isn't allowed to download files. Turn on Download files for " + title + " on the Apps page, then try again."}
}

// restartGroup starts a model of several files again as one new group: every
// member continues what it kept or takes what it delivered, and the model is
// usable when its last file arrives.
func (o downloadOperator) restartGroup(store job.Store, members []*job.Record) (operators.RestartResult, error) {
	answer := func(outcome operators.RestartOutcome) (operators.RestartResult, error) {
		return operators.RestartResult{Outcome: outcome}, nil
	}
	if !slices.ContainsFunc(members, func(r *job.Record) bool { return r.State == job.StateFailed || r.State == job.StateCancelled }) {
		return answer(operators.RestartOutcomeComplete)
	}
	slices.SortFunc(members, func(a, b *job.Record) int { return strings.Compare(a.ID, b.ID) })
	var (
		ids   []string
		extra []map[string]json.RawMessage
		kept  int64
	)
	for _, r := range members {
		ids = append(ids, r.ID)
		extra = append(extra, map[string]json.RawMessage{download.RestartExtension: download.RestartedValue(r.ID)})
		kept += download.KeptBytes(store, r)
	}
	accepted, err := o.view.SuccessorSet(ids, extra)
	if err != nil || accepted.Outcome != api.AcceptanceOutcomeAccepted || len(accepted.Receipts) == 0 {
		if o.e.OnError != nil {
			o.e.OnError(fmt.Errorf("download operator: restart group of %s: outcome %v: %w", ids[0], accepted.Outcome, err))
		}
		if accepted.Outcome == api.AcceptanceOutcomeForbidden {
			return o.ownerRefused(ids[0]), nil
		}
		return answer(operators.RestartOutcomeUnavailable)
	}
	head := accepted.Receipts[0].OperationID
	for _, r := range accepted.Receipts {
		head = min(head, r.OperationID)
	}
	o.activity(activityRestarted, o.unitLabel(members), kept)
	return operators.RestartResult{Outcome: operators.RestartOutcomeRestarted, Operation: head, KeptBytes: kept}, nil
}

// activity writes the runtime log record the person's Activity page words:
// who restarted or deleted what a download kept, with its label and bytes.
// The program and label are private values the person's own log viewer reads.
func (o downloadOperator) activity(event, label string, amount int64) {
	asker := ""
	if caller := o.view.Caller(); caller != nil {
		asker = caller.Program
	}
	slog.Info(activityMessages[event], "oa_event", event, "asker.private", asker, "label.private", label, "amount.private", strconv.FormatInt(amount, 10))
}

// The oa_event values of a person's Try again and Delete partial file.
const (
	activityRestarted      = "download.restarted"
	activityPartialDeleted = "download.partial_deleted"
)

var activityMessages = map[string]string{
	activityRestarted:      "Stopped download started again",
	activityPartialDeleted: "Kept download bytes deleted",
}

// unitLabel is the label of the unit's first labelled download.
func (o downloadOperator) unitLabel(records []*job.Record) string {
	for _, r := range records {
		if r == nil {
			continue
		}
		if label := o.view.Label(r.ID); label != "" {
			return label
		}
	}
	return ""
}
