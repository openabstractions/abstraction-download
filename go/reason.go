package download

import (
	"strconv"
	"strings"
	"time"
)

// WaitPaused is the job service's word for a live job with pause intent
// (abstraction-job JOB-A21).
const WaitPaused = "intent:paused"

// WaitDelivery is a download whose every byte is in while it is checked and
// placed. WaitDiskSpace is a finished transfer held until its disk has room.
const (
	WaitDelivery  = "delivery"
	WaitDiskSpace = "disk:space"
)

// reasons are the plain words for the waiting words that carry no argument
// (DL-O4).
var reasons = map[string]string{
	WaitPaused:                "Paused",
	WaitInteractive:           "Waiting for a more urgent download",
	WaitDisk:                  "Waiting for disk space",
	WaitShared:                "Getting the same file from another download",
	WaitHostLimit:             "Waiting for a free connection to the server",
	WaitingNetworkMetered:     "Waiting for an unmetered network",
	WaitingNetworkUnavailable: "Waiting for a network",
	"dependency":              "Waiting for another job",
	"group:staged":            "Waiting for the other files",
	WaitDelivery:              "Checking",
	WaitDiskSpace:             "Waiting for space",
}

// WaitingReason is the plain words for a waiting word at now, at most 64 bytes
// (DL-O4). A time reads as the seconds left, rounded up, and as whole
// minutes from 120 s. Any word it does not know reads "Waiting".
func WaitingReason(word string, now time.Time) string {
	if word == "" {
		return ""
	}
	if text, ok := reasons[word]; ok {
		return text
	}
	if n, ok := strings.CutPrefix(word, WaitAhead+":"); ok {
		switch count, err := strconv.ParseUint(n, 10, 32); {
		case err != nil || count == 0:
		case count == 1:
			return "1 download ahead"
		default:
			return strconv.FormatUint(count, 10) + " downloads ahead"
		}
		return "Waiting"
	}
	if at, ok := timeArgument(word, WaitServer); ok {
		return "Server asked to wait " + waitLeft(at, now)
	}
	if at, ok := timeArgument(word, WaitRetry); ok {
		return "Trying again in " + waitLeft(at, now)
	}
	return "Waiting"
}

// timeArgument reads the Unix seconds a word of family names.
func timeArgument(word, family string) (time.Time, bool) {
	n, ok := strings.CutPrefix(word, family+":")
	if !ok {
		return time.Time{}, false
	}
	seconds, err := strconv.ParseInt(n, 10, 64)
	if err != nil || seconds < 0 {
		return time.Time{}, false
	}
	return time.Unix(seconds, 0), true
}

// waitLeft is the time from now to at: seconds rounded up, at least one, and
// whole minutes, rounded up, from 120 s.
func waitLeft(at, now time.Time) string {
	seconds := max(1, int64((at.Sub(now)+time.Second-1)/time.Second))
	if seconds < 120 {
		return strconv.FormatInt(seconds, 10) + " s"
	}
	return strconv.FormatInt((seconds+59)/60, 10) + " min"
}

// CoarseWaiting is the word an app's own observation reports: pool:ahead
// without its count, which moves with every other app's downloads; the
// count is the person's, under DL-O2 (DL-R60).
func CoarseWaiting(word string) string {
	if strings.HasPrefix(word, WaitAhead+":") {
		return WaitAhead
	}
	return word
}

// EgressRule names the egress rule, from abstraction.download/operator@1's
// refusal_rules, that refused a download whose recorded error is text, or ""
// for any other failure (DL-G1 to DL-G6, DL-G8).
func EgressRule(text string) string {
	switch {
	case strings.Contains(text, "download: credential:insecure_transport:"):
		return "credential"
	case strings.Contains(text, reasonScheme), strings.Contains(text, reasonPlainHTTP):
		return "scheme"
	case strings.Contains(text, reasonDowngrade):
		return "redirect"
	case strings.Contains(text, reasonLocal):
		return "local_network"
	case strings.Contains(text, reasonLoopback), strings.Contains(text, reasonLinkLocal), strings.Contains(text, reasonUnspecified),
		strings.Contains(text, reasonMulticast), strings.Contains(text, reasonBroadcast):
		return "address"
	case strings.Contains(text, ErrUnreachable.Error()):
		// A host this machine will not reach for a reason other than an
		// address rule: the person's refused-host list [DL-G6, DL-E8].
		return "refused_host"
	}
	return ""
}
