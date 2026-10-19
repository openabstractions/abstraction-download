package download

import (
	"strconv"
	"testing"
	"time"
)

// Each waiting word reads as the table's phrase, a word it does not know
// reads "Waiting", and a time counts down in seconds, then in minutes from
// 120 s (DL-O4).
func TestReasonWordsArePlain(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	at := func(d time.Duration) string { return strconv.FormatInt(now.Add(d).Unix(), 10) }
	for word, want := range map[string]string{
		"intent:paused":                       "Paused",
		"pool:ahead:1":                        "1 download ahead",
		"pool:ahead:3":                        "3 downloads ahead",
		"pool:ahead":                          "Waiting",
		"pool:interactive":                    "Waiting for a more urgent download",
		"pool:disk":                           "Waiting for disk space",
		"pool:shared":                         "Getting the same file from another download",
		"server:limit":                        "Waiting for a free connection to the server",
		"server:wait:" + at(40*time.Second):   "Server asked to wait 40 s",
		"server:wait:" + at(-time.Second):     "Server asked to wait 1 s",
		"server:wait:" + at(150*time.Second):  "Server asked to wait 3 min",
		"backoff:retry:" + at(20*time.Second): "Trying again in 20 s",
		"network:metered":                     "Waiting for an unmetered network",
		"network:unavailable":                 "Waiting for a network",
		"dependency":                          "Waiting for another job",
		"group:staged":                        "Waiting for the other files",
		"card:held_by:other":                  "Waiting",
		"server:wait:soon":                    "Waiting",
		"":                                    "",
	} {
		got := WaitingReason(word, now)
		if got != want || len(got) > 64 {
			t.Errorf("WaitingReason(%q) = %q, want %q", word, got, want)
		}
	}
	// The time counts down as it is read.
	word := "server:wait:" + at(40*time.Second)
	if got := WaitingReason(word, now.Add(30*time.Second)); got != "Server asked to wait 10 s" {
		t.Fatalf("ten seconds before the time: %q", got)
	}
}

// An app's snapshot reads pool:ahead with no count; other words pass.
func TestCoarseWaitingDropsTheCount(t *testing.T) {
	for word, want := range map[string]string{"pool:ahead:7": "pool:ahead", "pool:shared": "pool:shared", "server:wait:12": "server:wait:12", "": ""} {
		if got := CoarseWaiting(word); got != want {
			t.Errorf("CoarseWaiting(%q) = %q, want %q", word, got, want)
		}
	}
}

// A recorded error names its egress rule (DL-G1 to DL-G6).
func TestEgressRuleNamesTheRule(t *testing.T) {
	for text, want := range map[string]string{
		"download: this machine will not reach 10.0.0.1: " + reasonLocal:        "local_network",
		"download: this machine will not reach h: " + reasonLoopback:            "address",
		"download: this machine will not reach h: " + reasonScheme:              "scheme",
		"download: this machine will not reach h: " + reasonDowngrade:           "redirect",
		"download: this machine will not reach h: the person refused this host": "refused_host",
		"x: download: credential:insecure_transport:hf":                         "credential",
		"download: 503 from origin":                                             "",
	} {
		if got := EgressRule(text); got != want {
			t.Errorf("EgressRule(%q) = %q, want %q", text, got, want)
		}
	}
}
