// Package provenance is the bound a finished download's bytes carry: what a
// job must show before it takes them from the store, the download archive or
// a running transfer [DL-R54]. The download runner and the archive both read
// and write it, so it lives in a leaf package neither imports the other for.
package provenance

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"
)

// Bound kinds. An open source carries no bound, so open has no kind here.
const (
	// KindLocator is a source that named no credential and whose locator
	// has userinfo or a query, as a presigned URL does. An asker must name
	// the identical locator.
	KindLocator = "locator"
	// KindCredential is a source that named a credential. An asker must
	// name that credential at that host.
	KindCredential = "credential"
)

// Bound is one source's bound. Host is a host key, scheme://name[:port];
// LocatorSHA256 is the lowercase hex SHA-256 of the exact locator. Account,
// on a credential bound the archive keeps, is AccountTag of the entry's
// digest under the key of the account whose credential fetched the bytes:
// credential names belong to an account. A bound never holds a locator, an
// account name, a key or a secret.
type Bound struct {
	Kind          string `json:"kind"`
	Host          string `json:"host,omitempty"`
	Credential    string `json:"credential,omitempty"`
	LocatorSHA256 string `json:"locator_sha256,omitempty"`
	Account       string `json:"account,omitempty"`
}

// AccountTag names an account in one archive entry's bound without naming
// it: the lowercase hex HMAC-SHA-256, under the account's key, of
// "abstraction.download/account@2", one NUL and the entry's lowercase hex
// SHA-256. The tag differs for every entry, account and key, so a reader of
// the archive learns no account and links no two entries. An empty key or a
// digest that is no SHA-256 has no tag, and a credential bound without one
// is met by no job.
func AccountTag(key []byte, digest string) string {
	digest = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(digest), "sha256:"))
	if len(key) == 0 || !hexSHA256.MatchString(digest) {
		return ""
	}
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte("abstraction.download/account@2"))
	mac.Write([]byte{0})
	mac.Write([]byte(digest))
	return hex.EncodeToString(mac.Sum(nil))
}

// Limits on a list of bounds read from a record or a sidecar.
const (
	MaxBounds = 16
	MaxBytes  = 4096
)

var (
	credentialName = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	hexSHA256      = regexp.MustCompile(`^[0-9a-f]{64}$`)
	hostKey        = regexp.MustCompile(`^https?://[a-z0-9._\-\[\]:]{1,262}$`)
)

// ErrUnreadable is a list of bounds that is not exactly what this package
// writes. Whoever reads one reuses nothing under it.
var ErrUnreadable = errors.New("provenance: unreadable bounds")

// LocatorDigest is the SHA-256 a locator bound names.
func LocatorDigest(locator string) string {
	sum := sha256.Sum256([]byte(locator))
	return hex.EncodeToString(sum[:])
}

// Valid reports whether b is a bound this package writes.
func (b Bound) Valid() bool {
	switch b.Kind {
	case KindLocator:
		return b.Host == "" && b.Credential == "" && b.Account == "" && hexSHA256.MatchString(b.LocatorSHA256)
	case KindCredential:
		return b.LocatorSHA256 == "" && credentialName.MatchString(b.Credential) && hostKey.MatchString(b.Host) &&
			(b.Account == "" || hexSHA256.MatchString(b.Account))
	}
	return false
}

// Canonical is bounds without duplicates, in one order, so equal sets write
// equal bytes.
func Canonical(bounds []Bound) []Bound {
	out := slices.Clone(bounds)
	slices.SortFunc(out, func(a, b Bound) int {
		return strings.Compare(a.Kind+"\x00"+a.Host+"\x00"+a.Credential+"\x00"+a.LocatorSHA256+"\x00"+a.Account,
			b.Kind+"\x00"+b.Host+"\x00"+b.Credential+"\x00"+b.LocatorSHA256+"\x00"+b.Account)
	})
	return slices.Compact(out)
}

// Sidecar is the archive's sha256/<hex>.source document.
type Sidecar struct {
	Bounds []Bound `json:"bounds"`
}

// Marshal writes bounds as a sidecar. An empty list is open.
func Marshal(bounds []Bound) []byte {
	b := Canonical(bounds)
	if b == nil {
		b = []Bound{}
	}
	//unchecked: a struct of strings cannot fail to marshal
	raw, _ := json.Marshal(Sidecar{Bounds: b})
	return raw
}

// Parse reads a sidecar strictly: at most MaxBytes, no unknown member, at
// most MaxBounds bounds, each Valid. Anything else is ErrUnreadable.
func Parse(raw []byte) ([]Bound, error) {
	if len(raw) > MaxBytes {
		return nil, ErrUnreadable
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var doc Sidecar
	if err := dec.Decode(&doc); err != nil || doc.Bounds == nil || dec.More() {
		return nil, ErrUnreadable
	}
	if err := Check(doc.Bounds); err != nil {
		return nil, err
	}
	return Canonical(doc.Bounds), nil
}

// Check refuses a list longer than MaxBounds or holding a bound that is not
// Valid.
func Check(bounds []Bound) error {
	if len(bounds) > MaxBounds {
		return ErrUnreadable
	}
	for _, b := range bounds {
		if !b.Valid() {
			return ErrUnreadable
		}
	}
	return nil
}
