package download

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"

	identity "github.com/openabstractions/abstraction-identity"
)

// AccountKeyName is the file in the runtime's state folder that holds its
// account's archive key [DL-R54].
const AccountKeyName = "download-account.key"

// accountKeyBytes is the size of an account's archive key.
const accountKeyBytes = 32

// accountKeyLog writes the runtime's one line about a new key; tests replace it.
var accountKeyLog = func(format string, args ...any) { log.Printf(format, args...) }

// localAccountKey is the runtime's own account and the file its key lives in.
type localAccountKey struct {
	mu      sync.Mutex
	path    string
	kind    string
	account string
	key     []byte
}

var ownAccountKey localAccountKey

// UseAccountKey names the file that keeps the archive key of the runtime's
// own account, kind and account as the job provider authenticates them. The
// key tags the credential bounds the download archive keeps, so only this
// account on this machine meets them [DL-R54]. A missing file, or one that
// cannot be read or does not hold one key, is replaced by a new random key
// with one log line; bounds tagged under the lost key are then met by no
// job. An empty path turns the key off: credentialed bytes in the archive
// are then reused by no job.
func UseAccountKey(path, kind, account string) {
	ownAccountKey.mu.Lock()
	defer ownAccountKey.mu.Unlock()
	ownAccountKey.path, ownAccountKey.kind, ownAccountKey.account, ownAccountKey.key = "", "", "", nil
	if path == "" || account == "" {
		return
	}
	ownAccountKey.path, ownAccountKey.kind, ownAccountKey.account = filepath.Clean(path), kind, account
}

// LocalAccountKey is the archive key of owner's account when owner is the
// runtime's own account (UseAccountKey), and false for every other account.
// The key never leaves the runtime's state folder and this process.
func LocalAccountKey(owner identity.Subject) ([]byte, bool) {
	k := &ownAccountKey
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.path == "" || owner.Account == "" || owner.Account != k.account || owner.AccountKind != k.kind {
		return nil, false
	}
	if k.key == nil {
		key, err := loadAccountKey(k.path)
		if err != nil {
			return nil, false
		}
		k.key = key
	}
	return k.key, true
}

var errAccountKeyShape = errors.New("download: the account key file does not hold one key")

// loadAccountKey reads the key at path. A missing file gets a new key, and
// when another process made one first, that one is read and used. A file that
// holds no key gets a new key and one log line. Any other read error returns
// the error, and the next call reads again.
func loadAccountKey(path string) ([]byte, error) {
	key, err := readAccountKey(path)
	if err == nil {
		return key, nil
	}
	if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, errAccountKeyShape) {
		return nil, err
	}
	key = make([]byte, accountKeyBytes)
	if _, rerr := rand.Read(key); rerr != nil {
		return nil, rerr
	}
	if errors.Is(err, os.ErrNotExist) {
		placed, werr := writeAccountKey(path, key, false)
		if werr != nil {
			return nil, werr
		}
		if !placed {
			// Another process made the key first.
			return readAccountKey(path)
		}
		accountKeyLog("download: made a new account key for the download archive")
		return key, nil
	}
	if _, werr := writeAccountKey(path, key, true); werr != nil {
		return nil, werr
	}
	accountKeyLog("download: the download archive's account key could not be read, so a new one was made; files this account kept there with a credential are fetched from their sources again")
	return key, nil
}

// readAccountKey reads one hex key from path.
func readAccountKey(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	key, derr := hex.DecodeString(strings.TrimSpace(string(raw)))
	if derr != nil || len(key) != accountKeyBytes {
		return nil, errAccountKeyShape
	}
	return key, nil
}

// writeAccountKey writes key to path through a temporary name readable by
// its owner alone. With replace false it places the key only where no file
// is, and reports false when one already was; with replace true it renames
// over what is there.
func writeAccountKey(path string, key []byte, replace bool) (bool, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return false, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return false, err
	}
	name := tmp.Name()
	defer os.Remove(name)
	//unchecked: CreateTemp already makes the file 0600; this narrows nothing on Windows
	_ = tmp.Chmod(0o600)
	if _, err := tmp.WriteString(hex.EncodeToString(key) + "\n"); err != nil {
		tmp.Close()
		return false, err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return false, err
	}
	if err := tmp.Close(); err != nil {
		return false, err
	}
	if !replace {
		// A link fails where a file already is, so two processes starting
		// together keep one key.
		err := os.Link(name, path)
		if err == nil {
			return true, nil
		}
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		// A volume without links takes the rename.
	}
	return true, os.Rename(name, path)
}
