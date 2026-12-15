package download

import (
	"crypto/sha256"
	"encoding"
	"encoding/binary"
	"hash"
	"os"
	"sync"
	"time"
)

// hashStatesKept bounds how many stopped streams' hash states one process
// keeps. Each is about two hundred bytes.
const hashStatesKept = 256

// hashState is the rolling SHA-256 of a single stream this process stopped,
// over exactly the proven prefix it checkpointed, with what identified the
// partial file when the stream closed it.
type hashState struct {
	state      []byte
	prefix     int64
	size       int64
	modified   time.Time
	validators Validators
	kept       time.Time
}

// hashStates keeps hash states by job id. The zero value is ready to use.
type hashStates struct {
	mu   sync.Mutex
	byID map[string]hashState

	verified map[string]verifiedFile
}

// keep records h, which has consumed exactly prefix bytes of partial, after
// the stream synced and closed partial. A state whose byte count differs from
// prefix, or a file that cannot be read, keeps nothing.
func (s *hashStates) keep(id, partial string, h hash.Hash, prefix int64, validators Validators) {
	if prefix <= 0 {
		s.forget(id)
		return
	}
	m, ok := h.(encoding.BinaryMarshaler)
	if !ok {
		return
	}
	state, err := m.MarshalBinary()
	if err != nil || hashedBytes(state) != prefix {
		s.forget(id)
		return
	}
	st, err := os.Stat(partial)
	if err != nil || st.Size() != prefix {
		s.forget(id)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.byID == nil {
		s.byID = map[string]hashState{}
	}
	if _, ok := s.byID[id]; !ok && len(s.byID) >= hashStatesKept {
		oldest := ""
		for k, v := range s.byID {
			if oldest == "" || v.kept.Before(s.byID[oldest].kept) {
				oldest = k
			}
		}
		delete(s.byID, oldest)
	}
	s.byID[id] = hashState{state: state, prefix: prefix, size: st.Size(), modified: st.ModTime(), validators: validators, kept: time.Now()}
}

// take returns, and forgets, a hash over the first prefix bytes of partial
// when this process kept one for exactly that prefix, under the same
// validators, and partial is still the file it closed: the same size and the
// same modification time. Anything else returns nil, and the caller reads
// the prefix again.
func (s *hashStates) take(id, partial string, prefix int64, validators Validators) hash.Hash {
	s.mu.Lock()
	kept, ok := s.byID[id]
	delete(s.byID, id)
	s.mu.Unlock()
	if !ok || prefix <= 0 || kept.prefix != prefix || kept.validators != validators {
		return nil
	}
	st, err := os.Stat(partial)
	if err != nil || st.Size() != kept.size || !st.ModTime().Equal(kept.modified) {
		return nil
	}
	h := sha256.New()
	if u, ok := h.(encoding.BinaryUnmarshaler); !ok || u.UnmarshalBinary(kept.state) != nil {
		return nil
	}
	return h
}

func (s *hashStates) forget(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.byID, id)
}

// hashedBytes reads the message length from crypto/sha256's marshalled
// state, whose last eight bytes are the bytes hashed so far, big-endian. A
// state of another shape reads -1.
func hashedBytes(state []byte) int64 {
	const magic = "sha\x03"
	if len(state) < len(magic)+8 || string(state[:len(magic)]) != magic {
		return -1
	}
	return int64(binary.BigEndian.Uint64(state[len(state)-8:]))
}

// verifiedFile is a partial whose whole-file digest this process computed,
// with what identified the file then.
type verifiedFile struct {
	partial  string
	digest   string
	size     int64
	modified time.Time
}

// keepDigest records that partial, as it is on disk now, hashes to digest.
func (s *hashStates) keepDigest(id, partial, digest string) {
	st, err := os.Stat(partial)
	if err != nil || digest == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.verified == nil {
		s.verified = map[string]verifiedFile{}
	}
	if _, ok := s.verified[id]; !ok && len(s.verified) >= hashStatesKept {
		for k := range s.verified {
			delete(s.verified, k)
			break
		}
	}
	s.verified[id] = verifiedFile{partial: partial, digest: digest, size: st.Size(), modified: st.ModTime()}
}

// digestOf returns the digest keepDigest recorded for partial when the file
// still has size bytes and the same size and modification time, and "" otherwise.
func (s *hashStates) digestOf(id, partial string, size int64) string {
	s.mu.Lock()
	kept, ok := s.verified[id]
	s.mu.Unlock()
	if !ok || kept.partial != partial || kept.size != size {
		return ""
	}
	st, err := os.Stat(partial)
	if err != nil || st.Size() != kept.size || !st.ModTime().Equal(kept.modified) {
		return ""
	}
	return kept.digest
}
