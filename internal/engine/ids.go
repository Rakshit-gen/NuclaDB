package engine

import (
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
)

// Ids are uint64s inside the engine. An API id that is a decimal uint64
// ("42") is that number, as it always was. Any other string (a UUID, a
// path, "doc-7#3") maps to a 64-bit FNV-1a hash with the top bit set, so
// it can't land on a small numeric id, and the string itself is kept in
// the vector's metadata under IDKey. Writes refuse to replace a vector
// whose stored string differs (a hash collision), and reads and deletes
// treat such a vector as absent, so a collision is an error, never a
// silent overwrite. With a million string ids in one tenant the chance of
// any collision is about 5 in 100 million.
const IDKey = typedMark + "id"

// MaxIDLength bounds a string id.
const MaxIDLength = 512

// ErrIDCollision is returned when a string id hashes to the slot of a
// different stored id.
var ErrIDCollision = errors.New("engine: id collides with a different stored id")

// ParseID maps an API id to its internal number. owner is what IDKey
// must hold for the id: "" for a numeric id, the id itself otherwise.
func ParseID(s string) (id uint64, owner string, err error) {
	if n, err := strconv.ParseUint(s, 10, 64); err == nil {
		return n, "", nil
	}
	if s == "" || len(s) > MaxIDLength {
		return 0, "", fmt.Errorf("id must be 1 to %d bytes", MaxIDLength)
	}
	h := fnv.New64a()
	h.Write([]byte(s))
	return h.Sum64() | 1<<63, s, nil
}

// ExternalID is the API id for a stored vector, and its metadata without
// the reserved keys (IDKey, TextKey, SparseKey). md is not modified.
func ExternalID(id uint64, md map[string]string) (string, map[string]string) {
	ext := strconv.FormatUint(id, 10)
	if owner, ok := md[IDKey]; ok {
		ext = owner
	}
	reserved := false
	for k := range md {
		if strings.HasPrefix(k, typedMark) {
			reserved = true
			break
		}
	}
	if !reserved {
		return ext, md
	}
	out := make(map[string]string, len(md))
	for k, v := range md {
		if !strings.HasPrefix(k, typedMark) {
			out[k] = v
		}
	}
	return ext, out
}

// withKey is md plus k=v, as a new map; "" for v leaves md as it is.
func withKey(md map[string]string, k, v string) map[string]string {
	if v == "" {
		return md
	}
	out := make(map[string]string, len(md)+1)
	for key, val := range md {
		out[key] = val
	}
	out[k] = v
	return out
}

// WithText is md plus a vector's text and encoded sparse vector, for a
// write. Either may be empty. md is not modified.
func WithText(md map[string]string, text, sparse string) map[string]string {
	return withKey(withKey(md, TextKey, text), SparseKey, sparse)
}

// WithOwner is md plus IDKey for a string id, for a write. md is not
// modified.
func WithOwner(md map[string]string, owner string) map[string]string {
	if owner == "" {
		return md
	}
	out := make(map[string]string, len(md)+1)
	for k, v := range md {
		out[k] = v
	}
	out[IDKey] = owner
	return out
}

// checkOwner refuses a write to id when a stored vector there belongs to
// a different API id.
//
// Known limit: checked before the write is queued, not atomically with
// it, so two different ids that collide and are written at the same
// moment can still replace one another. Both halves are needed at once:
// a collision and a race on it.
func (e *Engine) checkOwner(id uint64, md map[string]string) error {
	if _, ok := e.graph.Load().Get(id); !ok {
		return nil
	}
	e.metaMu.RLock()
	have := e.metadata[id][IDKey]
	e.metaMu.RUnlock()
	if want := md[IDKey]; have != want {
		return fmt.Errorf("%w: %q and %q", ErrIDCollision, displayID(id, want), displayID(id, have))
	}
	return nil
}

func displayID(id uint64, owner string) string {
	if owner == "" {
		return strconv.FormatUint(id, 10)
	}
	return owner
}
