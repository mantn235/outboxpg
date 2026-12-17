package outboxpg

import (
	"crypto/rand"
	"crypto/sha1" // #nosec G505 -- UUIDv5 is defined over SHA-1 (RFC 9562 §5.5); not used for security.
	"encoding/binary"
	"encoding/hex"
	"errors"
	"time"
)

// ID is a 16-byte RFC 9562 UUID. It has the same layout as uuid.UUID from
// github.com/google/uuid, so the two convert directly: uuid.UUID(id).
type ID [16]byte

// ErrInvalidID reports a string that is not a canonical hyphenated UUID.
var ErrInvalidID = errors.New("outboxpg: invalid id")

// NewID returns a random UUIDv7. Its first 48 bits are the Unix time in
// milliseconds, which keeps index inserts local. IDs are unique, not ordered:
// do not use them to order messages.
func NewID() ID {
	var id ID
	_, _ = rand.Read(id[:])              // crypto/rand.Read never returns an error since Go 1.24.
	ms := uint64(time.Now().UnixMilli()) // #nosec G115 -- Unix milliseconds are positive until year 292,278,994.
	var ts [8]byte
	binary.BigEndian.PutUint64(ts[:], ms)
	copy(id[0:6], ts[2:8])
	id[6] = id[6]&0x0f | 0x70
	id[8] = id[8]&0x3f | 0x80
	return id
}

// DeterministicID returns the UUIDv5 of name in namespace. Producers that may
// replay the same logical event, such as an import job, use it so that the
// replayed message keeps the identity consumers deduplicate on.
func DeterministicID(namespace ID, name string) ID {
	h := sha1.New() // #nosec G401 -- required by UUIDv5.
	h.Write(namespace[:])
	h.Write([]byte(name))
	var id ID
	copy(id[:], h.Sum(nil))
	id[6] = id[6]&0x0f | 0x50
	id[8] = id[8]&0x3f | 0x80
	return id
}

// ParseID parses the canonical 36-character form, case-insensitively.
func ParseID(s string) (ID, error) {
	var id ID
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return id, ErrInvalidID
	}
	j := 0
	for i := 0; i < 36; {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			i++
			continue
		}
		hi, ok1 := fromHex(s[i])
		lo, ok2 := fromHex(s[i+1])
		if !ok1 || !ok2 {
			return ID{}, ErrInvalidID
		}
		id[j] = hi<<4 | lo
		j++
		i += 2
	}
	return id, nil
}

func fromHex(c byte) (byte, bool) {
	switch {
	case c >= '0' && c <= '9':
		return c - '0', true
	case c >= 'a' && c <= 'f':
		return c - 'a' + 10, true
	case c >= 'A' && c <= 'F':
		return c - 'A' + 10, true
	}
	return 0, false
}

// String returns the canonical lowercase hyphenated form.
func (id ID) String() string {
	var b [36]byte
	hex.Encode(b[0:8], id[0:4])
	b[8] = '-'
	hex.Encode(b[9:13], id[4:6])
	b[13] = '-'
	hex.Encode(b[14:18], id[6:8])
	b[18] = '-'
	hex.Encode(b[19:23], id[8:10])
	b[23] = '-'
	hex.Encode(b[24:36], id[10:16])
	return string(b[:])
}

// IsZero reports whether id is all zeros.
func (id ID) IsZero() bool { return id == ID{} }

// MarshalText implements encoding.TextMarshaler.
func (id ID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (id *ID) UnmarshalText(b []byte) error {
	parsed, err := ParseID(string(b))
	if err != nil {
		return err
	}
	*id = parsed
	return nil
}
