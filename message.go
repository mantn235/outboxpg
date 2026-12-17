package outboxpg

import (
	"fmt"
	"strings"
	"unicode/utf8"
	"uuid"
)

// Message is one event to publish. Build it as a struct literal; Enqueue
// validates it.
type Message struct {
	// ID identifies the message for consumer deduplication. Zero means
	// Enqueue assigns uuid.NewV7().
	ID uuid.UUID
	// Key scopes ordering, typically the aggregate id. Messages with the same
	// non-empty key are published in commit order. Empty means unordered.
	Key string
	// Type names the event, for example "order.created". Required.
	Type string
	// Headers are copied as strings and never logged.
	Headers map[string]string
	// Payload is opaque and required.
	Payload []byte
}

// Hard limits that the schema enforces regardless of configuration.
const (
	maxKeyBytes          = 255
	maxTypeBytes         = 128
	hardMaxPayloadBytes  = 16 << 20
	hardMaxKeysPerCall   = 10_000
	maxLastErrorBytes    = 2048
	defaultLockClassBits = 0x6f627067 // "obpg"
)

// Limits bound what one Enqueue call accepts. A zero field takes its default.
type Limits struct {
	MaxPayloadBytes    int // default 1 MiB, at most 16 MiB
	MaxHeaders         int // default 64
	MaxHeaderBytes     int // default 16 KiB, keys plus values
	MaxMessagesPerCall int // default 10,000
	MaxKeysPerCall     int // default 1,000, at most 10,000 (advisory lock budget)
	MaxBytesPerCall    int // default 64 MiB, payloads plus headers
}

// withDefaults fills zero fields with their defaults and rejects values outside
// the bounds that the schema and the advisory lock budget allow.
func (l Limits) withDefaults() (Limits, error) {
	def := func(v *int, d int) {
		if *v == 0 {
			*v = d
		}
	}
	def(&l.MaxPayloadBytes, 1<<20)
	def(&l.MaxHeaders, 64)
	def(&l.MaxHeaderBytes, 16<<10)
	def(&l.MaxMessagesPerCall, 10_000)
	def(&l.MaxKeysPerCall, 1_000)
	def(&l.MaxBytesPerCall, 64<<20)
	switch {
	case l.MaxPayloadBytes < 1 || l.MaxPayloadBytes > hardMaxPayloadBytes:
		return l, fmt.Errorf("%w: MaxPayloadBytes must be in 1..%d", ErrInvalidConfig, hardMaxPayloadBytes)
	case l.MaxKeysPerCall < 1 || l.MaxKeysPerCall > hardMaxKeysPerCall:
		return l, fmt.Errorf("%w: MaxKeysPerCall must be in 1..%d", ErrInvalidConfig, hardMaxKeysPerCall)
	case l.MaxHeaders < 0 || l.MaxHeaderBytes < 0 || l.MaxMessagesPerCall < 1 || l.MaxBytesPerCall < 1:
		return l, fmt.Errorf("%w: limits must be positive", ErrInvalidConfig)
	}
	return l, nil
}

// validText rejects invalid UTF-8 and NUL, which PostgreSQL text and jsonb
// cannot store.
func validText(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsRune(s, 0)
}

// invalid returns an ErrInvalidMessage error that names the index of the bad
// message in the Enqueue call.
func invalid(i int, format string, args ...any) error {
	return fmt.Errorf("%w: message %d: %s", ErrInvalidMessage, i, fmt.Sprintf(format, args...))
}

// validate checks every message before any SQL runs, so one bad message
// writes nothing.
func (l Limits) validate(msgs []Message) error {
	if len(msgs) > l.MaxMessagesPerCall {
		return fmt.Errorf("%w: %d messages exceed MaxMessagesPerCall %d", ErrInvalidMessage, len(msgs), l.MaxMessagesPerCall)
	}
	total := 0
	keys := make(map[string]struct{})
	for i := range msgs {
		m := &msgs[i]
		switch {
		case m.Type == "":
			return invalid(i, "Type is required")
		case len(m.Type) > maxTypeBytes:
			return invalid(i, "Type exceeds %d bytes", maxTypeBytes)
		case !validText(m.Type):
			return invalid(i, "Type must be valid UTF-8 without NUL")
		case len(m.Key) > maxKeyBytes:
			return invalid(i, "Key exceeds %d bytes", maxKeyBytes)
		case !validText(m.Key):
			return invalid(i, "Key must be valid UTF-8 without NUL")
		case len(m.Payload) == 0:
			return invalid(i, "Payload is required")
		case len(m.Payload) > l.MaxPayloadBytes:
			return invalid(i, "Payload of %d bytes exceeds MaxPayloadBytes %d", len(m.Payload), l.MaxPayloadBytes)
		case len(m.Headers) > l.MaxHeaders:
			return invalid(i, "%d headers exceed MaxHeaders %d", len(m.Headers), l.MaxHeaders)
		}
		hb := 0
		for k, v := range m.Headers {
			if k == "" || !validText(k) || !validText(v) {
				return invalid(i, "header names must be non-empty; names and values valid UTF-8 without NUL")
			}
			hb += len(k) + len(v)
		}
		if hb > l.MaxHeaderBytes {
			return invalid(i, "headers of %d bytes exceed MaxHeaderBytes %d", hb, l.MaxHeaderBytes)
		}
		total += len(m.Payload) + hb
		if m.Key != "" {
			keys[m.Key] = struct{}{}
		}
	}
	if total > l.MaxBytesPerCall {
		return fmt.Errorf("%w: %d bytes exceed MaxBytesPerCall %d", ErrInvalidMessage, total, l.MaxBytesPerCall)
	}
	if len(keys) > l.MaxKeysPerCall {
		return fmt.Errorf("%w: %d distinct keys exceed MaxKeysPerCall %d", ErrInvalidMessage, len(keys), l.MaxKeysPerCall)
	}
	return nil
}
