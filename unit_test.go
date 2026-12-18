package outboxpg

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
	"uuid"
)

func TestNewConfigValidation(t *testing.T) {
	for _, s := range []string{"Bad", "1abc", "a-b", "a b", strings.Repeat("a", 64), `x"; drop`} {
		if _, err := New(Config{Schema: s}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("schema %q: err = %v", s, err)
		}
	}
	for _, l := range []Limits{
		{MaxPayloadBytes: hardMaxPayloadBytes + 1},
		{MaxKeysPerCall: hardMaxKeysPerCall + 1},
		{MaxHeaders: -1},
		{MaxBytesPerCall: -1},
	} {
		if _, err := New(Config{Limits: l}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("limits %+v: err = %v", l, err)
		}
	}
	o, err := New(Config{})
	if err != nil || o.Schema() != DefaultSchema || o.lockClass != DefaultLockClass {
		t.Fatalf("defaults: %v %v", o, err)
	}
}

func TestValidateMessages(t *testing.T) {
	o, _ := New(Config{Limits: Limits{
		MaxPayloadBytes: 10, MaxHeaders: 1, MaxHeaderBytes: 8,
		MaxMessagesPerCall: 3, MaxKeysPerCall: 2, MaxBytesPerCall: 25,
	}})
	ok := Message{Type: "t", Payload: []byte("p")}
	with := func(f func(*Message)) Message { m := ok; f(&m); return m }
	cases := map[string][]Message{
		"no type":        {with(func(m *Message) { m.Type = "" })},
		"long type":      {with(func(m *Message) { m.Type = strings.Repeat("t", 129) })},
		"nul type":       {with(func(m *Message) { m.Type = "a\x00" })},
		"bad utf8 key":   {with(func(m *Message) { m.Key = "\xff" })},
		"long key":       {with(func(m *Message) { m.Key = strings.Repeat("k", 256) })},
		"no payload":     {with(func(m *Message) { m.Payload = nil })},
		"big payload":    {with(func(m *Message) { m.Payload = make([]byte, 11) })},
		"many headers":   {with(func(m *Message) { m.Headers = map[string]string{"a": "1", "b": "2"} })},
		"big headers":    {with(func(m *Message) { m.Headers = map[string]string{"a": "123456789"} })},
		"empty hdr name": {with(func(m *Message) { m.Headers = map[string]string{"": "1"} })},
		"nul hdr value":  {with(func(m *Message) { m.Headers = map[string]string{"a": "\x00"} })},
		"many messages":  {ok, ok, ok, ok},
		"many keys": {
			with(func(m *Message) { m.Key = "a" }), with(func(m *Message) { m.Key = "b" }),
			with(func(m *Message) { m.Key = "c" }),
		},
		"many bytes": {
			with(func(m *Message) { m.Payload = make([]byte, 10) }),
			with(func(m *Message) { m.Payload = make([]byte, 10) }), with(func(m *Message) { m.Payload = make([]byte, 10) }),
		},
	}
	for name, msgs := range cases {
		if _, err := o.enqueueArgs(msgs); !errors.Is(err, ErrInvalidMessage) {
			t.Errorf("%s: err = %v, want ErrInvalidMessage", name, err)
		}
	}
	if args, err := o.enqueueArgs(nil); args != nil || err != nil {
		t.Fatalf("empty call: %v %v", args, err)
	}
}

func TestEnqueueArgsLockOrderAndNoMutation(t *testing.T) {
	o, _ := New(Config{})
	msgs := []Message{
		{Key: "b", Type: "t", Payload: []byte("1")},
		{Key: "a", Type: "t", Payload: []byte("2"), Headers: map[string]string{"h": "v"}},
		{Key: "b", Type: "t", Payload: []byte("3")},
		{Type: "t", Payload: []byte("4")},
	}
	args, err := o.enqueueArgs(msgs)
	if err != nil {
		t.Fatal(err)
	}
	locks := args[1].([]int32)
	if len(locks) != 2 {
		t.Fatalf("locks = %v, want 2 distinct", locks)
	}
	if locks[0] >= locks[1] {
		t.Fatalf("locks not ascending: %v", locks)
	}
	for _, m := range msgs {
		if m.ID != (uuid.UUID{}) {
			t.Fatal("enqueueArgs mutated the caller's messages")
		}
	}
	if h := args[5].([]string); h[0] != "{}" || h[1] != `{"h":"v"}` {
		t.Fatalf("headers = %v", h)
	}
}

// dueRow returns a due row of key at seq.
func dueRow(seq int64, key string) row {
	return row{seq: seq, msg: Message{Key: key}, due: true}
}

func TestPlan(t *testing.T) {
	notDue := func(seq int64, key string) row { r := dueRow(seq, key); r.due = false; return r }
	rows := []row{
		dueRow(1, "a"), dueRow(2, ""), notDue(3, "b"), dueRow(4, "a"),
		dueRow(5, "b"), notDue(6, ""), dueRow(7, ""), notDue(8, "a"), dueRow(9, "a"), dueRow(10, "c"),
	}
	got := plan(rows)
	var desc []string
	for _, c := range got {
		var s []string
		for _, r := range c.rows {
			s = append(s, string(rune('0'+r.seq%10)))
		}
		desc = append(desc, c.key+":"+strings.Join(s, ","))
	}
	want := "a:1,4 :2 :7 c:0"
	if g := strings.Join(desc, " "); g != want {
		t.Fatalf("plan = %q, want %q", g, want)
	}
}

func TestClassify(t *testing.T) {
	base := errors.New("x")
	cases := []struct {
		err   error
		class FailureClass
	}{
		{base, FailureTransient},
		{Permanent(base), FailurePermanent},
		{Unavailable(base), FailureUnavailable},
		{RetryAfter(base, time.Second), FailureRetryAfter},
		{errors.Join(errors.New("y"), Permanent(base)), FailurePermanent},
	}
	for _, c := range cases {
		if got, _ := classify(c.err); got != c.class {
			t.Errorf("classify(%v) = %d, want %d", c.err, got, c.class)
		}
	}
	for _, c := range cases {
		if got := ClassOf(c.err); got != c.class {
			t.Errorf("ClassOf(%v) = %v, want %v", c.err, got, c.class)
		}
	}
	if got := ClassOf(nil); got != 0 {
		t.Errorf("ClassOf(nil) = %v, want 0", got)
	}
	if _, d := classify(RetryAfter(base, 2*time.Second)); d != 2*time.Second {
		t.Fatalf("RetryAfter delay = %v", d)
	}
	if _, d := classify(RetryAfter(base, -time.Second)); d != 0 {
		t.Fatalf("negative RetryAfter delay = %v, want 0", d)
	}
	if Permanent(nil) != nil || Unavailable(nil) != nil || RetryAfter(nil, time.Second) != nil {
		t.Fatal("nil must stay nil")
	}
	if !errors.Is(Permanent(base), base) {
		t.Fatal("classified errors must unwrap")
	}
}

func TestTruncateText(t *testing.T) {
	if got := truncateText("a\x00b\xffc", 100); got != "ab�c" {
		t.Fatalf("got %q", got)
	}
	const twoByteRune = "é"
	s := strings.Repeat(twoByteRune, 10)
	got := truncateText(s, 5)
	if got != "éé" || !utf8.ValidString(got) {
		t.Fatalf("got %q", got)
	}
}

func FuzzTruncateText(f *testing.F) {
	f.Add("hello", 3)
	f.Add("\xff\x00é", 2)
	f.Fuzz(func(t *testing.T, s string, n int) {
		if n < 0 || n > 4096 {
			return
		}
		got := truncateText(s, n)
		if len(got) > n || !validText(got) {
			t.Fatalf("truncateText(%q, %d) = %q", s, n, got)
		}
	})
}

func TestDefaultBackoff(t *testing.T) {
	for attempt := range 100 {
		d := defaultBackoff(attempt)
		if d < 50*time.Millisecond || d > 30*time.Second {
			t.Fatalf("attempt %d: %v out of range", attempt, d)
		}
	}
	if d := defaultBackoff(1); d > 100*time.Millisecond {
		t.Fatalf("first backoff %v > 100ms", d)
	}
}

func TestRelayConfigValidation(t *testing.T) {
	bad := []RelayConfig{
		{LeaseTTL: time.Second, LeaseRenew: 600 * time.Millisecond},
		{PollInterval: time.Second, IdleInterval: time.Millisecond},
		{ReadWindow: -1},
		{MaxAttempts: -1},
		{Holder: "a\x00"},
		{Holder: strings.Repeat("h", 256)},
	}
	for _, c := range bad {
		if _, err := c.withDefaults(); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%+v: err = %v", c, err)
		}
	}
	c, err := RelayConfig{}.withDefaults()
	if err != nil || c.Holder == "" || c.LeaseRenew*2 >= c.LeaseTTL {
		t.Fatalf("defaults: %+v %v", c, err)
	}
}

// breakerStep is one call of updateBreaker and the state it must leave.
type breakerStep struct {
	name       string
	probe      bool
	out        *outcome
	wantOutage bool
	wantOpen   bool
	wantDelay  time.Duration
}

// TestBreaker walks one breaker through its states. The steps share the
// breaker, so they run in order.
func TestBreaker(t *testing.T) {
	var events []EventKind
	r := &Relay{cfg: RelayConfig{Observer: ObserverFunc(func(_ context.Context, e Event) { events = append(events, e.Kind) })}}
	fail := func(key string, c FailureClass) failure {
		return failure{r: row{msg: Message{Key: key, ID: uuid.NewV7()}}, class: c}
	}
	transient := func(keys ...string) []failure {
		var fs []failure
		for _, k := range keys {
			fs = append(fs, fail(k, FailureTransient))
		}
		return fs
	}
	unavailable := func() []failure { return []failure{fail("a", FailureUnavailable)} }
	steps := []breakerStep{
		{"two failing keys without an ack are bad messages", false, &outcome{failures: transient("a", "b")}, false, false, 0},
		{"three failing keys with an ack mean the destination works", false, &outcome{acked: []int64{1}, failures: transient("a", "b", "c")}, false, false, 0},
		{"three unkeyed failures without an ack are an outage", false, &outcome{failures: transient("", "", "")}, true, true, breakerMinDelay},
		{"a failed probe keeps it open and doubles the delay", true, &outcome{failures: transient("a")}, true, true, 2 * breakerMinDelay},
	}
	for d := 4 * breakerMinDelay; ; d *= 2 {
		capped := min(d, breakerMaxDelay)
		steps = append(steps, breakerStep{"a failed probe doubles the delay up to the cap", true, &outcome{failures: unavailable()}, true, true, capped})
		if capped == breakerMaxDelay {
			break
		}
	}
	steps = append(steps,
		breakerStep{"the delay stays at the cap", true, &outcome{failures: unavailable()}, true, true, breakerMaxDelay},
		breakerStep{"a successful probe closes it", true, &outcome{acked: []int64{1}}, false, false, 0},
		breakerStep{"Unavailable opens it at once, even with an ack", false, &outcome{acked: []int64{1}, failures: unavailable()}, true, true, breakerMinDelay},
	)
	b := &breaker{}
	for i, st := range steps {
		t.Run(fmt.Sprintf("%02d %s", i, st.name), func(t *testing.T) {
			outage := r.updateBreaker(context.Background(), b, st.probe, st.out)
			if outage != st.wantOutage || b.open != st.wantOpen || b.delay != st.wantDelay {
				t.Fatalf("outage %v, breaker %+v; want outage %v, open %v, delay %v", outage, b, st.wantOutage, st.wantOpen, st.wantDelay)
			}
		})
	}
	want := []EventKind{EventBreakerOpened, EventBreakerClosed, EventBreakerOpened}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestEventKindString(t *testing.T) {
	seen := map[string]bool{}
	for k := EventPublished; k <= EventError; k++ {
		s := k.String()
		if s == "unknown" || seen[s] {
			t.Fatalf("kind %d: %q", k, s)
		}
		seen[s] = true
	}
	if EventKind(0).String() != "unknown" {
		t.Fatal("zero kind")
	}
}

func TestRelayHooksRecoverPanics(t *testing.T) {
	r := &Relay{cfg: RelayConfig{
		Backoff:   func(int) time.Duration { panic("boom") },
		ErrorText: func(error) string { panic("boom") },
		Observer:  ObserverFunc(func(context.Context, Event) { panic("boom") }),
	}}
	if d := r.backoff(1); d <= 0 {
		t.Fatalf("backoff = %v", d)
	}
	if s := r.errorText(errors.New("x")); s == "" {
		t.Fatal("errorText empty")
	}
	r.emit(context.Background(), Event{Kind: EventPass})
	if err := safePublish(context.Background(), PublisherFunc(func(context.Context, Delivery) error { panic("boom") }), Delivery{}); err == nil {
		t.Fatal("panic must become an error")
	}
}

// TestCompatible checks the decision table of docs/DESIGN.md §9.1 for a
// build that knows version 2.
func TestCompatible(t *testing.T) {
	cases := []struct {
		st   schemaState
		want error
	}{
		{schemaState{0, 0}, ErrNotMigrated},
		{schemaState{1, 1}, ErrNotMigrated},
		{schemaState{2, 1}, nil},
		{schemaState{2, 2}, nil},
		{schemaState{3, 2}, nil},
		{schemaState{3, 1}, nil},
		{schemaState{3, 3}, ErrSchemaVersion},
	}
	for _, c := range cases {
		err := compatible(c.st, 2)
		if (c.want == nil) != (err == nil) || (c.want != nil && !errors.Is(err, c.want)) {
			t.Errorf("compatible(%+v, 2) = %v, want %v", c.st, err, c.want)
		}
	}
}

func TestFailureClassString(t *testing.T) {
	want := map[FailureClass]string{
		0:                  "unknown",
		FailureTransient:   "transient",
		FailurePermanent:   "permanent",
		FailureRetryAfter:  "retry_after",
		FailureUnavailable: "unavailable",
		FailureAborted:     "aborted",
		FailureAborted + 1: "unknown",
	}
	for c, w := range want {
		if g := c.String(); g != w {
			t.Errorf("FailureClass(%d).String() = %q, want %q", uint8(c), g, w)
		}
	}
}

// releasedMigrations pins the SQL of every released schema version. A
// released migration must never change (CONTRIBUTING.md): databases that ran
// it would differ from new ones, which TestInstallPathsMatch cannot see when
// the catalog happens to come out the same, as with a changed function body
// comment or a reordered statement. Add the hash of a new version when it is
// released; never edit an existing one. The values were the same at every
// tag from the version's first release to v0.3.0 (checked on 2026-12-18).
var releasedMigrations = map[int]struct {
	minReader int
	sha256    string
}{
	1: {1, "dd8545a4fc7e1a75d38f9302b358ec4a2c74cc5723f82313d5b0e50e202970be"}, // v0.1.0
	2: {1, "7b644218bb5c24e9b0d69f4ecb0ad24cac29bd90a2843e535f8f07c6b89c1106"}, // v0.2.0
}

func TestReleasedMigrationsUnchanged(t *testing.T) {
	for _, m := range migrations {
		want, ok := releasedMigrations[m.version]
		if !ok {
			t.Logf("version %d is not released yet: pin its hash in releasedMigrations when it is", m.version)
			continue
		}
		got := fmt.Sprintf("%x", sha256.Sum256([]byte(m.sql)))
		if got != want.sha256 || m.minReader != want.minReader {
			t.Errorf("released migration %d changed: min_reader %d, sha256 %s; released with min_reader %d, sha256 %s. Add a new version instead.",
				m.version, m.minReader, got, want.minReader, want.sha256)
		}
	}
	if len(releasedMigrations) > len(migrations) {
		t.Errorf("a released migration was removed: %d released, %d present", len(releasedMigrations), len(migrations))
	}
}
