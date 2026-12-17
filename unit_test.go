package outboxpg

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

// TestDeterministicIDMatchesRFCVector compares with the value Python's
// uuid.uuid5 returns for the DNS namespace and "www.example.com".
func TestDeterministicIDMatchesRFCVector(t *testing.T) {
	ns, err := ParseID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	if err != nil {
		t.Fatal(err)
	}
	got := DeterministicID(ns, "www.example.com").String()
	if want := "2ed6657d-e927-568b-95e1-2665a8aea6a2"; got != want {
		t.Fatalf("DeterministicID = %s, want %s", got, want)
	}
}

func TestNewIDIsV7AndUnique(t *testing.T) {
	seen := make(map[ID]bool)
	before := time.Now().UnixMilli()
	for range 10_000 {
		id := NewID()
		if seen[id] {
			t.Fatalf("duplicate id %s", id)
		}
		seen[id] = true
		if v := id[6] >> 4; v != 7 {
			t.Fatalf("version = %d, want 7", v)
		}
		if id[8]>>6 != 0b10 {
			t.Fatalf("variant bits wrong in %s", id)
		}
	}
	id := NewID()
	ms := int64(id[0])<<40 | int64(id[1])<<32 | int64(id[2])<<24 | int64(id[3])<<16 | int64(id[4])<<8 | int64(id[5])
	if ms < before || ms > time.Now().UnixMilli() {
		t.Fatalf("timestamp %d outside [%d, now]", ms, before)
	}
}

func TestParseID(t *testing.T) {
	id := NewID()
	for _, s := range []string{id.String(), strings.ToUpper(id.String())} {
		got, err := ParseID(s)
		if err != nil || got != id {
			t.Fatalf("ParseID(%q) = %v, %v", s, got, err)
		}
	}
	for _, bad := range []string{
		"", "x", strings.Repeat("0", 36), "6ba7b810-9dad-11d1-80b4-00c04fd430cg",
		"6ba7b8109dad-11d1-80b4-00c04fd430c8-", "{6ba7b810-9dad-11d1-80b4-00c04fd430c}",
	} {
		if _, err := ParseID(bad); !errors.Is(err, ErrInvalidID) {
			t.Errorf("ParseID(%q) err = %v, want ErrInvalidID", bad, err)
		}
	}
	var back ID
	b, _ := id.MarshalText()
	if err := back.UnmarshalText(b); err != nil || back != id {
		t.Fatalf("text round trip: %v %v", back, err)
	}
	if !(ID{}).IsZero() || id.IsZero() {
		t.Fatal("IsZero wrong")
	}
}

func FuzzParseID(f *testing.F) {
	f.Add("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
	f.Add("")
	f.Fuzz(func(t *testing.T, s string) {
		id, err := ParseID(s)
		if err != nil {
			return
		}
		if !strings.EqualFold(id.String(), s) {
			t.Fatalf("ParseID(%q).String() = %q", s, id.String())
		}
	})
}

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
		if !m.ID.IsZero() {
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
		class errClass
	}{
		{base, classTransient},
		{Permanent(base), classPermanent},
		{Unavailable(base), classUnavailable},
		{RetryAfter(base, time.Second), classRetryAfter},
		{errors.Join(errors.New("y"), Permanent(base)), classPermanent},
	}
	for _, c := range cases {
		if got, _ := classify(c.err); got != c.class {
			t.Errorf("classify(%v) = %d, want %d", c.err, got, c.class)
		}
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
	fail := func(key string, c errClass) failure {
		return failure{r: row{msg: Message{Key: key, ID: NewID()}}, class: c}
	}
	transient := func(keys ...string) []failure {
		var fs []failure
		for _, k := range keys {
			fs = append(fs, fail(k, classTransient))
		}
		return fs
	}
	unavailable := func() []failure { return []failure{fail("a", classUnavailable)} }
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
