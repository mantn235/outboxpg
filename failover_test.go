//go:build unix

package outboxpg

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"
	"uuid"
)

// The failover tests run relays in child processes, so a leader can be
// killed or frozen for real. The "broker" is a table: a publish is durable
// once its row commits, and its identity column records the order in which
// the broker accepted messages, across processes.

// helperEnv names the schema that the child process relays from. Its presence
// makes TestFailoverHelperProcess act as the child.
const helperEnv = "OUTBOXPG_FAILOVER_HELPER_SCHEMA"

// helperBrokerLatency is how long the child's publisher takes per message.
const helperBrokerLatency = 2 * time.Millisecond

// TestFailoverHelperProcess is not a test: it is the body of the child
// process, and runs its relay until the parent kills it.
func TestFailoverHelperProcess(t *testing.T) {
	schema := os.Getenv(helperEnv)
	if schema == "" {
		t.Skip("helper process only")
	}
	o, err := New(Config{Schema: schema})
	if err != nil {
		t.Fatal(err)
	}
	pub := PublisherFunc(func(ctx context.Context, d Delivery) error {
		time.Sleep(helperBrokerLatency)
		_, execErr := testPool.Exec(ctx, o.render(`INSERT INTO __S__.broker (message_id, key, holder) VALUES ($1::uuid, $2, $3)`),
			d.ID.String(), d.Key, os.Getenv("OUTBOXPG_FAILOVER_HOLDER"))
		return execErr
	})
	cfg := fastRelay(nil)
	cfg.Holder = os.Getenv("OUTBOXPG_FAILOVER_HOLDER")
	cfg.MaxInFlightKeys = 8
	r, err := o.NewRelay(testPool, pub, cfg)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Run(context.Background())
}

// child is a relay running in another process of this test binary.
type child struct {
	cmd    *exec.Cmd
	holder string
}

// startChild starts a child relay as holder. Cleanup resumes it, in case it
// was stopped with SIGSTOP, then kills it.
func startChild(t *testing.T, o *Outbox, holder string) *child {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestFailoverHelperProcess$", "-test.count=1")
	cmd.Env = append(os.Environ(), helperEnv+"="+o.schema, "OUTBOXPG_FAILOVER_HOLDER="+holder)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	c := &child{cmd: cmd, holder: holder}
	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGCONT)
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	return c
}

// leaderHolder returns the holder of the live lease, or "" if none is live.
func leaderHolder(t *testing.T, o *Outbox) string {
	var h string
	_ = testPool.QueryRow(t.Context(), o.render("SELECT holder FROM __S__.leader WHERE expires_at > now()")).Scan(&h)
	return h
}

// failoverResult is what analyse found in the broker table.
type failoverResult struct {
	delivered, duplicates, violations int
	gap                               time.Duration
	overlap                           bool // two holders accepted messages of one key, interleaved
}

// analyse checks broker order per key against seq order of enqueue, which
// is commit order here (each key is enqueued by one sequential producer). It
// reports an overlap when a key went back to a holder it had already left.
func analyse(t *testing.T, o *Outbox, sent map[string][]uuid.UUID) failoverResult {
	rows, err := testPool.Query(t.Context(), o.render(
		`SELECT message_id::text, key, holder, accepted_at FROM __S__.broker ORDER BY n`))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	pos := map[uuid.UUID]int{}
	for _, ids := range sent {
		for i, id := range ids {
			pos[id] = i + 1
		}
	}
	var res failoverResult
	maxSeen := map[string]int{}
	seen := map[uuid.UUID]bool{}
	lastHolder := map[string]string{}
	switched := map[string]bool{}
	var prev time.Time
	for rows.Next() {
		var s, key, holder string
		var at time.Time
		if err := rows.Scan(&s, &key, &holder, &at); err != nil {
			t.Fatal(err)
		}
		id, _ := uuid.Parse(s)
		if !prev.IsZero() && at.Sub(prev) > res.gap {
			res.gap = at.Sub(prev)
		}
		prev = at
		if lastHolder[key] != "" && lastHolder[key] != holder {
			if switched[key] {
				res.overlap = true
			}
			switched[key] = true
		}
		lastHolder[key] = holder
		if seen[id] {
			res.duplicates++
			continue
		}
		seen[id] = true
		res.delivered++
		p := pos[id]
		if p != maxSeen[key]+1 {
			res.violations++
		}
		if p > maxSeen[key] {
			maxSeen[key] = p
		}
	}
	return res
}

// setupFailover creates the broker table that child publishers insert into,
// and enqueues 40 messages for each of 20 keys. It returns the IDs sent per
// key, in enqueue order.
func setupFailover(t *testing.T) (*Outbox, map[string][]uuid.UUID) {
	o := newOutbox(t, Config{})
	if _, err := testPool.Exec(t.Context(), o.render(`CREATE TABLE __S__.broker (
  n bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  message_id uuid NOT NULL, key text NOT NULL, holder text NOT NULL,
  accepted_at timestamptz NOT NULL DEFAULT clock_timestamp())`)); err != nil {
		t.Fatal(err)
	}
	sent := map[string][]uuid.UUID{}
	for batch := range 40 {
		var ms []Message
		for k := range 20 {
			key := "k" + strconv.Itoa(k)
			m := msg(key, strconv.Itoa(batch))
			m.ID = uuid.NewV7()
			sent[key] = append(sent[key], m.ID)
			ms = append(ms, m)
		}
		enqueue(t, o, ms...)
	}
	return o, sent
}

// waitLeader waits for a live lease held by a holder other than not.
func waitLeader(t *testing.T, o *Outbox, not string) string {
	var h string
	waitFor(t, 15*time.Second, "a leader", func() bool { h = leaderHolder(t, o); return h != "" && h != not })
	return h
}

// waitDrained waits until the messages table is empty.
func waitDrained(t *testing.T, o *Outbox) {
	waitFor(t, 60*time.Second, "outbox drained", func() bool { return count(t, o, "true") == 0 })
}

// maxTakeoverGap bounds the delivery gap after a crash: fastRelay's LeaseTTL
// is 1s and the standby retries every LeaseRenew, with margin for slow CI.
const maxTakeoverGap = 3 * time.Second

// TestFailoverKill9 kills the leader mid-stream. The standby must take over
// within about one lease, lose nothing and keep per-key order. Duplicates are
// bounded by one read window: rows acknowledged in the pass that was running
// are deleted only at its end, so a crash republishes them.
func TestFailoverKill9(t *testing.T) {
	needDB(t)
	o, sent := setupFailover(t)
	a := startChild(t, o, "child-a")
	waitLeader(t, o, "")
	b := startChild(t, o, "child-b")
	children := map[string]*child{a.holder: a, b.holder: b}
	leader := leaderHolder(t, o)
	waitFor(t, 15*time.Second, "some deliveries", func() bool {
		var n int
		_ = testPool.QueryRow(t.Context(), o.render("SELECT count(*) FROM __S__.broker")).Scan(&n)
		return n > 100
	})
	if err := children[leader].cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	next := waitLeader(t, o, leader)
	waitDrained(t, o)
	res := analyse(t, o, sent)
	t.Logf("leader %s killed; %s took over; delivered %d, duplicates %d, longest gap %v",
		leader, next, res.delivered, res.duplicates, res.gap.Round(time.Millisecond))
	if res.delivered != 800 || res.violations != 0 {
		t.Fatalf("delivered %d of 800, %d order violations", res.delivered, res.violations)
	}
	if res.gap > maxTakeoverGap {
		t.Fatalf("delivery gap %v is longer than the lease allows", res.gap)
	}
	if res.duplicates > defaultReadWindow {
		t.Fatalf("%d duplicates, more than one read window", res.duplicates)
	}
}

// shortFreeze is shorter than LeaseTTL - LeaseRenew in fastRelay, so the frozen
// leader's lease is still valid when it resumes.
const shortFreeze = 300 * time.Millisecond

// TestFailoverSIGSTOPWithinLease freezes the leader for less than its lease:
// nobody takes over, and delivery resumes in order.
func TestFailoverSIGSTOPWithinLease(t *testing.T) {
	needDB(t)
	o, sent := setupFailover(t)
	a := startChild(t, o, "child-a")
	waitLeader(t, o, "")
	startChild(t, o, "child-b")
	time.Sleep(100 * time.Millisecond)
	if err := a.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	time.Sleep(shortFreeze)
	if err := a.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	waitDrained(t, o)
	res := analyse(t, o, sent)
	t.Logf("delivered %d, duplicates %d, overlap %v", res.delivered, res.duplicates, res.overlap)
	if res.delivered != 800 || res.violations != 0 || res.overlap {
		t.Fatalf("%+v", res)
	}
}

// TestFailoverSIGSTOPBeyondLease freezes the leader for longer than its
// lease. This is the documented limitation: the frozen process may finish a
// publish after the successor started. The test records what happens and
// requires only no loss; it fails only if order breaks without an overlap,
// which would be a bug rather than the known gap.
func TestFailoverSIGSTOPBeyondLease(t *testing.T) {
	needDB(t)
	o, sent := setupFailover(t)
	a := startChild(t, o, "child-a")
	waitLeader(t, o, "")
	startChild(t, o, "child-b")
	time.Sleep(100 * time.Millisecond)
	if err := a.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	next := waitLeader(t, o, "child-a")
	time.Sleep(500 * time.Millisecond)
	if err := a.cmd.Process.Signal(syscall.SIGCONT); err != nil {
		t.Fatal(err)
	}
	waitDrained(t, o)
	res := analyse(t, o, sent)
	t.Logf("child-a frozen past its lease; %s took over; delivered %d, duplicates %d, order violations %d, overlap %v",
		next, res.delivered, res.duplicates, res.violations, res.overlap)
	if res.delivered != 800 {
		t.Fatalf("lost messages: delivered %d of 800", res.delivered)
	}
	if res.violations > 0 && !res.overlap {
		t.Fatalf("order broke without two leaders overlapping: %+v", res)
	}
}
