package publishertest

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mantn235/outboxpg"
)

// fake is an in-memory destination whose faults the harness switches on.
type fake struct {
	silent, down atomic.Bool
	// flaws, for the self-checks that Run catches broken publishers
	ignoreCtx, outagePermanent bool
}

func (f *fake) Publish(ctx context.Context, d outboxpg.Delivery) error {
	switch {
	case len(d.Payload) > 64:
		return outboxpg.Permanent(errors.New("payload too large"))
	case f.down.Load() && f.outagePermanent:
		return outboxpg.Permanent(errors.New("connection refused"))
	case f.down.Load():
		return outboxpg.Unavailable(errors.New("connection refused"))
	case f.silent.Load() && f.ignoreCtx:
		time.Sleep(5 * time.Second)
		return errors.New("no answer")
	case f.silent.Load():
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func harness(f *fake) Harness {
	return Harness{
		New: func(*testing.T) outboxpg.Publisher { return f },
		Rejected: func(*testing.T) outboxpg.Delivery {
			d := defaultDelivery("big", 0)
			d.Payload = make([]byte, 128)
			return d
		},
		Silence: func(*testing.T) func() { f.silent.Store(true); return func() { f.silent.Store(false) } },
		Down:    func(*testing.T) func() { f.down.Store(true); return func() { f.down.Store(false) } },
	}
}

func TestRunPassesAGoodPublisher(t *testing.T) {
	Run(t, harness(&fake{}))
}

// The flawed publishers run in a child test process, where Run must fail.
func TestRunCatchesFlawedPublishers(t *testing.T) {
	if flaw := os.Getenv("PUBLISHERTEST_FLAW"); flaw != "" {
		f := &fake{ignoreCtx: flaw == "ignore-ctx", outagePermanent: flaw == "outage-permanent"}
		Run(t, harness(f))
		return
	}
	for flaw, want := range map[string]string{
		"ignore-ctx":       "ReturnsWhenDestinationIsSilent",
		"outage-permanent": "OutageIsNotPermanent",
	} {
		t.Run(flaw, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRunCatchesFlawedPublishers$", "-test.v")
			cmd.Env = append(os.Environ(), "PUBLISHERTEST_FLAW="+flaw)
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("Run passed a publisher with flaw %s:\n%s", flaw, out)
			}
			if !strings.Contains(string(out), "--- FAIL: TestRunCatchesFlawedPublishers/"+want) {
				t.Fatalf("flaw %s did not fail %s:\n%s", flaw, want, out)
			}
		})
	}
}
