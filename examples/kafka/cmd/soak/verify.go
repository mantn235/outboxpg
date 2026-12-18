package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// verify reads the topic from the start and checks, per key, that numbers
// arrive in order. On exit it compares what it saw with the counters that
// produce wrote, and reports messages that never arrived.
//
// A number seen again is a duplicate: at-least-once delivery allows it. A
// number lower than the highest seen for its key, and not seen before, is a
// reorder: the guarantee forbids it.
func verify(ctx context.Context, args []string) error {
	fs := commonFlags("verify")
	counters := fs.String("counters", "produced.json", "file that produce writes on exit")
	_ = fs.Parse(args)

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchMaxBytes(64<<20),
	)
	if err != nil {
		return err
	}
	defer cl.Close()

	keys := map[string]*keyState{}
	var total, unique, dups, reorders, poison, bad int64
	var reorderSamples []string
	var lat []time.Duration
	t := time.NewTicker(every)
	defer t.Stop()

	report := func(final bool) {
		f := map[string]any{
			"total": total, "unique": unique, "duplicates": dups, "reorders": reorders,
			"poison_delivered": poison, "unparsable": bad, "keys": len(keys), "window_n": len(lat),
		}
		if len(lat) > 0 {
			slices.Sort(lat)
			q := func(p float64) float64 { return float64(lat[int(p*float64(len(lat)-1))].Microseconds()) / 1000 }
			f["lat_p50_ms"], f["lat_p99_ms"], f["lat_max_ms"] = q(0.5), q(0.99), q(1)
		}
		if len(reorderSamples) > 0 {
			f["reorder_samples"] = reorderSamples
		}
		if final {
			f["final"] = true
		}
		emit("verify", f)
		lat = lat[:0]
	}

	for ctx.Err() == nil {
		select {
		case <-t.C:
			report(false)
		default:
		}
		pctx, cancel := context.WithTimeout(ctx, time.Second)
		fetches := cl.PollFetches(pctx)
		cancel()
		now := time.Now()
		fetches.EachRecord(func(r *kgo.Record) {
			total++
			if strings.HasPrefix(string(r.Key), "poison-") {
				poison++
				return
			}
			var p payload
			if json.Unmarshal(r.Value, &p) != nil || p.Key != string(r.Key) || p.N < 1 {
				bad++
				return
			}
			lat = append(lat, now.Sub(time.Unix(0, p.At)))
			k := keys[p.Key]
			if k == nil {
				k = &keyState{}
				keys[p.Key] = k
			}
			switch {
			case k.has(p.N):
				dups++
			case p.N < k.max:
				reorders++
				if len(reorderSamples) < 20 {
					reorderSamples = append(reorderSamples, fmt.Sprintf("%s:%d<%d@p%d/o%d", p.Key, p.N, k.max, r.Partition, r.Offset))
				}
				unique++
			default:
				unique++
			}
			k.set(p.N)
			k.max = max(k.max, p.N)
		})
	}
	report(true)
	return missing(keys, *counters)
}

// missing compares what verify saw with what produce committed.
func missing(keys map[string]*keyState, file string) error {
	b, err := os.ReadFile(file)
	if err != nil {
		return fmt.Errorf("%w: %w", errNoCounters, err)
	}
	var p produced
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	amb := map[keyN]bool{}
	for _, x := range p.Ambiguous {
		amb[x] = true
	}
	var lost, forgiven, expected int64
	var samples []string
	for key, last := range p.Last {
		k := keys[key]
		for n := int64(1); n <= last; n++ {
			expected++
			if k != nil && k.has(n) {
				continue
			}
			if amb[keyN{key, n}] {
				forgiven++
				continue
			}
			lost++
			if len(samples) < 20 {
				samples = append(samples, fmt.Sprintf("%s:%d", key, n))
			}
		}
	}
	emit("verify_missing", map[string]any{
		"expected": expected, "lost": lost, "ambiguous_absent": forgiven,
		"ambiguous_total": len(p.Ambiguous), "poison_enqueued": p.Poison, "lost_samples": samples,
	})
	return nil
}
