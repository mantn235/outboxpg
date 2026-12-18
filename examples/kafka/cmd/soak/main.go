// Command soak runs outboxpg against a real PostgreSQL and a real Kafka for
// hours, with faults, and checks what consumers see. See README.md.
//
//	soak setup   create the outbox schema and the topic
//	soak produce enqueue keyed messages at a steady rate, and some poison
//	soak relay   run one relay (start two, the standby takes over)
//	soak verify  consume the topic and check order, duplicates and losses
//	soak stats   sample outbox Stats and table sizes, discard poison
//
// Every role writes JSON lines to stdout, one sample every -every.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/mantn235/outboxpg"
)

// Common flags, bound into every role's flag set by commonFlags.
var (
	dsn     string
	brokers string
	topic   string
	every   time.Duration
)

// commonFlags returns a flag set for role with the flags every role takes.
func commonFlags(role string) *flag.FlagSet {
	fs := flag.NewFlagSet(role, flag.ExitOnError)
	fs.StringVar(&dsn, "dsn", "postgres://soak:soak@localhost:55432/soak?sslmode=disable", "PostgreSQL DSN")
	fs.StringVar(&brokers, "brokers", "localhost:9092", "Kafka seed brokers, comma separated")
	fs.StringVar(&topic, "topic", "outbox-soak", "Kafka topic")
	fs.DurationVar(&every, "every", 30*time.Second, "sample interval")
	return fs
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: soak setup|produce|relay|verify|stats [flags]")
		os.Exit(2)
	}
	role := os.Args[1]
	run := map[string]func(context.Context, []string) error{
		"setup":   setup,
		"produce": produce,
		"relay":   relay,
		"verify":  verify,
		"stats":   stats,
	}[role]
	if run == nil {
		fmt.Fprintf(os.Stderr, "soak: unknown role %q\n", role)
		os.Exit(2)
	}
	if err := runRole(run); err != nil {
		fmt.Fprintf(os.Stderr, "soak %s: %v\n", role, err)
		os.Exit(1)
	}
}

// runRole runs a role until it returns or SIGINT or SIGTERM arrives. An
// error after the signal is not reported: the role was told to stop.
func runRole(run func(context.Context, []string) error) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[2:]); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

// emit writes one JSON line to stdout.
func emit(kind string, fields map[string]any) {
	fields["at"] = time.Now().UTC().Format(time.RFC3339Nano)
	fields["kind"] = kind
	b, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	fmt.Println(string(b))
}

// newOutbox returns the outbox every role uses. Poison payloads are 2 MiB,
// over Kafka's default 1 MB, so Limits allow 4 MiB.
func newOutbox() (*outboxpg.Outbox, error) {
	return outboxpg.New(outboxpg.Config{Limits: outboxpg.Limits{MaxPayloadBytes: 4 << 20}})
}

// payload is the body of every soak message.
type payload struct {
	Key string `json:"k"`
	N   int64  `json:"n"` // 1, 2, … per key, in commit order
	At  int64  `json:"t"` // enqueue time, Unix nanoseconds
	Pad string `json:"p"` // filler to a realistic size
}
