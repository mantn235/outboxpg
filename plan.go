package outboxpg

import "time"

// row is one message read by a relay pass.
type row struct {
	seq      int64
	msg      Message
	attempts int
	enqueued time.Time
	due      bool
}

// chain is a run of messages that must be published in order, one after the
// other. A keyed chain holds every publishable message of its key in this
// pass; an unkeyed chain holds exactly one message.
type chain struct {
	key  string
	rows []row
}

// plan turns one pass's rows, in seq order, into chains.
//
// A row that is not yet due blocks every later row of its key in this pass,
// because publishing them would overtake it (invariant I3). Unkeyed rows have
// no order to keep: each due one is its own chain, and a delayed one blocks
// nothing.
func plan(rows []row) []chain {
	var chains []chain
	index := make(map[string]int)
	blocked := make(map[string]bool)
	for _, r := range rows {
		k := r.msg.Key
		if k == "" {
			if r.due {
				chains = append(chains, chain{rows: []row{r}})
			}
			continue
		}
		if blocked[k] {
			continue
		}
		if !r.due {
			blocked[k] = true
			continue
		}
		if i, ok := index[k]; ok {
			chains[i].rows = append(chains[i].rows, r)
			continue
		}
		index[k] = len(chains)
		chains = append(chains, chain{key: k, rows: []row{r}})
	}
	return chains
}
