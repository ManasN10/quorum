package chaos

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/transport"
)

const (
	liveKeys = 5
	// epoch is how long a set of keys is used. New keys keep each history
	// short enough for Porcupine to finish.
	epoch = 10 * time.Second
	// opTimeout is long enough to outlast almost every fault, so that few
	// requests end without an answer.
	opTimeout = 15 * time.Second
)

// Workload runs clients that read, write and swap a few keys as fast as a
// short pause allows, and records everything they see.
type Workload struct {
	Addrs   []string
	Clients int
	Prefix  string // makes keys and values unique to this run
	Seed    uint64
}

// Run lasts until ctx ends, then lets open requests finish.
func (w Workload) Run(ctx context.Context) (history []Record, attempts int, err error) {
	start := time.Now()
	var mu sync.Mutex
	var wg sync.WaitGroup
	errs := make([]error, w.Clients)
	for id := range w.Clients {
		wg.Go(func() {
			h, n, err := w.client(ctx, id, start)
			mu.Lock()
			defer mu.Unlock()
			history, attempts, errs[id] = append(history, h...), attempts+n, err
		})
	}
	wg.Wait()
	return history, attempts, errors.Join(errs...)
}

func (w Workload) client(ctx context.Context, id int, start time.Time) ([]Record, int, error) {
	c, err := kv.NewClient(w.Addrs, transport.DialOptions()...)
	if err != nil {
		return nil, 0, err
	}
	defer c.Close()
	rng := rand.New(rand.NewPCG(w.Seed, uint64(id)))
	var history []Record
	seen := map[string]kv.Result{}
	last := 0
	for n := 0; ctx.Err() == nil; n++ {
		e := int(time.Since(start) / epoch)
		if e != last {
			clear(seen)
			last = e
		}
		if e > 0 && rng.IntN(50) == 0 {
			e-- // look back: old values must still be there
		}
		key := fmt.Sprintf("%s-%d-%d", w.Prefix, e, rng.IntN(liveKeys))
		cmd := kv.Command{Op: kv.OpGet, Key: key}
		value := fmt.Sprintf("%s-%d-%d", w.Prefix, id, n)
		switch r := rng.IntN(10); {
		case r < 4 || e != last:
		case r < 7:
			cmd.Op, cmd.Value = kv.OpPut, value
		default:
			cmd.Op, cmd.Value = kv.OpCAS, value
			cmd.Expect, cmd.Absent = seen[key].Value, !seen[key].Found
		}

		if cmd.Op == kv.OpGet && rng.IntN(4) == 0 {
			// Ask any server first. One that led a moment ago, and does not
			// know that it lost, must not answer from its old data.
			c.Ask(rng.IntN(len(w.Addrs)))
		}

		octx, cancel := context.WithTimeout(context.Background(), opTimeout)
		call := time.Since(start)
		res, err := c.Do(octx, cmd)
		cancel()
		rec := Record{Client: id, Cmd: cmd, Call: int64(call), Return: int64(time.Since(start)), Result: res}
		switch {
		case errors.Is(err, kv.ErrUnknown):
			rec.Unknown, rec.Return = true, math.MaxInt64
		case err != nil:
			return history, c.Attempts, err
		default:
			seen[key] = kv.Result{Found: res.Found, Value: res.Value}
			if cmd.Op != kv.OpGet && res.OK {
				seen[key] = kv.Result{Found: true, Value: cmd.Value}
			}
		}
		history = append(history, rec)
		time.Sleep(time.Duration(rng.IntN(20)) * time.Millisecond)
	}
	return history, c.Attempts, nil
}
