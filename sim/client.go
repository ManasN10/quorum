package sim

import (
	"fmt"
	"math"

	"github.com/ManasN10/quorum/chaos"
	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/raft"
)

// maxGivenUp limits how many requests per run end without an answer. Each one
// stays open to the end of the history, and the time Porcupine needs grows
// steeply with their number.
const maxGivenUp = 8

// client sends one request at a time and retries it, with the same sequence
// number, until it hears back or gives up.
type client struct {
	c       *Cluster
	i       int
	name    string
	seq     uint64
	attempt int
	target  int
	busy    bool
	cmd     kv.Command
	call    Time
	giveUp  Time
	seen    [8]kv.Result // last value read per key, to make swaps that match
}

func (cl *client) next() {
	c := cl.c
	if c.healed {
		return
	}
	rng := c.eng.Rng
	k := rng.IntN(c.p.Keys)
	cl.seq++
	cl.cmd = kv.Command{Client: cl.name, Seq: cl.seq, Key: fmt.Sprintf("k%d", k)}
	value := fmt.Sprintf("%s-%d", cl.name, cl.seq)
	switch r := rng.IntN(10); {
	case r < 4:
		cl.cmd.Op = kv.OpGet
	case r < 7:
		cl.cmd.Op, cl.cmd.Value = kv.OpPut, value
	default:
		cl.cmd.Op, cl.cmd.Value = kv.OpCAS, value
		cl.cmd.Expect, cl.cmd.Absent = cl.seen[k].Value, !cl.seen[k].Found
	}
	cl.busy = true
	cl.call = c.eng.Now()
	cl.giveUp = cl.call + c.eng.Between(300*Millisecond, 3*Second)
	cl.send()
}

func (cl *client) send() {
	c := cl.c
	cl.attempt++
	c.net.Send(c.p.Nodes+cl.i, cl.target, clientReq{cl.i, cl.attempt, cl.cmd})
	attempt := cl.attempt
	c.eng.After(c.eng.Between(60*Millisecond, 400*Millisecond), func() {
		if cl.attempt != attempt || !cl.busy {
			return
		}
		cl.target = c.eng.Rng.IntN(c.p.Nodes)
		cl.retry()
	})
}

func (cl *client) retry() {
	if !cl.c.healed && cl.c.eng.Now() >= cl.giveUp && cl.c.givenUp < maxGivenUp {
		cl.c.givenUp++
		cl.done(kv.Result{}, true)
		return
	}
	cl.send()
}

func (cl *client) receive(from int, r clientResp) {
	if !cl.busy || r.seq != cl.seq {
		return
	}
	switch r.reply.Status {
	case kv.StatusOK:
		cl.target = from
		cl.done(r.reply.Result, false)
	case kv.StatusOutdated:
		fail(ExactlyOnce, "client %s: open request %d called outdated", cl.name, cl.seq)
	default:
		if r.attempt != cl.attempt {
			return
		}
		if r.reply.Leader != raft.None {
			cl.target = int(r.reply.Leader) - 1
		} else {
			cl.target = cl.c.eng.Rng.IntN(cl.c.p.Nodes)
		}
		attempt := cl.attempt
		cl.c.eng.After(cl.c.eng.Between(5*Millisecond, 30*Millisecond), func() {
			if cl.busy && cl.attempt == attempt {
				cl.retry()
			}
		})
	}
}

func (cl *client) done(res kv.Result, unknown bool) {
	c := cl.c
	c.trace.Event(c.eng.Now(), "done", uint64(cl.i), cl.seq, b2u(unknown), b2u(res.OK))
	rec := chaos.Record{Client: cl.i, Cmd: cl.cmd, Call: int64(cl.call), Return: int64(c.eng.Now()), Unknown: unknown, Result: res}
	if unknown {
		rec.Return = math.MaxInt64
	} else {
		k := cl.cmd.Key[1] - '0'
		cl.seen[k] = kv.Result{Found: res.Found, Value: res.Value}
		if cl.cmd.Op != kv.OpGet && res.OK {
			cl.seen[k] = kv.Result{Found: true, Value: cl.cmd.Value}
		}
	}
	c.history = append(c.history, rec)
	cl.busy = false
	c.eng.After(c.eng.Between(0, 40*Millisecond), cl.next)
}
