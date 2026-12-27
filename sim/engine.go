// Package sim runs a whole cluster in one goroutine against a fake clock,
// network and disk. Every random choice comes from one seed, so a run can be
// replayed step for step.
package sim

import (
	"container/heap"
	"math/rand/v2"
)

// Time is simulated microseconds since the start of the run.
type Time int64

// Handy units.
const (
	Millisecond Time = 1000
	Second      Time = 1000 * Millisecond
)

type event struct {
	at  Time
	seq uint64 // breaks ties, so equal times always run in scheduling order
	fn  func()
}

type eventHeap []event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(event)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	old[len(old)-1] = event{}
	*h = old[:len(old)-1]
	return e
}

// Engine is the fake clock: a queue of events in time order.
type Engine struct {
	now   Time
	seq   uint64
	queue eventHeap
	Rng   *rand.Rand
	Trace *Trace
}

// NewEngine returns an engine whose every random choice follows from seed.
func NewEngine(seed uint64, trace *Trace) *Engine {
	return &Engine{Rng: rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15)), Trace: trace}
}

// Now is the current simulated time.
func (e *Engine) Now() Time { return e.now }

// After runs fn once d has passed.
func (e *Engine) After(d Time, fn func()) {
	e.seq++
	heap.Push(&e.queue, event{at: e.now + d, seq: e.seq, fn: fn})
}

// RunUntil runs events in order until the queue is empty, the clock reaches
// end, or stop returns true.
func (e *Engine) RunUntil(end Time, stop func() bool) {
	for len(e.queue) > 0 && e.queue[0].at <= end {
		if stop != nil && stop() {
			return
		}
		ev := heap.Pop(&e.queue).(event)
		e.now = ev.at
		ev.fn()
	}
	if e.now < end && (stop == nil || !stop()) {
		e.now = end
	}
}

// Between returns a random time in [lo, hi].
func (e *Engine) Between(lo, hi Time) Time {
	if hi <= lo {
		return lo
	}
	return lo + Time(e.Rng.Int64N(int64(hi-lo+1)))
}

// Chance is true with probability p.
func (e *Engine) Chance(p float64) bool { return p > 0 && e.Rng.Float64() < p }
