package sim

import (
	"bytes"
	"testing"
)

// runRumor is the trivial protocol that proves the simulator before Raft
// exists: each node repeats the highest number it has heard, over a network
// that loses, repeats, delays and cuts messages.
func runRumor(seed uint64, w *bytes.Buffer) (string, []uint64) {
	tr := NewTrace(nil)
	if w != nil {
		tr = NewTrace(w)
	}
	eng := NewEngine(seed, tr)
	const n = 5
	net := NewNetwork(eng, n, NetConfig{
		MinDelay: 1 * Millisecond, MaxDelay: 20 * Millisecond,
		Loss: 0.2, Dup: 0.1, LongDelay: 0.05, LongMax: 300 * Millisecond,
	})
	best := make([]uint64, n)
	net.Deliver = func(from, to int, p any) {
		v := p.(uint64)
		tr.Event(eng.Now(), "recv", uint64(from), uint64(to), v)
		best[to] = max(best[to], v)
	}
	for i := range n {
		var tick func()
		tick = func() {
			if eng.Chance(0.1) {
				best[i] = max(best[i], eng.Rng.Uint64N(1_000_000))
			}
			for j := range n {
				if j != i {
					net.Send(i, j, best[i])
				}
			}
			eng.After(eng.Between(5*Millisecond, 15*Millisecond), tick)
		}
		eng.After(0, tick)
	}
	eng.After(200*Millisecond, func() { net.Cut(0, 1, true) })
	eng.After(600*Millisecond, net.Heal)
	eng.RunUntil(2*Second, nil)
	return tr.Sum(), best
}

func TestSameSeedSameTrace(t *testing.T) {
	seen := map[string]uint64{}
	for seed := range uint64(60) {
		var a, b bytes.Buffer
		h1, _ := runRumor(seed, &a)
		h2, _ := runRumor(seed, &b)
		if h1 != h2 || !bytes.Equal(a.Bytes(), b.Bytes()) {
			t.Fatalf("seed %d: two runs differ", seed)
		}
		if a.Len() == 0 {
			t.Fatal("empty trace")
		}
		if other, dup := seen[h1]; dup {
			t.Fatalf("seeds %d and %d gave the same trace", seed, other)
		}
		seen[h1] = seed
	}
}

// Pinned, so a change of Go version or platform that alters replays is noticed.
func TestTraceHashIsPinned(t *testing.T) {
	const want = "0980ceae5298290a6ae676d2d979d2278e22996ccf216ae9bcd8a2e9df1596b2"
	if got, _ := runRumor(42, nil); got != want {
		t.Fatalf("seed 42 hash = %s, want %s", got, want)
	}
}

func TestCutIsOneWay(t *testing.T) {
	eng := NewEngine(1, NewTrace(nil))
	net := NewNetwork(eng, 2, NetConfig{MinDelay: 1, MaxDelay: 1})
	got := [2]int{}
	net.Deliver = func(_, to int, _ any) { got[to]++ }
	net.Cut(0, 1, true)
	net.Send(0, 1, nil)
	net.Send(1, 0, nil)
	eng.RunUntil(Second, nil)
	if got != [2]int{1, 0} {
		t.Fatalf("deliveries = %v, want [1 0]", got)
	}
}
