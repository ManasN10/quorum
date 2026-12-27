package sim

import (
	"testing"

	"github.com/ManasN10/quorum/kv"
)

// calm is a healthy cluster of five with one busy key.
func calm(seed uint64, snapEvery uint64) *Cluster {
	eng := NewEngine(seed, NewTrace(nil))
	return newCluster(eng, Profile{
		Nodes: 5, Net: NetConfig{MinDelay: 200, MaxDelay: 2 * Millisecond},
		MaxEntries: 8, SnapEvery: snapEvery, Tick: 10 * Millisecond, SyncMax: Millisecond,
		Clients: 3, Keys: 1, FaultsEnd: 6 * Second,
	})
}

func mustPass(t *testing.T, seed uint64, r Result) Stats {
	t.Helper()
	if r.Violation != nil {
		t.Fatalf("seed %d: %v", seed, r.Violation)
	}
	return r.Stats
}

// Every reply from every server is dropped for a while, over and over. The
// writes go through, the clients do not know, and they ask again.
func TestDroppedRepliesNeverApplyTwice(t *testing.T) {
	repeats := 0
	for seed := range uint64(50) {
		c := calm(seed, 10)
		for at := 500 * Millisecond; at < c.p.FaultsEnd; at += 300 * Millisecond {
			c.eng.After(at, func() {
				for i := range c.p.Nodes {
					for j := range c.p.Clients {
						c.net.Cut(i, c.p.Nodes+j, true)
					}
				}
				c.eng.After(150*Millisecond, c.net.Heal)
			})
		}
		repeats += mustPass(t, seed, c.run(seed)).Repeats
		ran := map[string]int{}
		for _, r := range c.history {
			if !r.Unknown && r.Cmd.Op == kv.OpCAS && r.Result.OK {
				ran[r.Cmd.Value]++
			}
		}
		if len(ran) == 0 {
			t.Fatalf("seed %d: no swap ever succeeded", seed)
		}
	}
	if repeats == 0 {
		t.Fatal("no retry ever met a finished request, so this tested nothing")
	}
	t.Logf("%d retries were answered from a session", repeats)
}

// One server is down while the others move on. It must catch up from the log
// if that is still there, and from a snapshot if not.
func TestFarBehindServerCatchesUp(t *testing.T) {
	for _, tt := range []struct {
		name      string
		snapEvery uint64
	}{{"by log", 0}, {"by snapshot", 20}} {
		t.Run(tt.name, func(t *testing.T) {
			for seed := range uint64(20) {
				c := calm(seed, tt.snapEvery)
				var gap uint64
				c.eng.After(1*Second, func() { c.crash(3) })
				c.eng.After(5*Second, func() {
					gap = uint64(len(c.check.log)) - c.nodes[3].disk.Last()
					c.start(3)
				})
				s := mustPass(t, seed, c.run(seed)) // run requires every server to end up equal
				if gap < 50 {
					t.Fatalf("seed %d: only %d entries behind", seed, gap)
				}
				if (s.SnapshotsInstalled > 0) != (tt.snapEvery > 0) {
					t.Fatalf("seed %d: %d snapshots installed", seed, s.SnapshotsInstalled)
				}
			}
		})
	}
}

// A checker that never fires proves nothing. These histories are wrong.
func TestCheckerFires(t *testing.T) {
	c := calm(1, 0)
	c.eng.After(2*Second, func() {
		l := c.leader()
		c.nodes[l].rep.SM.Apply(kv.Command{Op: kv.OpPut, Client: "ghost", Seq: 1, Key: "k0", Value: "ghost"})
	})
	r := c.run(1)
	if r.Violation == nil {
		t.Fatal("one server changed its state on its own and nobody noticed")
	}
	t.Log(r.Violation)
}
