package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// Nemesis breaks one thing after another and repairs it.
type Nemesis struct {
	C      *Cluster
	Rng    *rand.Rand
	Log    func(format string, args ...any)
	Counts map[string]int
}

type fault struct {
	name string
	do   func(context.Context) (undo func() error, err error)
}

func (n *Nemesis) faults() []fault {
	return []fault{
		{"kill leader", func(ctx context.Context) (func() error, error) { return n.kill(n.leaderOr(ctx)) }},
		{"kill two servers", func(context.Context) (func() error, error) {
			p := n.Rng.Perm(n.C.N)
			return n.kill(p[0]+1, p[1]+1)
		}},
		{"kill every server", func(context.Context) (func() error, error) {
			var all []int
			for i := range n.C.N {
				all = append(all, i+1)
			}
			return n.kill(all...)
		}},
		{"freeze leader", func(ctx context.Context) (func() error, error) {
			l := n.leaderOr(ctx)
			return func() error { return n.C.Resume(l) }, n.C.Pause(l)
		}},
		{"cut off leader", func(ctx context.Context) (func() error, error) {
			l := n.leaderOr(ctx)
			return n.split(func(i int) bool { return i == l })
		}},
		{"split in two", func(context.Context) (func() error, error) {
			p := n.Rng.Perm(n.C.N)
			side := map[int]bool{p[0] + 1: true, p[1] + 1: true}
			return n.split(func(i int) bool { return side[i] })
		}},
		{"one-way cuts", func(context.Context) (func() error, error) {
			return n.links(0.35, func() []Toxic { return []Toxic{Hole([]string{"upstream", "downstream"}[n.Rng.IntN(2)])} })
		}},
		{"slow links", func(context.Context) (func() error, error) {
			return n.links(0.6, func() []Toxic {
				d := 20 + n.Rng.IntN(300)
				return []Toxic{Slow("upstream", d, d/2), Slow("downstream", d, d/2)}
			})
		}},
		{"drop replies to clients", func(context.Context) (func() error, error) {
			var errs []error
			for i := 1; i <= n.C.N; i++ {
				errs = append(errs, n.C.Add(ClientLink(i), Hole("downstream")))
			}
			return n.C.HealNetwork, errors.Join(errs...)
		}},
	}
}

func (n *Nemesis) leaderOr(ctx context.Context) int {
	if l := n.C.Leader(ctx); l != 0 {
		return l
	}
	return 1 + n.Rng.IntN(n.C.N)
}

func (n *Nemesis) kill(ids ...int) (func() error, error) {
	each := func(f func(int) error) error {
		var errs []error
		for _, i := range ids {
			errs = append(errs, f(i))
		}
		return errors.Join(errs...)
	}
	return func() error { return each(n.C.Start) }, each(n.C.Kill)
}

// split cuts both directions of every link between the two sides.
func (n *Nemesis) split(side func(int) bool) (func() error, error) {
	var errs []error
	for i := 1; i <= n.C.N; i++ {
		for j := 1; j <= n.C.N; j++ {
			if side(i) != side(j) {
				errs = append(errs, n.C.Add(Link(i, j), Hole("upstream")), n.C.Add(Link(i, j), Hole("downstream")))
			}
		}
	}
	return n.C.HealNetwork, errors.Join(errs...)
}

func (n *Nemesis) links(p float64, toxics func() []Toxic) (func() error, error) {
	var errs []error
	for i := 1; i <= n.C.N; i++ {
		for j := 1; j <= n.C.N; j++ {
			if i != j && n.Rng.Float64() < p {
				for _, t := range toxics() {
					errs = append(errs, n.C.Add(Link(i, j), t))
				}
			}
		}
	}
	return n.C.HealNetwork, errors.Join(errs...)
}

// Run goes on until ctx ends, and always repairs what it broke. Faults come in
// shuffled rounds, so every kind happens about equally often.
func (n *Nemesis) Run(ctx context.Context) error {
	pause := func(lo, hi int) {
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(lo+n.Rng.IntN(hi-lo)) * time.Millisecond):
		}
	}
	for {
		all := n.faults()
		n.Rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
		for _, f := range all {
			pause(500, 2500)
			if ctx.Err() != nil {
				return nil
			}
			undo, err := f.do(ctx)
			if err != nil {
				return fmt.Errorf("%s: %w", f.name, errors.Join(err, undo()))
			}
			n.Counts[f.name]++
			n.Log("%s", f.name)
			pause(500, 5000)
			if err := undo(); err != nil {
				return fmt.Errorf("repair after %s: %w", f.name, err)
			}
		}
	}
}
