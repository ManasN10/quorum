package chaos

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/transport"
)

// Bench is everything `make bench` measures. It is saved after every step.
type Bench struct {
	Version    string       `json:"version"`
	ElectionMS string       `json:"election_ms"`
	Machine    string       `json:"machine"`
	Updated    time.Time    `json:"updated"`
	Failover   []Failover   `json:"failover"`
	Throughput []Throughput `json:"throughput"`
}

// Failover is how long a client could not write after the leader was killed.
type Failover struct {
	Nodes  int     `json:"nodes"`
	Trials int     `json:"trials"`
	P50    float64 `json:"p50_ms"`
	P99    float64 `json:"p99_ms"`
	Max    float64 `json:"max_ms"`
	Min    float64 `json:"min_ms"`
	All    []int   `json:"all_ms"`
}

// Throughput is one closed-loop load: every client sends its next request when
// the last one is answered.
type Throughput struct {
	Nodes     int     `json:"nodes"`
	Op        string  `json:"op"`
	Clients   int     `json:"clients"`
	Seconds   float64 `json:"seconds"`
	PerSecond float64 `json:"per_second"`
	P50       float64 `json:"p50_ms"`
	P99       float64 `json:"p99_ms"`
}

// quantile uses the nearest-rank method on sorted values.
func quantile[T any](sorted []T, q float64) T {
	i := int(q*float64(len(sorted))+0.999999) - 1
	return sorted[min(max(i, 0), len(sorted)-1)]
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// RunBench measures clusters of 3 and 5 servers.
func RunBench(ctx context.Context, version, path string, trials int, load time.Duration) error {
	b := Bench{Version: version, ElectionMS: "300-600", Machine: machine()}
	save := func() error {
		b.Updated = time.Now().UTC().Truncate(time.Second)
		return SaveJSON(path, b)
	}
	for _, n := range []int{3, 5} {
		c := &Cluster{N: n}
		if err := c.Up(ctx); err != nil {
			return err
		}
		for _, op := range []kv.Op{kv.OpPut, kv.OpGet} {
			for _, clients := range []int{1, 16, 128} {
				t, err := throughput(ctx, c, op, clients, load)
				if err != nil {
					return err
				}
				b.Throughput = append(b.Throughput, t)
				fmt.Printf("%d nodes, %3d clients: %6.0f %ss per second, p50 %.2f ms, p99 %.2f ms\n", n, clients, t.PerSecond, t.Op, t.P50, t.P99)
				if err := save(); err != nil {
					return err
				}
			}
		}
		f, err := failover(ctx, c, trials)
		if err != nil {
			return err
		}
		b.Failover = append(b.Failover, f)
		fmt.Printf("%d nodes, %d leader kills: writes stopped for p50 %.0f ms, p99 %.0f ms, max %.0f ms\n", n, f.Trials, f.P50, f.P99, f.Max)
		if err := save(); err != nil {
			return err
		}
		if err := c.Down(); err != nil {
			return err
		}
	}
	return nil
}

func throughput(ctx context.Context, c *Cluster, op kv.Op, clients int, length time.Duration) (Throughput, error) {
	const warmup = time.Second
	value := strings.Repeat("x", 100)
	var mu sync.Mutex
	var all []time.Duration
	var firstErr error
	var wg sync.WaitGroup
	start := time.Now().Add(warmup)
	end := start.Add(length)
	for id := range clients {
		wg.Go(func() {
			var took []time.Duration
			err := func() error {
				cl, err := kv.NewClient(c.Direct(), transport.DialOptions()...)
				if err != nil {
					return err
				}
				defer cl.Close()
				for i := 0; time.Now().Before(end); i++ {
					t := time.Now()
					if _, err := cl.Do(ctx, kv.Command{Op: op, Key: fmt.Sprintf("b%d", (id*31+i)%1000), Value: value}); err != nil {
						return err
					}
					if done := time.Now(); t.After(start) && done.Before(end) {
						took = append(took, done.Sub(t))
					}
				}
				return nil
			}()
			mu.Lock()
			defer mu.Unlock()
			all = append(all, took...)
			if err != nil {
				firstErr = err
			}
		})
	}
	wg.Wait()
	if firstErr != nil {
		return Throughput{}, firstErr
	}
	slices.Sort(all)
	name := "write"
	if op == kv.OpGet {
		name = "read"
	}
	return Throughput{Nodes: c.N, Op: name, Clients: clients, Seconds: length.Seconds(),
		PerSecond: float64(len(all)) / length.Seconds(), P50: ms(quantile(all, 0.5)), P99: ms(quantile(all, 0.99))}, nil
}

// failover kills the leader again and again while one client writes in a loop.
// Each trial is the time between the last write confirmed before the kill took
// effect and the first one confirmed after it.
func failover(ctx context.Context, c *Cluster, trials int) (Failover, error) {
	cl, err := kv.NewClient(c.Direct(), transport.DialOptions()...)
	if err != nil {
		return Failover{}, err
	}
	defer cl.Close()
	cl.Attempt = 100 * time.Millisecond

	wctx, stop := context.WithCancel(ctx)
	defer stop()
	var mu sync.Mutex
	var gap time.Duration // longest time between two confirmed writes
	done := make(chan struct{})
	go func() {
		defer close(done)
		last := time.Now()
		for i := 0; wctx.Err() == nil; i++ {
			if _, err := cl.Put(wctx, "failover", fmt.Sprint(i)); err != nil {
				return
			}
			now := time.Now()
			mu.Lock()
			gap = max(gap, now.Sub(last))
			mu.Unlock()
			last = now
			time.Sleep(time.Millisecond)
		}
	}()
	f := Failover{Nodes: c.N, Trials: trials}
	var gaps []time.Duration
	for range trials {
		leader, err := c.WaitLeader(ctx)
		if err != nil {
			return f, err
		}
		time.Sleep(time.Duration(rand.IntN(200)) * time.Millisecond) // any point between heartbeats
		mu.Lock()
		gap = 0
		mu.Unlock()
		if err := c.Kill(leader); err != nil {
			return f, err
		}
		time.Sleep(50 * time.Millisecond)
		if _, err := c.WaitLeader(ctx); err != nil {
			return f, err
		}
		time.Sleep(300 * time.Millisecond) // long enough for the first write after it
		mu.Lock()
		gaps = append(gaps, gap)
		mu.Unlock()
		if err := c.Start(leader); err != nil {
			return f, err
		}
		if err := c.WaitCaughtUp(ctx); err != nil {
			return f, err
		}
	}
	stop()
	<-done
	for _, g := range gaps {
		f.All = append(f.All, int(g.Milliseconds()))
	}
	slices.Sort(gaps)
	f.P50, f.P99 = ms(quantile(gaps, 0.5)), ms(quantile(gaps, 0.99))
	f.Min, f.Max = ms(gaps[0]), ms(gaps[len(gaps)-1])
	return f, nil
}

func machine() string {
	cpu := "unknown CPU"
	if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
		for line := range strings.Lines(string(b)) {
			if name, ok := strings.CutPrefix(line, "model name"); ok {
				cpu = strings.TrimSpace(strings.TrimLeft(name, "\t :"))
				break
			}
		}
	}
	return fmt.Sprintf("%s, %d cores, %s/%s", cpu, runtime.NumCPU(), runtime.GOOS, runtime.GOARCH)
}
