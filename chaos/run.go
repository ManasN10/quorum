package chaos

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"time"

	"github.com/anishathalye/porcupine"
)

// Segment is one stretch of chaos with its own keys and its own verdict.
type Segment struct {
	Start              time.Time      `json:"start"`
	Seed               uint64         `json:"seed"`
	Seconds            float64        `json:"seconds"`
	Requests           int            `json:"requests"`
	Unknown            int            `json:"unanswered"`
	Attempts           int            `json:"attempts"`
	Keys               int            `json:"keys"`
	Faults             map[string]int `json:"faults"`
	Terms              uint64         `json:"terms"`
	SnapshotsInstalled uint64         `json:"snapshots_installed"`
	CatchUpSeconds     float64        `json:"catch_up_seconds"` // after the last repair, until all servers are level
	Verdict            string         `json:"verdict"`
	BadKey             string         `json:"bad_key,omitempty"`
}

// Report is the whole run so far. It is saved after every segment.
type Report struct {
	Version  string    `json:"version"`
	Nodes    int       `json:"nodes"`
	Minutes  float64   `json:"minutes_done"`
	Wanted   float64   `json:"minutes_wanted"`
	Clients  int       `json:"clients"`
	Verdict  string    `json:"verdict"` // Ok only if every segment is
	Segments []Segment `json:"segments"`
}

// Options for Run.
type Options struct {
	Version string
	Minutes float64
	Segment time.Duration
	Clients int
	State   string // file to save the report in and resume from
	DataDir string // histories go here
}

// Run breaks a five-server cluster for the wanted time, in segments, and
// checks each. It picks up a report of the same version where it stopped.
func Run(ctx context.Context, o Options) (Report, error) {
	r := Report{Version: o.Version, Nodes: 5, Clients: o.Clients}
	if b, err := os.ReadFile(o.State); err == nil {
		var old Report
		if err := json.Unmarshal(b, &old); err != nil {
			return r, err
		}
		if old.Version == r.Version && old.Clients == r.Clients {
			r = old
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return r, err
	}
	r.Wanted = o.Minutes
	if r.Minutes >= r.Wanted {
		return r, nil
	}

	c := &Cluster{N: r.Nodes, Env: []string{"QUORUM_SNAPSHOT_EVERY=1000"}}
	upCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	if err := c.Up(upCtx); err != nil {
		return r, err
	}
	defer c.Down()
	for r.Minutes < r.Wanted && ctx.Err() == nil {
		length := min(o.Segment, time.Duration((r.Wanted-r.Minutes)*float64(time.Minute))+time.Second)
		s, err := runSegment(ctx, c, o, length)
		if err != nil {
			return r, err
		}
		r.Segments = append(r.Segments, s)
		r.Minutes += s.Seconds / 60
		r.Verdict = string(porcupine.Ok)
		for _, s := range r.Segments {
			if s.Verdict != string(porcupine.Ok) {
				r.Verdict = s.Verdict
			}
		}
		if err := SaveJSON(o.State, r); err != nil {
			return r, err
		}
		fmt.Printf("%5.1f of %.0f min: %d requests, %d unanswered, %d terms, %d snapshots installed: %s\n",
			r.Minutes, r.Wanted, s.Requests, s.Unknown, s.Terms, s.SnapshotsInstalled, s.Verdict)
		if s.Verdict != string(porcupine.Ok) {
			return r, fmt.Errorf("segment from %s: %s on key %s", s.Start, s.Verdict, s.BadKey)
		}
	}
	return r, ctx.Err()
}

func runSegment(ctx context.Context, c *Cluster, o Options, length time.Duration) (Segment, error) {
	s := Segment{Start: time.Now().UTC().Truncate(time.Second), Seed: rand.Uint64(), Faults: map[string]int{}}
	name := fmt.Sprintf("%x", s.Start.Unix())
	ctx, cancel := context.WithTimeout(ctx, length)
	defer cancel()
	begin := time.Now()

	log, err := os.Create(filepath.Join(o.DataDir, name+".log"))
	if err != nil {
		return s, err
	}
	defer log.Close()
	nem := &Nemesis{C: c, Rng: rand.New(rand.NewPCG(s.Seed, 1)), Counts: s.Faults, Log: func(f string, args ...any) {
		fmt.Fprintf(log, "%8.3f %s\n", time.Since(begin).Seconds(), fmt.Sprintf(f, args...))
	}}
	nemDone := make(chan error, 1)
	go func() {
		err := nem.Run(ctx)
		if err != nil {
			cancel()
		}
		nemDone <- err
	}()
	watchDone := make(chan struct{})
	go func() { defer close(watchDone); s.watch(ctx, c) }()

	history, attempts, err := Workload{Addrs: c.Proxied(), Clients: o.Clients, Prefix: name, Seed: s.Seed}.Run(ctx)
	nerr := <-nemDone
	<-watchDone
	if err := errors.Join(err, nerr); err != nil {
		return s, err
	}
	s.Seconds = length.Seconds()
	s.Attempts = attempts

	level, cancel2 := context.WithTimeout(context.Background(), time.Minute)
	defer cancel2()
	repaired := time.Now()
	if err := c.WaitCaughtUp(level); err != nil {
		return s, err
	}
	s.CatchUpSeconds = time.Since(repaired).Seconds()

	if err := saveHistory(filepath.Join(o.DataDir, name+".json.gz"), history); err != nil {
		return s, err
	}
	v := Check(history, time.Minute)
	s.Requests, s.Unknown, s.Keys = v.Ops, v.Unknown, v.Keys
	s.Verdict, s.BadKey = string(v.Result), v.BadKey
	if v.Result == porcupine.Illegal {
		return s, errors.Join(v.Visualize(filepath.Join(o.DataDir, name+".html")))
	}
	return s, nil
}

// watch counts terms and installed snapshots while the cluster runs.
func (s *Segment) watch(ctx context.Context, c *Cluster) {
	var first, last uint64
	seen := make([]uint64, c.N)
	for ctx.Err() == nil {
		for i, st := range c.Statuses(ctx) {
			if st == nil {
				continue
			}
			if first == 0 {
				first = st.Term
			}
			last = max(last, st.Term)
			if st.SnapshotsInstalled < seen[i] {
				seen[i] = 0 // it restarted
			}
			s.SnapshotsInstalled += st.SnapshotsInstalled - seen[i]
			seen[i] = st.SnapshotsInstalled
		}
		select {
		case <-ctx.Done():
		case <-time.After(300 * time.Millisecond):
		}
	}
	s.Terms = last - first
}

func saveHistory(path string, h []Record) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	z := gzip.NewWriter(f)
	enc := json.NewEncoder(z)
	for _, r := range h {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return errors.Join(z.Close(), f.Sync())
}

// SaveJSON replaces a file in one step.
func SaveJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path+".tmp", append(b, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}
