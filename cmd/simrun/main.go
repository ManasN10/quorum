// Command simrun plays simulator seeds: many in parallel, or one with a trace.
package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"runtime"
	"slices"
	"time"

	"github.com/ManasN10/quorum/sim"
)

// progress is saved after every chunk, so a long run survives being stopped.
type progress struct {
	Version string    `json:"version"` // the code that was tested
	First   uint64    `json:"first_seed"`
	Done    uint64    `json:"seeds_done"`
	Target  uint64    `json:"seeds_wanted"`
	Failed  []failure `json:"failed"`
	Stats   sim.Stats `json:"stats"`
	Seconds float64   `json:"seconds"`
	Cores   int       `json:"cores"`
	Updated time.Time `json:"updated"`
}

type failure struct {
	Seed uint64 `json:"seed"`
	Rule string `json:"rule"`
	Why  string `json:"why"`
}

func main() {
	seed := flag.Uint64("seed", 0, "replay this one seed and print its trace")
	quiet := flag.Bool("quiet", false, "with -seed: print only the hash and the outcome")
	count := flag.Uint64("seeds", 2000, "how many seeds to play")
	first := flag.Uint64("first", 1, "first seed")
	state := flag.String("state", "", "file to save progress in and resume from")
	version := flag.String("version", "", "name of the code under test; a saved run of another version is not resumed")
	stop := flag.Bool("stop-on-failure", false, "stop at the first chunk with a failure")
	summary := flag.Bool("summary", false, "print one tab-separated line: verdict, seeds, first failing seed, rule")
	flag.Parse()

	if *seed != 0 {
		os.Exit(replay(*seed, *quiet))
	}

	p := progress{Version: *version, First: *first, Target: *count, Cores: runtime.GOMAXPROCS(0)}
	if *state != "" {
		if old, err := load(*state); err != nil {
			fatal(err)
		} else if old != nil && old.Version == p.Version && old.First == p.First {
			old.Target = p.Target
			p = *old
		}
	}
	const chunk = 1000
	for p.Done < p.Target && (!*stop || len(p.Failed) == 0) {
		n := min(chunk, p.Target-p.Done)
		start := time.Now()
		stats, failed := sim.RunMany(p.First+p.Done, n, p.Cores)
		p.Seconds += time.Since(start).Seconds()
		p.Done += n
		p.Stats.Add(stats)
		for _, f := range failed {
			v := failure{Seed: f.Seed, Why: f.Violation.Error()}
			if sv, ok := errors.AsType[sim.Violation](f.Violation); ok {
				v.Rule = sv.Rule
			}
			p.Failed = append(p.Failed, v)
		}
		p.Updated = time.Now().UTC().Truncate(time.Second)
		if *state != "" {
			if err := save(*state, p); err != nil {
				fatal(err)
			}
		}
		if !*summary {
			fmt.Printf("%d of %d seeds, %d failed\n", p.Done, p.Target, len(p.Failed))
		}
	}
	slices.SortFunc(p.Failed, func(a, b failure) int { return cmp.Compare(a.Seed, b.Seed) })
	if *summary {
		if len(p.Failed) > 0 {
			fmt.Printf("FAILED\t%d\t%d\t%s\n", p.Done, p.Failed[0].Seed, p.Failed[0].Rule)
			os.Exit(1)
		}
		fmt.Printf("CLEAN\t%d\t\t\n", p.Done)
		return
	}
	for _, f := range p.Failed {
		fmt.Printf("FAILED seed %d: %s\n  replay: make sim SEED=%d\n", f.Seed, f.Why, f.Seed)
	}
	if p.Stats.CheckerTimeouts > 0 {
		fmt.Printf("%d histories were too long to check, which is not a pass\n", p.Stats.CheckerTimeouts)
	}
	fmt.Printf("%d steps, %d elections, %d crashes, %d committed entries, %d client requests\n",
		p.Stats.Steps, p.Stats.Elections, p.Stats.Crashes, p.Stats.Commits, p.Stats.Ops)
	if len(p.Failed) > 0 || p.Stats.CheckerTimeouts > 0 {
		os.Exit(1)
	}
	fmt.Printf("CLEAN: %d seeds held every property after every step\n", p.Done)
}

// replay plays one seed twice and compares the hashes.
func replay(seed uint64, quiet bool) int {
	var r sim.Result
	if quiet {
		r = sim.Run(seed, nil)
	} else {
		r = sim.Run(seed, os.Stdout)
	}
	again := sim.Run(seed, nil)
	fmt.Printf("seed %d\ntrace hash  %s\nreplay hash %s\n", seed, r.Hash, again.Hash)
	if r.Hash != again.Hash {
		fmt.Println("REPLAY DIFFERS")
		return 2
	}
	if r.Violation != nil {
		fmt.Printf("FAILED: %v\n", r.Violation)
		return 1
	}
	fmt.Printf("CLEAN: %+v\n", r.Stats)
	return 0
}

func load(path string) (*progress, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var p progress
	return &p, json.Unmarshal(b, &p)
}

func save(path string, p progress) error {
	b, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path+".tmp", append(b, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "simrun:", err)
	os.Exit(1)
}
