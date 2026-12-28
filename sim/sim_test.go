package sim

import (
	"bufio"
	"bytes"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// seeds is how many runs `go test` does. SIM_SEEDS changes it.
func seeds(t *testing.T) uint64 {
	if s := os.Getenv("SIM_SEEDS"); s != "" {
		n, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	return 200
}

func TestSeeds(t *testing.T) {
	total, failed := RunMany(1, seeds(t), runtime.GOMAXPROCS(0))
	for _, f := range failed {
		t.Errorf("seed %d: %v (replay with: make sim SEED=%d)", f.Seed, f.Violation, f.Seed)
	}
	if total.CheckerTimeouts > 0 {
		t.Errorf("%d histories were too long to check", total.CheckerTimeouts)
	}
	t.Logf("%+v", total)
	if total.Elections == 0 || total.Crashes == 0 || total.LostSyncs == 0 || total.Repeats == 0 ||
		total.SnapshotsInstalled == 0 || total.Conflicts == 0 || total.CaughtUpAfterHeal == 0 {
		t.Errorf("some faults never happened: %+v", total)
	}
}

func TestReplayIsExact(t *testing.T) {
	var wg sync.WaitGroup
	for seed := range uint64(10) {
		wg.Go(func() {
			var a, b bytes.Buffer
			r1, r2 := Run(seed, &a), Run(seed, &b)
			if r1.Hash != r2.Hash || !bytes.Equal(a.Bytes(), b.Bytes()) {
				t.Errorf("seed %d: two runs differ", seed)
			}
			if r3 := Run(seed, nil); r3.Hash != r1.Hash {
				t.Errorf("seed %d: printing the trace changed the run", seed)
			}
		})
	}
	wg.Wait()
}

func TestRegressions(t *testing.T) {
	f, err := os.Open("regressions.txt")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for sc := bufio.NewScanner(f); sc.Scan(); {
		line, _, _ := strings.Cut(sc.Text(), "#")
		if line = strings.TrimSpace(line); line == "" {
			continue
		}
		seed, err := strconv.ParseUint(line, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		if r := Run(seed, nil); r.Violation != nil {
			t.Errorf("seed %d fails again: %v", seed, r.Violation)
		}
	}
}
