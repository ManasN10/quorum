// Command report copies measured numbers from results/ into README.md and
// docs/RESULTS.md, between markers. With -check it only says whether they
// match, so no number in those files can drift from its source.
package main

import (
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/ManasN10/quorum/chaos"
	"github.com/ManasN10/quorum/sim"
)

type simReport struct {
	Version string    `json:"version"`
	Done    uint64    `json:"seeds_done"`
	Failed  []any     `json:"failed"`
	Stats   sim.Stats `json:"stats"`
	Seconds float64   `json:"seconds"`
	Cores   int       `json:"cores"`
}

func main() {
	check := flag.Bool("check", false, "only compare")
	flag.Parse()
	if err := run(*check); err != nil {
		fmt.Fprintln(os.Stderr, "report:", err)
		os.Exit(1)
	}
}

func run(check bool) error {
	var s simReport
	var c chaos.Report
	var b chaos.Bench
	for path, v := range map[string]any{"results/sim.json": &s, "results/chaos.json": &c, "results/bench.json": &b} {
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if err := json.Unmarshal(raw, v); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	mutants, err := readMutants()
	if err != nil {
		return err
	}
	if len(s.Failed) > 0 || s.Stats.CheckerTimeouts > 0 || c.Verdict != "Ok" || c.Minutes < 60 {
		return fmt.Errorf("the saved runs are not clean and complete: %d failed seeds, chaos %q after %.0f minutes", len(s.Failed), c.Verdict, c.Minutes)
	}
	if c.Version != b.Version {
		return fmt.Errorf("chaos ran on code %s but the benchmark on %s", c.Version, b.Version)
	}
	blocks := map[string]string{"headline": headline(s, c, b), "numbers": numbers(b), "sim": simTable(s), "chaos": chaosTable(c), "mutants": mutants}
	for _, path := range []string{"README.md", "docs/RESULTS.md"} {
		if err := fill(path, blocks, check); err != nil {
			return err
		}
	}
	return nil
}

// commas writes 1234567 as 1,234,567.
func commas[T int | uint64 | float64](v T) string {
	s := fmt.Sprintf("%.0f", float64(v))
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

type chaosSum struct {
	requests, unknown, attempts, faults int
	terms, snaps                        uint64
	catchUp                             float64
	byFault                             map[string]int
}

func sum(c chaos.Report) chaosSum {
	t := chaosSum{byFault: map[string]int{}}
	for _, s := range c.Segments {
		t.requests += s.Requests
		t.unknown += s.Unknown
		t.attempts += s.Attempts
		t.terms += s.Terms
		t.snaps += s.SnapshotsInstalled
		t.catchUp = max(t.catchUp, s.CatchUpSeconds)
		for k, n := range s.Faults {
			t.byFault[k] += n
			t.faults += n
		}
	}
	return t
}

func headline(s simReport, c chaos.Report, b chaos.Bench) string {
	t := sum(c)
	var f []string
	for _, x := range b.Failover {
		f = append(f, fmt.Sprintf("%.0f ms p50 and %.0f ms p99 with %d servers", x.P50, x.P99, x.Nodes))
	}
	return fmt.Sprintf(`- **%s simulated runs, no violation.** Raft's five safety properties were checked after each of %s million steps, through %s crashes.
- **%.0f minutes of faults on real containers, no impossible answer.** %s faults, %s client requests, and Porcupine found a legal order for all of them.
- **Failover: %s.** That is how long writes stopped after the leader was killed, with election timeouts of %s ms, over %d kills each.`,
		commas(s.Done), commas(float64(s.Stats.Steps)/1e6), commas(s.Stats.Crashes),
		c.Minutes, commas(t.faults), commas(t.requests),
		strings.Join(f, ", "), b.ElectionMS, b.Failover[0].Trials)
}

func numbers(b chaos.Bench) string {
	var o strings.Builder
	fmt.Fprintf(&o, "Machine: %s. Election timeout: %s ms.\n\n", b.Machine, b.ElectionMS)
	o.WriteString("| Servers | Leader kills | Writes stopped, p50 | p99 | Shortest | Longest |\n|---|---|---|---|---|---|\n")
	for _, f := range b.Failover {
		fmt.Fprintf(&o, "| %d | %d | %.0f ms | %.0f ms | %.0f ms | %.0f ms |\n", f.Nodes, f.Trials, f.P50, f.P99, f.Min, f.Max)
	}
	o.WriteString("\n| Servers | Request | Clients | Per second | p50 | p99 |\n|---|---|---|---|---|---|\n")
	for _, t := range b.Throughput {
		fmt.Fprintf(&o, "| %d | %s | %d | %s | %.1f ms | %.1f ms |\n", t.Nodes, t.Op, t.Clients, commas(t.PerSecond), t.P50, t.P99)
	}
	return strings.TrimSpace(o.String())
}

func simTable(s simReport) string {
	row := func(name string, v string) string { return "| " + name + " | " + v + " |\n" }
	return strings.TrimSpace("| Simulated | Count |\n|---|---|\n" +
		row("Seeds, all clean", commas(s.Done)) +
		row("Raft steps, each followed by the checks", commas(s.Stats.Steps)) +
		row("Terms with a leader", commas(s.Stats.Elections)) +
		row("Committed entries", commas(s.Stats.Commits)) +
		row("Crashes", commas(s.Stats.Crashes)) +
		row("Crashes that lost unsynced writes", commas(s.Stats.LostSyncs)) +
		row("Frozen processes", commas(s.Stats.Pauses)) +
		row("Follower logs partly overwritten", commas(s.Stats.Conflicts)) +
		row("Snapshots installed from a leader", commas(s.Stats.SnapshotsInstalled)) +
		row("Servers 20 or more entries behind at the end of the faults, all caught up", commas(s.Stats.CaughtUpAfterHeal)) +
		row("Client requests", commas(s.Stats.Ops)) +
		row("Repeats answered without running again, counted on every server", commas(s.Stats.Repeats)) +
		row("Time", fmt.Sprintf("%.0f s on %d cores", s.Seconds, s.Cores)))
}

func chaosTable(c chaos.Report) string {
	t := sum(c)
	var o strings.Builder
	fmt.Fprintf(&o, "%.0f minutes in %d segments, %d servers, %d clients. Porcupine: **%s** for every segment.\n\n| Real containers | Count |\n|---|---|\n", c.Minutes, len(c.Segments), c.Nodes, c.Clients, c.Verdict)
	fmt.Fprintf(&o, "| Client requests | %s |\n| Requests that never got an answer | %s |\n| Calls made for them, retries included | %s |\n", commas(t.requests), commas(t.unknown), commas(t.attempts))
	fmt.Fprintf(&o, "| New terms | %s |\n| Snapshots installed from a leader | %s |\n| Longest time to level after a segment | %.1f s |\n", commas(t.terms), commas(t.snaps), t.catchUp)
	for _, k := range []string{"kill leader", "kill two servers", "kill every server", "freeze leader", "cut off leader", "split in two", "one-way cuts", "slow links", "drop replies to clients"} {
		fmt.Fprintf(&o, "| Fault: %s | %d |\n", k, t.byFault[k])
	}
	return strings.TrimSpace(o.String())
}

func readMutants() (string, error) {
	f, err := os.Open("results/mutants.csv")
	if err != nil {
		return "", err
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return "", err
	}
	var o strings.Builder
	o.WriteString("| Planted bug | Found | First failing seed | Broken rule |\n|---|---|---|---|\n")
	for _, r := range rows[1:] {
		if r[2] != "yes" {
			return "", fmt.Errorf("planted bug %s was not found", r[0])
		}
		fmt.Fprintf(&o, "| %s | %s | %s | %s |\n", r[0], r[2], r[3], r[4])
	}
	return strings.TrimSpace(o.String()), nil
}

// fill replaces what stands between <!-- name --> and <!-- /name -->.
func fill(path string, blocks map[string]string, check bool) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	text := string(raw)
	for name, body := range blocks {
		open, end := "<!-- "+name+" -->\n", "<!-- /"+name+" -->"
		before, rest, ok := strings.Cut(text, open)
		if !ok {
			continue
		}
		_, after, ok := strings.Cut(rest, end)
		if !ok {
			return fmt.Errorf("%s: %s is not closed", path, name)
		}
		text = before + open + body + "\n" + end + after
	}
	if text == string(raw) {
		return nil
	}
	if check {
		return fmt.Errorf("%s does not match results/: run make report", path)
	}
	return os.WriteFile(path, []byte(text), 0o644)
}
