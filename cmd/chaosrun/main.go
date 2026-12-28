// Command chaosrun breaks a real five-server cluster while clients use it, and
// checks that every answer they got was possible.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"time"

	"github.com/ManasN10/quorum/chaos"
)

func main() {
	o := chaos.Options{}
	flag.Float64Var(&o.Minutes, "minutes", 60, "how long to break things, in total")
	flag.DurationVar(&o.Segment, "segment", 5*time.Minute, "length of one checked and saved stretch")
	flag.IntVar(&o.Clients, "clients", 10, "clients at the same time")
	flag.StringVar(&o.State, "state", "data/chaos.json", "report to write, and to resume from")
	flag.StringVar(&o.DataDir, "data", "data/chaos", "where histories go")
	flag.StringVar(&o.Version, "version", "", "name of the code under test; a report of another version is not resumed")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := os.MkdirAll(o.DataDir, 0o755); err != nil {
		fmt.Fprintln(os.Stderr, "chaosrun:", err)
		os.Exit(1)
	}
	r, err := chaos.Run(ctx, o)
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaosrun:", err)
		os.Exit(1)
	}
	fmt.Printf("%.0f minutes of chaos, Porcupine says: %s\n", r.Minutes, r.Verdict)
}
