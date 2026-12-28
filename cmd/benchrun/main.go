// Command benchrun measures failover time and throughput at 3 and 5 servers.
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
	out := flag.String("out", "results/bench.json", "where to write the results")
	trials := flag.Int("trials", 100, "leader kills per cluster size")
	load := flag.Duration("load", 10*time.Second, "length of each throughput run")
	version := flag.String("version", "", "name of the code under test")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := chaos.RunBench(ctx, *version, *out, *trials, *load); err != nil {
		fmt.Fprintln(os.Stderr, "benchrun:", err)
		os.Exit(1)
	}
}
