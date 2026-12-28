// Command quorumctl talks to the cluster from deploy/compose.yaml.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/transport"
)

const usage = `usage:
  quorumctl get KEY
  quorumctl put KEY VALUE
  quorumctl cas KEY EXPECT VALUE    write only if KEY holds EXPECT
  quorumctl status
QUORUM_SERVERS lists the servers in order. Default: 127.0.0.1:21701 to 21705.`

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	servers := os.Getenv("QUORUM_SERVERS")
	if servers == "" {
		servers = "127.0.0.1:21701,127.0.0.1:21702,127.0.0.1:21703,127.0.0.1:21704,127.0.0.1:21705"
	}
	c, err := kv.NewClient(strings.Split(servers, ","), transport.DialOptions()...)
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch {
	case len(args) == 2 && args[0] == "get":
		r, err := c.Get(ctx, args[1])
		if err != nil {
			return err
		}
		if !r.Found {
			return errors.New("(no such key)")
		}
		fmt.Println(r.Value)
	case len(args) == 3 && args[0] == "put":
		if _, err := c.Put(ctx, args[1], args[2]); err != nil {
			return err
		}
		fmt.Println("ok")
	case len(args) == 4 && args[0] == "cas":
		r, err := c.Do(ctx, kv.Command{Op: kv.OpCAS, Key: args[1], Expect: args[2], Value: args[3]})
		if err != nil {
			return err
		}
		if !r.OK {
			return fmt.Errorf("not written: the key holds %q", r.Value)
		}
		fmt.Println("ok")
	case len(args) == 1 && args[0] == "status":
		fmt.Printf("%-7s %-14s %6s %10s %10s %10s\n", "server", "state", "term", "committed", "applied", "snapshot")
		for i, st := range c.Statuses(ctx) {
			if st == nil {
				fmt.Printf("%-7d down\n", i+1)
				continue
			}
			fmt.Printf("%-7d %-14s %6d %10d %10d %10d\n", i+1, st.State, st.Term, st.Commit, st.Applied, st.SnapshotIndex)
		}
	default:
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}
	return nil
}
