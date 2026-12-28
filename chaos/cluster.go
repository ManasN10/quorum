package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/proto/kvpb"
	"github.com/ManasN10/quorum/transport"
)

const (
	composeFile = "deploy/compose.yaml"
	proxyAPI    = "http://127.0.0.1:21700"
)

// Cluster drives the containers of deploy/compose.yaml.
type Cluster struct {
	N     int
	Env   []string // extra settings for Compose
	admin *kv.Client
}

func run(env []string, name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, out)
	}
	return nil
}

func (c *Cluster) compose(args ...string) error {
	env := append([]string{fmt.Sprintf("QUORUM_NODES=%d", c.N)}, c.Env...)
	return run(env, "docker", append([]string{"compose", "-f", composeFile}, args...)...)
}

func container(i int) string { return fmt.Sprintf("quorum-n%d", i) }

// Up starts a fresh cluster of c.N servers with empty disks.
func (c *Cluster) Up(ctx context.Context) error {
	if err := c.Down(); err != nil {
		return err
	}
	args := []string{"up", "-d", "proxy"}
	for i := 1; i <= c.N; i++ {
		args = append(args, fmt.Sprintf("n%d", i))
	}
	if err := c.compose(args...); err != nil {
		return err
	}
	var err error
	if c.admin, err = kv.NewClient(c.Direct(), transport.DialOptions()...); err != nil {
		return err
	}
	_, err = c.WaitLeader(ctx)
	return err
}

// Down removes this project's containers and their disks.
func (c *Cluster) Down() error {
	if c.admin != nil {
		c.admin.Close()
		c.admin = nil
	}
	return c.compose("--profile", "metrics", "down", "-v", "-t", "1")
}

// Direct lists the servers' own ports, which no fault touches.
func (c *Cluster) Direct() []string { return c.addrs(21700) }

// Proxied lists the ports that go through Toxiproxy.
func (c *Cluster) Proxied() []string { return c.addrs(21710) }

func (c *Cluster) addrs(base int) []string {
	var out []string
	for i := 1; i <= c.N; i++ {
		out = append(out, fmt.Sprintf("127.0.0.1:%d", base+i))
	}
	return out
}

// Kill stops a server with SIGKILL.
func (c *Cluster) Kill(i int) error { return run(nil, "docker", "kill", container(i)) }

// Start boots a killed server on the disk it had.
func (c *Cluster) Start(i int) error { return run(nil, "docker", "start", container(i)) }

// Pause freezes a server's process.
func (c *Cluster) Pause(i int) error { return run(nil, "docker", "pause", container(i)) }

// Resume lets a frozen server go on.
func (c *Cluster) Resume(i int) error { return run(nil, "docker", "unpause", container(i)) }

// Statuses asks every server. The entry of one that is down is nil.
func (c *Cluster) Statuses(ctx context.Context) []*kvpb.StatusResp { return c.admin.Statuses(ctx) }

// Leader is the number of the server that leads the newest term, or 0.
func (c *Cluster) Leader(ctx context.Context) int {
	best, term := 0, uint64(0)
	for i, st := range c.Statuses(ctx) {
		if st != nil && st.State == "leader" && st.Term > term {
			best, term = i+1, st.Term
		}
	}
	return best
}

// WaitLeader waits until some server leads.
func (c *Cluster) WaitLeader(ctx context.Context) (int, error) {
	for {
		if l := c.Leader(ctx); l != 0 {
			return l, nil
		}
		select {
		case <-ctx.Done():
			return 0, fmt.Errorf("no leader: %w", ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// WaitCaughtUp waits until every server has applied what is committed now.
func (c *Cluster) WaitCaughtUp(ctx context.Context) error {
	var goal uint64
	for {
		all, highest := true, uint64(0)
		for _, st := range c.Statuses(ctx) {
			all = all && st != nil && goal > 0 && st.Applied >= goal
			if st != nil {
				highest = max(highest, st.Commit)
			}
		}
		if all {
			return nil
		}
		if goal == 0 {
			goal = highest
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("not every server caught up to entry %d: %w", goal, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// Toxic is one fault on one proxied connection. Upstream is the direction of
// requests, downstream that of answers.
type Toxic struct {
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Stream     string         `json:"stream"`
	Attributes map[string]int `json:"attributes"`
}

// Hole swallows everything in one direction.
func Hole(stream string) Toxic {
	return Toxic{Name: "hole-" + stream, Type: "timeout", Stream: stream, Attributes: map[string]int{"timeout": 0}}
}

// Slow delays one direction by delay plus or minus jitter milliseconds.
func Slow(stream string, delay, jitter int) Toxic {
	return Toxic{Name: "slow-" + stream, Type: "latency", Stream: stream, Attributes: map[string]int{"latency": delay, "jitter": jitter}}
}

// Link is the proxy for requests from server i to server j.
func Link(i, j int) string { return fmt.Sprintf("link-%d-%d", i, j) }

// ClientLink is the proxy for requests from clients to server i.
func ClientLink(i int) string { return fmt.Sprintf("client-%d", i) }

// Add puts a fault on a proxy.
func (c *Cluster) Add(proxy string, t Toxic) error {
	b, err := json.Marshal(t)
	if err != nil {
		return err
	}
	return post(proxyAPI+"/proxies/"+proxy+"/toxics", b)
}

// HealNetwork removes every network fault.
func (c *Cluster) HealNetwork() error { return post(proxyAPI+"/reset", nil) }

func post(url string, body []byte) error {
	resp, err := http.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("toxiproxy: %s: %s", url, resp.Status)
	}
	return nil
}
