package kv

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"time"

	pb "github.com/ManasN10/quorum/proto/kvpb"
	"google.golang.org/grpc"
)

// ErrUnknown means no answer came in time. A write may or may not have
// happened, or may still happen.
var ErrUnknown = errors.New("kv: no answer in time, the outcome is unknown")

// Client talks to a cluster. It finds the leader, and retries with the same
// request id, so a write runs at most once. It handles one request at a time.
type Client struct {
	// Attempt is how long to wait for one server before asking the next.
	Attempt time.Duration
	// Attempts counts every call made, retries included.
	Attempts int

	id     string
	seq    uint64
	conns  []*grpc.ClientConn
	rpc    []pb.KVClient
	target int
}

// NewClient connects to servers 1..n, given in order.
func NewClient(addrs []string, opts ...grpc.DialOption) (*Client, error) {
	c := &Client{Attempt: 500 * time.Millisecond, id: rand.Text()}
	for _, a := range addrs {
		conn, err := grpc.NewClient(a, opts...)
		if err != nil {
			c.Close()
			return nil, err
		}
		c.conns = append(c.conns, conn)
		c.rpc = append(c.rpc, pb.NewKVClient(conn))
	}
	return c, nil
}

// Close drops the connections.
func (c *Client) Close() {
	for _, conn := range c.conns {
		conn.Close()
	}
}

// Ask makes server i, counted from 0, the first to get the next request.
func (c *Client) Ask(i int) { c.target = i }

// Get reads a key.
func (c *Client) Get(ctx context.Context, key string) (Result, error) {
	return c.Do(ctx, Command{Op: OpGet, Key: key})
}

// Put writes a key and returns what it held before.
func (c *Client) Put(ctx context.Context, key, value string) (Result, error) {
	return c.Do(ctx, Command{Op: OpPut, Key: key, Value: value})
}

// Do sends one request until a server answers it or ctx ends. The client id
// and sequence number are filled in.
func (c *Client) Do(ctx context.Context, cmd Command) (Result, error) {
	if cmd.Op != OpGet {
		c.seq++
		cmd.Client, cmd.Seq = c.id, c.seq
	}
	for {
		res, st, leader, err := c.try(ctx, cmd)
		if err == nil && st == StatusOK {
			return res, nil
		}
		if err == nil && st == StatusOutdated {
			return Result{}, fmt.Errorf("kv: server says request %d is outdated", cmd.Seq)
		}
		if leader > 0 && leader <= len(c.rpc) && leader-1 != c.target {
			c.target = leader - 1
			if ctx.Err() == nil {
				continue
			}
		}
		c.target = (c.target + 1) % len(c.rpc)
		select {
		case <-ctx.Done():
			return Result{}, ErrUnknown
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (c *Client) try(ctx context.Context, cmd Command) (Result, Status, int, error) {
	c.Attempts++
	ctx, cancel := context.WithTimeout(ctx, c.Attempt)
	defer cancel()
	rpc, id := c.rpc[c.target], &pb.RequestId{ClientId: cmd.Client, Seq: cmd.Seq}
	switch cmd.Op {
	case OpGet:
		r, err := rpc.Get(ctx, &pb.GetReq{Key: cmd.Key})
		return Result{OK: true, Found: r.GetFound(), Value: r.GetValue()}, Status(r.GetCode()), int(r.GetLeader()), err
	case OpPut:
		r, err := rpc.Put(ctx, &pb.PutReq{Id: id, Key: cmd.Key, Value: cmd.Value})
		return Result{OK: true, Found: r.GetHadValue(), Value: r.GetOldValue()}, Status(r.GetCode()), int(r.GetLeader()), err
	default:
		r, err := rpc.CompareAndSwap(ctx, &pb.CasReq{Id: id, Key: cmd.Key, Expect: cmd.Expect, Value: cmd.Value, ExpectAbsent: cmd.Absent})
		return Result{OK: r.GetSwapped(), Found: r.GetHadValue(), Value: r.GetOldValue()}, Status(r.GetCode()), int(r.GetLeader()), err
	}
}

// Statuses asks every server how it is. A server that does not answer is nil.
func (c *Client) Statuses(ctx context.Context) []*pb.StatusResp {
	out := make([]*pb.StatusResp, len(c.rpc))
	for i, rpc := range c.rpc {
		ctx, cancel := context.WithTimeout(ctx, c.Attempt)
		if st, err := rpc.Status(ctx, &pb.StatusReq{}); err == nil {
			out[i] = st
		}
		cancel()
	}
	return out
}
