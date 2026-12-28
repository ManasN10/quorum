package transport_test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/proto/kvpb"
	"github.com/ManasN10/quorum/proto/raftpb"
	"github.com/ManasN10/quorum/raft"
	"github.com/ManasN10/quorum/storage"
	"github.com/ManasN10/quorum/transport"
	"google.golang.org/grpc"
)

// member is one real server: real disk, real gRPC, in this process.
type member struct {
	id    raft.NodeID
	dir   string
	addrs map[raft.NodeID]string
	stop  func()
}

func (m *member) start(t *testing.T) {
	t.Helper()
	lis, err := net.Listen("tcp", m.addrs[m.id])
	if err != nil {
		t.Fatal(err)
	}
	store, st, err := storage.Open(m.dir)
	if err != nil {
		t.Fatal(err)
	}
	ids := []raft.NodeID{1, 2, 3}
	rep, err := kv.NewReplica(raft.Config{ID: m.id, Peers: ids, ElectionTicks: 20, HeartbeatTicks: 4,
		MaxEntries: 64, Seed: uint64(time.Now().UnixNano())}, st.Hard, st.Snapshot, st.Entries, 50)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var srv *kv.Server
	peers, err := transport.NewClient(ctx, m.id, m.addrs, func(x *raft.Message) { srv.Deliver(x) })
	if err != nil {
		t.Fatal(err)
	}
	srv = kv.NewServer(kv.ServerConfig{Replica: rep, Store: store, Tick: 10 * time.Millisecond, Send: peers.Send})
	g := grpc.NewServer()
	raftpb.RegisterRaftServer(g, &transport.Server{Self: m.id, Peers: ids, Handle: srv.HandleRaft})
	kvpb.RegisterKVServer(g, srv)
	go g.Serve(lis)
	done := make(chan struct{})
	go func() { defer close(done); srv.Run(ctx) }()
	m.stop = func() {
		cancel()
		<-done
		g.Stop()
		peers.Close()
		store.Close()
	}
}

func TestRealServersReplicateFailOverAndCatchUp(t *testing.T) {
	addrs := map[raft.NodeID]string{}
	var list []string
	for id := raft.NodeID(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		addrs[id] = l.Addr().String()
		list = append(list, addrs[id])
		l.Close()
	}
	var ms []*member
	for id := raft.NodeID(1); id <= 3; id++ {
		m := &member{id: id, dir: t.TempDir(), addrs: addrs}
		m.start(t)
		defer func() { m.stop() }()
		ms = append(ms, m)
	}
	c, err := kv.NewClient(list, transport.DialOptions()...)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	put := func(i int) {
		t.Helper()
		if _, err := c.Put(ctx, fmt.Sprintf("k%d", i%7), fmt.Sprint(i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	leader := func() int {
		for {
			for i, st := range c.Statuses(ctx) {
				if st != nil && st.State == "leader" {
					return i
				}
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	for i := range 20 {
		put(i)
	}

	old := leader()
	ms[old].stop()
	for i := 20; i < 200; i++ { // past several snapshots
		put(i)
	}
	ms[old].start(t)
	for {
		st := c.Statuses(ctx)
		if st[old] != nil && st[old].Applied >= 200 && st[old].SnapshotIndex > 0 {
			break
		}
		if ctx.Err() != nil {
			t.Fatalf("server %d did not catch up: %+v", old+1, st)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Everything stops and comes back from disk.
	for _, m := range ms {
		m.stop()
	}
	for _, m := range ms {
		m.start(t)
	}
	for k := range 7 {
		r, err := c.Get(ctx, fmt.Sprintf("k%d", k))
		want := 0
		for i := range 200 {
			if i%7 == k {
				want = i
			}
		}
		if err != nil || r.Value != fmt.Sprint(want) {
			t.Fatalf("k%d = %q, %v, want %d", k, r.Value, err, want)
		}
	}
	if _, err := c.Do(ctx, kv.Command{Op: kv.OpCAS, Key: "k0", Expect: "196", Value: "new"}); err != nil {
		t.Fatal(err)
	}
	if r, err := c.Get(ctx, "k0"); err != nil || r.Value != "new" {
		t.Fatalf("after the swap: %+v, %v", r, err)
	}
}
