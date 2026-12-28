// Command quorumd is one server of the cluster.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/proto/kvpb"
	"github.com/ManasN10/quorum/proto/raftpb"
	"github.com/ManasN10/quorum/raft"
	"github.com/ManasN10/quorum/storage"
	"github.com/ManasN10/quorum/transport"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
)

const tick = 10 * time.Millisecond

type config struct {
	id        raft.NodeID
	peers     map[raft.NodeID]string
	dir       string
	election  time.Duration // shortest timeout; the longest is twice this
	snapEvery uint64
}

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("server stopped", "err", err)
		os.Exit(1)
	}
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func loadConfig() (c config, err error) {
	id, err := strconv.ParseUint(os.Getenv("QUORUM_ID"), 10, 64)
	if err != nil || id == 0 {
		return c, fmt.Errorf("QUORUM_ID must be a number from 1, not %q", os.Getenv("QUORUM_ID"))
	}
	c.id, c.dir, c.peers = raft.NodeID(id), env("QUORUM_DATA", "/data"), map[raft.NodeID]string{}

	// QUORUM_NODES makes a smaller cluster out of the same peer list.
	limit, err := strconv.ParseUint(env("QUORUM_NODES", "1000"), 10, 64)
	if err != nil {
		return c, fmt.Errorf("QUORUM_NODES: %w", err)
	}
	for _, p := range strings.Split(os.Getenv("QUORUM_PEERS"), ",") {
		k, addr, ok := strings.Cut(p, "=")
		n, err := strconv.ParseUint(k, 10, 64)
		if !ok || err != nil || n == 0 {
			return c, fmt.Errorf("QUORUM_PEERS must look like 1=host:port,2=host:port, not %q", p)
		}
		if n <= limit {
			c.peers[raft.NodeID(n)] = addr
		}
	}
	if c.peers[c.id] == "" {
		return c, fmt.Errorf("QUORUM_PEERS does not list server %d", c.id)
	}

	lo, hi, _ := strings.Cut(env("QUORUM_ELECTION_MS", "300-600"), "-")
	a, err1 := strconv.Atoi(lo)
	b, err2 := strconv.Atoi(hi)
	if err1 != nil || err2 != nil || a < 100 || b != 2*a {
		return c, fmt.Errorf("QUORUM_ELECTION_MS must be a range from x to 2x with x at least 100, such as 300-600")
	}
	c.election = time.Duration(a) * time.Millisecond

	if c.snapEvery, err = strconv.ParseUint(env("QUORUM_SNAPSHOT_EVERY", "10000"), 10, 64); err != nil {
		return c, fmt.Errorf("QUORUM_SNAPSHOT_EVERY: %w", err)
	}
	return c, nil
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	store, st, err := storage.Open(cfg.dir)
	if err != nil {
		return err
	}
	ids := make([]raft.NodeID, 0, len(cfg.peers))
	for id := raft.NodeID(1); len(ids) < len(cfg.peers); id++ {
		if cfg.peers[id] != "" {
			ids = append(ids, id)
		}
	}
	electionTicks := int(cfg.election / tick)
	rep, err := kv.NewReplica(raft.Config{
		ID: cfg.id, Peers: ids, ElectionTicks: electionTicks, HeartbeatTicks: max(1, electionTicks/6),
		MaxEntries: 512, Seed: uint64(time.Now().UnixNano()),
	}, st.Hard, st.Snapshot, st.Entries, cfg.snapEvery)
	if err != nil {
		return err
	}

	reg := prometheus.NewRegistry()
	var srv *kv.Server
	peers, err := transport.NewClient(ctx, cfg.id, cfg.peers, func(m *raft.Message) { srv.Deliver(m) })
	if err != nil {
		return err
	}
	defer peers.Close()
	srv = kv.NewServer(kv.ServerConfig{Replica: rep, Store: store, Tick: tick, Send: peers.Send, Metrics: kv.NewMetrics(reg)})

	lis, err := net.Listen("tcp", ":7000")
	if err != nil {
		return err
	}
	g := grpc.NewServer()
	raftpb.RegisterRaftServer(g, &transport.Server{Self: cfg.id, Peers: ids, Handle: srv.HandleRaft})
	kvpb.RegisterKVServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	defer g.Stop()

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	go func() { _ = http.ListenAndServe(":9100", mux) }()

	slog.Info("server up", "id", cfg.id, "servers", len(ids), "election", cfg.election, "term", st.Hard.Term,
		"snapshot", st.Snapshot.Index, "entries", len(st.Entries))
	return errors.Join(srv.Run(ctx), store.Close())
}
