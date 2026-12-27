package sim

import (
	"fmt"
	"io"
	"time"

	"github.com/ManasN10/quorum/chaos"
	"github.com/ManasN10/quorum/kv"
	"github.com/ManasN10/quorum/raft"
	"github.com/anishathalye/porcupine"
)

const (
	electionTicks  = 15
	heartbeatTicks = 3
	// maxBatch is how many waiting inputs a server handles per disk sync.
	maxBatch = 16
)

// Cluster is one simulated run.
type Cluster struct {
	eng       *Engine
	net       *Network
	trace     *Trace
	p         Profile
	check     *Checker
	nodes     []*server
	clients   []*client
	history   []chaos.Record
	lastSplit Time
	healed    bool
	givenUp   int
	stats     Stats
}

// Stats says what a run went through, to show that the faults really happened.
type Stats struct {
	Steps, Checks      uint64
	Elections, Crashes int
	Pauses             int
	Commits            int
	Ops, Unknown       int
	Repeats            int // retries that the sessions answered without running
	SnapshotsInstalled int
	Conflicts          int // entries overwritten on a follower
	CheckerTimeouts    int
	LostSyncs          int // crashes that lost writes not yet synced
	CaughtUpAfterHeal  int // servers at least 20 entries behind that caught up
}

// Add sums stats over runs.
func (s *Stats) Add(o Stats) {
	s.Steps += o.Steps
	s.Checks += o.Checks
	s.Elections += o.Elections
	s.Crashes += o.Crashes
	s.Pauses += o.Pauses
	s.Commits += o.Commits
	s.Ops += o.Ops
	s.Unknown += o.Unknown
	s.Repeats += o.Repeats
	s.SnapshotsInstalled += o.SnapshotsInstalled
	s.Conflicts += o.Conflicts
	s.CheckerTimeouts += o.CheckerTimeouts
	s.LostSyncs += o.LostSyncs
	s.CaughtUpAfterHeal += o.CaughtUpAfterHeal
}

// Result is the outcome of one seed.
type Result struct {
	Seed      uint64
	Hash      string
	Violation error
	Stats     Stats
}

// Run plays one seed. trace may be nil.
func Run(seed uint64, trace io.Writer) Result {
	eng := NewEngine(seed, NewTrace(trace))
	return newCluster(eng, drawProfile(eng)).run(seed)
}

func newCluster(eng *Engine, p Profile) *Cluster {
	c := &Cluster{eng: eng, trace: eng.Trace, p: p, check: newChecker(p.Nodes), lastSplit: -1}
	c.net = NewNetwork(eng, p.Nodes+p.Clients, p.Net)
	c.net.Deliver = c.deliver
	for i := range p.Nodes {
		skew := 1 + (eng.Rng.Float64()*2-1)*p.TickSkew
		c.nodes = append(c.nodes, &server{c: c, i: i, tick: Time(float64(p.Tick) * skew), disk: &Disk{}})
	}
	for i := range p.Clients {
		c.clients = append(c.clients, &client{c: c, i: i, name: fmt.Sprintf("c%d", i)})
	}
	return c
}

func (c *Cluster) run(seed uint64) (res Result) {
	res.Seed = seed
	defer func() {
		if r := recover(); r != nil {
			if v, ok := r.(Violation); ok {
				res.Violation = v
			} else {
				res.Violation = Violation{Internal, fmt.Sprint(r)}
			}
			c.trace.Event(c.eng.Now(), "violation")
			c.trace.Notef("%v", res.Violation)
		}
		c.stats.Checks = c.check.Checks
		c.stats.Commits = len(c.check.log)
		c.stats.Elections = len(c.check.leaders)
		res.Hash, res.Stats = c.trace.Sum(), c.stats
	}()
	c.trace.Notef("seed %d: %+v", seed, c.p)
	for i := range c.nodes {
		c.start(i)
	}
	for _, cl := range c.clients {
		c.eng.After(c.eng.Between(0, 50*Millisecond), cl.next)
	}
	c.scheduleFaults()
	c.eng.RunUntil(c.p.FaultsEnd, nil)
	c.recoverAll()
	c.finalChecks()
	return res
}

// recoverAll ends the faults and requires the cluster to finish everything
// that is open and to agree. Safety without progress would be easy.
func (c *Cluster) recoverAll() {
	c.trace.Event(c.eng.Now(), "recover")
	c.healed = true
	c.net.Heal()
	c.net.Cfg = NetConfig{MinDelay: 200, MaxDelay: 5 * Millisecond}
	for i, s := range c.nodes {
		s.crashOnWrite = false
		c.start(i)
		s.resume()
	}
	behind := map[int]uint64{}
	for i, s := range c.nodes {
		if at := s.rep.Applied(); at+20 <= uint64(len(c.check.log)) {
			behind[i] = at
		}
	}
	deadline := c.eng.Now() + 30*Second
	c.eng.RunUntil(deadline, c.settled)
	if !c.settled() {
		fail(Liveness, "not settled 30 s after all faults ended")
	}
	c.stats.CaughtUpAfterHeal = len(behind)
}

// settled: every client is done, one leader has committed in its own term, and
// every server has applied everything.
func (c *Cluster) settled() bool {
	for _, cl := range c.clients {
		if cl.busy {
			return false
		}
	}
	l := c.leader()
	if l < 0 {
		return false
	}
	st := c.nodes[l].rep.Raft.Status()
	for _, s := range c.nodes {
		if o := s.rep.Raft.Status(); o.Term != st.Term || s.rep.Applied() != st.LastIndex {
			return false
		}
	}
	return true
}

func (c *Cluster) finalChecks() {
	for i, s := range c.nodes {
		c.check.compareLog(i)
		c.check.state(i, s.rep.Applied(), s.rep.SM.Snapshot())
	}
	v := chaos.Check(c.history, 10*time.Second)
	c.stats.Ops, c.stats.Unknown = v.Ops, v.Unknown
	switch v.Result {
	case porcupine.Illegal:
		fail(Linearizability, "no legal order for key %s", v.BadKey)
	case porcupine.Unknown:
		c.stats.CheckerTimeouts++
	}
}

// leader is the running leader with the highest term, or -1.
func (c *Cluster) leader() int {
	best, term := -1, uint64(0)
	for i, s := range c.nodes {
		if s.rep != nil {
			if st := s.rep.Raft.Status(); st.State == raft.Leader && st.Term > term {
				best, term = i, st.Term
			}
		}
	}
	return best
}

// server is one simulated machine. It handles inputs in batches: step, write,
// sync, send, apply. That is the same order as the real server.
type server struct {
	c    *Cluster
	i    int
	tick Time
	disk *Disk
	rep  *kv.Replica // nil while down
	life int         // counts boots, so events from an earlier life are ignored
	busy bool        // waiting for the disk
	// crashOnWrite makes the next disk write the server's last.
	crashOnWrite bool
	queue        []func() raft.Output
	paused       bool   // frozen: inputs pile up and nothing runs
	synced       func() // what to do on waking, if the disk finished meanwhile

	tokens    map[uint64]clientReq
	nextToken uint64
}

type clientReq struct {
	client, attempt int
	cmd             kv.Command
}

type clientResp struct {
	attempt int
	seq     uint64
	reply   kv.Reply
}

func (c *Cluster) start(i int) {
	s := c.nodes[i]
	if s.rep != nil {
		return
	}
	s.life++
	c.trace.Event(c.eng.Now(), "start", uint64(i+1), s.disk.HS.Term, s.disk.Last())
	peers := make([]raft.NodeID, c.p.Nodes)
	for j := range peers {
		peers[j] = raft.NodeID(j + 1)
	}
	rep, err := kv.NewReplica(raft.Config{
		ID: raft.NodeID(i + 1), Peers: peers,
		ElectionTicks: electionTicks, HeartbeatTicks: heartbeatTicks,
		MaxEntries: c.p.MaxEntries, Seed: c.eng.Rng.Uint64(),
	}, s.disk.HS, s.disk.Snap, s.disk.Ents, c.p.SnapEvery)
	if err != nil {
		fail(Internal, "restart: %v", err)
	}
	rep.OnApply = func(a kv.Applied) {
		c.check.applied(i, a)
		if a.Outcome == kv.Repeated {
			c.stats.Repeats++
		}
	}
	s.rep, s.busy, s.paused, s.queue, s.synced = rep, false, false, nil, nil
	s.tokens = map[uint64]clientReq{}
	c.check.started(i, rep.Raft)

	life := s.life
	var tick func()
	tick = func() {
		if s.life == life && s.rep != nil {
			if !s.paused {
				s.input(s.rep.Tick)
			}
			c.eng.After(s.tick, tick)
		}
	}
	c.eng.After(c.eng.Between(0, s.tick), tick)
}

func (c *Cluster) crash(i int) {
	s := c.nodes[i]
	if s.rep == nil {
		return
	}
	s.crashOnWrite = false
	keep := c.eng.Rng.IntN(len(s.disk.pending) + 1)
	if keep < len(s.disk.pending) {
		c.stats.LostSyncs++
	}
	c.trace.Event(c.eng.Now(), "crash", uint64(i+1), uint64(keep), uint64(len(s.disk.pending)))
	s.disk.Crash(keep)
	s.rep = nil
	s.life++
	c.check.stopped(i)
	c.stats.Crashes++
}

func (s *server) input(step func() raft.Output) {
	s.queue = append(s.queue, step)
	if !s.busy && !s.paused {
		s.work()
	}
}

func (s *server) resume() {
	if !s.paused {
		return
	}
	s.paused = false
	s.c.trace.Event(s.c.eng.Now(), "resume", uint64(s.i+1))
	if s.synced != nil {
		then := s.synced
		s.synced = nil
		then()
	} else if !s.busy {
		s.work()
	}
}

// work handles waiting inputs until there are none or the disk is needed.
func (s *server) work() {
	for len(s.queue) > 0 {
		n := min(len(s.queue), maxBatch)
		batch := s.queue[:n]
		s.queue = s.queue[n:]
		outs := make([]raft.Output, 0, n)
		dirty := false
		for _, step := range batch {
			out := s.step(step)
			dirty = s.disk.Write(out) || dirty
			outs = append(outs, out)
		}
		if s.afterSync(dirty, func() { s.finish(outs) }) {
			return
		}
	}
}

func (s *server) step(f func() raft.Output) raft.Output {
	s.c.stats.Steps++
	before := s.rep.Raft.Status().LastIndex
	out := f()
	if len(out.Entries) > 0 && out.Entries[0].Index <= before {
		s.c.stats.Conflicts++
	}
	s.c.check.stepped(s.i, out)
	return out
}

// afterSync runs then once the disk has synced, or at once if nothing was
// written. It reports whether the caller must stop and wait.
func (s *server) afterSync(dirty bool, then func()) bool {
	if !dirty {
		then()
		return s.busy
	}
	c := s.c
	d := c.eng.Between(50, c.p.SyncMax)
	if !c.healed && c.eng.Chance(c.p.SlowDisk) {
		d = c.eng.Between(d, c.p.SlowMax)
	}
	s.busy = true
	if s.crashOnWrite {
		c.eng.After(c.eng.Between(0, d-1), func() { c.crashFor(s.i, s.life) })
	}
	life := s.life
	done := func() {
		s.busy = false
		then()
		if !s.busy {
			s.work()
		}
	}
	c.eng.After(d, func() {
		switch {
		case s.life != life:
			return
		case s.paused:
			s.disk.Sync() // the disk goes on without the process
			s.synced = done
		default:
			s.disk.Sync()
			done()
		}
	})
	return true
}

func (s *server) finish(outs []raft.Output) {
	c := s.c
	for _, out := range outs {
		for i := range out.Messages {
			m := &out.Messages[i]
			c.check.sent(s.i, m, s.disk)
			c.net.Send(s.i, int(m.To)-1, m)
		}
	}
	for _, out := range outs {
		if out.Restore {
			c.stats.SnapshotsInstalled++
		}
		for _, r := range s.rep.Apply(out) {
			req := s.tokens[r.Token]
			delete(s.tokens, r.Token)
			c.net.Send(s.i, c.p.Nodes+req.client, clientResp{req.attempt, req.cmd.Seq, r})
		}
	}
	if snap, took := s.rep.Compact(); took {
		c.stats.Steps++
		c.check.stepped(s.i, snap)
		c.check.state(s.i, snap.Snapshot.Index, snap.Snapshot.Data)
		s.disk.Write(snap)
		s.afterSync(true, func() {})
	}
}

// deliver hands a message that survived the network to its receiver.
func (c *Cluster) deliver(from, to int, payload any) {
	if to >= c.p.Nodes {
		c.clients[to-c.p.Nodes].receive(from, payload.(clientResp))
		return
	}
	s := c.nodes[to]
	if s.rep == nil {
		return
	}
	switch p := payload.(type) {
	case *raft.Message:
		c.trace.Event(c.eng.Now(), p.Type.String(), uint64(p.From), uint64(p.To), p.Term, p.LogIndex,
			p.LogTerm, uint64(len(p.Entries)), p.Commit, p.MatchIndex, b2u(p.Reject), p.ReadSeq)
		s.input(func() raft.Output { return s.rep.Receive(p) })
	case clientReq:
		c.trace.Event(c.eng.Now(), "request", uint64(p.client), uint64(to+1), uint64(p.cmd.Op), p.cmd.Seq, uint64(p.attempt))
		s.input(func() raft.Output {
			s.nextToken++
			s.tokens[s.nextToken] = p
			return s.rep.Submit(s.nextToken, p.cmd)
		})
	}
}

func b2u(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}
