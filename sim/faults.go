package sim

// Profile is how hostile one run is. It is drawn from the seed.
type Profile struct {
	Nodes      int
	Net        NetConfig
	ClientNet  NetConfig
	MaxEntries int
	SnapEvery  uint64
	Tick       Time
	// TickSkew stretches or shrinks each server's clock by up to this share.
	TickSkew float64
	SyncMax  Time // slowest normal disk sync
	SlowDisk float64
	SlowMax  Time

	CrashEvery Time // average time between crashes; 0 means none
	SplitEvery Time // average time between partitions; 0 means none
	PauseEvery Time // average time between frozen processes; 0 means none
	Clients    int
	Keys       int
	FaultsEnd  Time
}

func drawProfile(e *Engine) Profile {
	pick := func(p float64, v Time) Time {
		if e.Chance(p) {
			return v
		}
		return 0
	}
	p := Profile{
		Nodes: 3 + 2*e.Rng.IntN(2),
		Net: NetConfig{
			MinDelay: 200, MaxDelay: e.Between(1*Millisecond, 25*Millisecond),
			Loss: e.Rng.Float64() * 0.25, Dup: e.Rng.Float64() * 0.15,
			LongDelay: e.Rng.Float64() * 0.05, LongMax: 1 * Second,
		},
		MaxEntries: 1 + e.Rng.IntN(8),
		Tick:       10 * Millisecond,
		TickSkew:   e.Rng.Float64() * 0.4,
		SyncMax:    e.Between(100, 8*Millisecond),
		SlowDisk:   e.Rng.Float64() * 0.03,
		SlowMax:    400 * Millisecond,
		CrashEvery: pick(0.85, e.Between(150*Millisecond, 1500*Millisecond)),
		SplitEvery: pick(0.85, e.Between(150*Millisecond, 1500*Millisecond)),
		PauseEvery: pick(0.6, e.Between(200*Millisecond, 2*Second)),
		Clients:    3 + e.Rng.IntN(4),
		Keys:       1 + e.Rng.IntN(5),
		FaultsEnd:  e.Between(3*Second, 10*Second),
	}
	if e.Chance(0.8) {
		p.SnapEvery = 3 + e.Rng.Uint64N(40)
	}
	p.ClientNet = p.Net
	return p
}

// scheduleFaults starts the nemesis: crashes and partitions until FaultsEnd.
func (c *Cluster) scheduleFaults() {
	repeat := func(every Time, fault func()) {
		if every == 0 {
			return
		}
		var next func()
		next = func() {
			if c.eng.Now() >= c.p.FaultsEnd {
				return
			}
			fault()
			c.eng.After(c.eng.Between(every/4, every*7/4), next)
		}
		c.eng.After(c.eng.Between(0, every), next)
	}
	repeat(c.p.CrashEvery, c.crashSome)
	repeat(c.p.SplitEvery, c.partition)
	repeat(c.p.PauseEvery, c.pause)
}

// pause freezes one process, usually the leader, and lets it go on later as if
// no time had passed. A frozen leader wakes up still believing it leads.
func (c *Cluster) pause() {
	i := c.eng.Rng.IntN(c.p.Nodes)
	if l := c.leader(); l >= 0 && c.eng.Chance(0.7) {
		i = l
	}
	s := c.nodes[i]
	if s.rep == nil || s.paused {
		return
	}
	s.paused = true
	c.stats.Pauses++
	c.trace.Event(c.eng.Now(), "pause", uint64(i+1))
	life := s.life
	c.eng.After(c.eng.Between(100*Millisecond, 1200*Millisecond), func() {
		if s.life == life {
			s.resume()
		}
	})
}

// crashSome stops one server, or now and then all of them.
func (c *Cluster) crashSome() {
	first, last := c.eng.Rng.IntN(c.p.Nodes), 0
	last = first
	switch {
	case c.eng.Chance(0.05):
		first, last = 0, c.p.Nodes-1
	case c.eng.Chance(0.3):
		if l := c.leader(); l >= 0 {
			first, last = l, l
		}
	}
	for i := first; i <= last; i++ {
		if c.eng.Chance(0.5) {
			c.nodes[i].crashOnWrite = true // in the middle of its next save
			continue
		}
		c.crashFor(i, c.nodes[i].life)
	}
}

// crashFor stops a server for a while, unless it has already restarted or
// the faults are over.
func (c *Cluster) crashFor(i, life int) {
	if c.nodes[i].life != life || c.healed {
		return
	}
	c.crash(i)
	c.eng.After(c.eng.Between(20*Millisecond, 1200*Millisecond), func() { c.start(i) })
}

// partition cuts links for a while: a clean split, a leader cut off, or single
// links in one direction only. Clients can lose either direction too, which
// is how a reply gets dropped after the write went through.
func (c *Cluster) partition() {
	n := c.p.Nodes
	c.net.Heal()
	kind := c.eng.Rng.IntN(4)
	c.trace.Event(c.eng.Now(), "partition", uint64(kind))
	switch kind {
	case 0: // two sides
		side := c.eng.Rng.Uint64N(1 << n)
		for i := range n {
			for j := range n {
				if side>>i&1 != side>>j&1 {
					c.net.Cut(i, j, true)
				}
			}
		}
	case 1: // the leader alone, sometimes able to send but not to hear
		// Some clients can reach only the old leader, the others only the rest.
		l := max(c.leader(), 0)
		oneWay := c.eng.Chance(0.4)
		for j := range n {
			c.net.Cut(j, l, j != l)
			c.net.Cut(l, j, j != l && !oneWay)
		}
		for j := n; j < n+c.p.Clients; j++ {
			old := c.eng.Chance(0.5)
			for i := range n {
				c.net.Cut(j, i, (i == l) != old)
			}
		}
	case 2: // random one-way links
		for i := range n {
			for j := range n {
				c.net.Cut(i, j, i != j && c.eng.Chance(0.3))
			}
		}
	case 3: // clients: lose replies, or requests
		for i := range n {
			for j := n; j < n+c.p.Clients; j++ {
				c.net.Cut(i, j, c.eng.Chance(0.5))
				c.net.Cut(j, i, c.eng.Chance(0.2))
			}
		}
	}
	at := c.eng.Now()
	c.lastSplit = at
	c.eng.After(c.eng.Between(50*Millisecond, 1500*Millisecond), func() {
		if c.lastSplit == at {
			c.net.Heal()
			c.trace.Event(c.eng.Now(), "heal")
		}
	})
}
