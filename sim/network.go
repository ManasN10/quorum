package sim

// NetConfig says how badly the network behaves.
type NetConfig struct {
	MinDelay, MaxDelay Time
	Loss, Dup          float64
	// LongDelay is the chance that a message is held up to LongMax, which puts
	// it behind messages sent long after it.
	LongDelay float64
	LongMax   Time
}

// Network carries messages between numbered endpoints 0..n-1.
type Network struct {
	eng     *Engine
	Cfg     NetConfig
	cut     [][]bool // cut[from][to]: one-way, so asymmetric partitions work
	Deliver func(from, to int, payload any)
}

// NewNetwork returns a network with n endpoints and every link up.
func NewNetwork(eng *Engine, n int, cfg NetConfig) *Network {
	cut := make([][]bool, n)
	for i := range cut {
		cut[i] = make([]bool, n)
	}
	return &Network{eng: eng, Cfg: cfg, cut: cut}
}

// Cut takes the one-way link from -> to down or up.
func (n *Network) Cut(from, to int, down bool) { n.cut[from][to] = down }

// Heal brings every link up.
func (n *Network) Heal() {
	for i := range n.cut {
		clear(n.cut[i])
	}
}

// Send delivers payload later, once, twice or never.
func (n *Network) Send(from, to int, payload any) {
	copies := 1
	if n.eng.Chance(n.Cfg.Loss) {
		copies = 0
	} else if n.eng.Chance(n.Cfg.Dup) {
		copies = 2
	}
	for range copies {
		d := n.eng.Between(n.Cfg.MinDelay, n.Cfg.MaxDelay)
		if n.eng.Chance(n.Cfg.LongDelay) {
			d = n.eng.Between(d, n.Cfg.LongMax)
		}
		n.eng.After(d, func() {
			// Checked on arrival, so a partition also catches messages in flight.
			if !n.cut[from][to] {
				n.Deliver(from, to, payload)
			}
		})
	}
}
