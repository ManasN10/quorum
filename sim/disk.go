package sim

import (
	"slices"

	"github.com/ManasN10/quorum/raft"
)

// Disk is what one server has saved. Writes wait in pending until a sync. A
// crash keeps some prefix of the waiting writes, as a real append-only file
// with checksums does.
type Disk struct {
	HS      raft.HardState
	Snap    raft.Snapshot
	Ents    []raft.Entry
	pending []diskWrite
}

type diskWrite struct {
	hs    *raft.HardState
	snap  *raft.Snapshot
	entry raft.Entry
}

// Write queues the durable part of an output. It reports whether there was any.
func (d *Disk) Write(out raft.Output) bool {
	before := len(d.pending)
	if out.HardState != nil {
		d.pending = append(d.pending, diskWrite{hs: out.HardState})
	}
	if out.Snapshot != nil {
		d.pending = append(d.pending, diskWrite{snap: out.Snapshot})
	}
	for _, e := range out.Entries {
		d.pending = append(d.pending, diskWrite{entry: e})
	}
	return len(d.pending) > before
}

// Sync makes every waiting write durable.
func (d *Disk) Sync() { d.keep(len(d.pending)) }

// Crash loses the waiting writes after the first keep.
func (d *Disk) Crash(keep int) { d.keep(keep) }

func (d *Disk) keep(k int) {
	for _, w := range d.pending[:k] {
		switch {
		case w.hs != nil:
			d.HS = *w.hs
		case w.snap != nil:
			d.saveSnapshot(*w.snap)
		default:
			d.saveEntry(w.entry)
		}
	}
	d.pending = d.pending[:0]
}

func (d *Disk) saveSnapshot(s raft.Snapshot) {
	var rest []raft.Entry
	if i := int(s.Index) - int(d.Snap.Index) - 1; i >= 0 && i < len(d.Ents) && d.Ents[i].Term == s.Term {
		rest = slices.Clone(d.Ents[i+1:])
	}
	d.Snap, d.Ents = s, rest
}

func (d *Disk) saveEntry(e raft.Entry) {
	i := int(e.Index) - int(d.Snap.Index) - 1
	if i < 0 || i > len(d.Ents) {
		panic("sim: gap in the log on disk")
	}
	d.Ents = append(d.Ents[:i], e)
}

// Last is the last entry that would survive a crash now.
func (d *Disk) Last() uint64 { return d.Snap.Index + uint64(len(d.Ents)) }
