# Incidents

Real failures found while building, and the test that now catches each one.

## 1. The simulator could not see stale reads

**What happened.** With leadership checks for reads removed on purpose, 12,000 seeds found no wrong answer. The simulator cut off leaders and crashed them, but a leader that lost its followers also stepped down within an election timeout, so a client almost never reached one that was out of date.

**Fix.** The simulator now freezes processes, usually the leader, and lets them wake up still believing they lead. It also splits the clients, so some reach only the old leader. The same planted bug now fails by seed 363.

**Caught by.** `make mutants` (`read-without-check`).

## 2. The leader completeness check blamed innocent leaders

**What happened.** Once processes could freeze, seeds failed with "node 1 leads term 1 without committed entry 1 of term 2". A frozen candidate had won an old term on delayed votes after a newer term was already committing. Raft allows that: the late leader can commit nothing.

**Fix.** The checker remembers the term in which each entry was committed, and holds a leader only to entries from earlier terms. That is how the paper states the property.

**Caught by.** `TestSeeds`; 10,000 seeds failed before and pass now.

## 3. The durability check misread batched saves

**What happened.** A server that handles several inputs per disk sync can confirm an entry in one term and drop it for a newer leader in the same batch. The check compared the older confirmation with the final disk and called it a lie.

**Fix.** A confirmation is checked only while the disk has not moved on to a newer term. The order that others can observe is unchanged, so this is safe.

**Caught by.** `make mutants`; the first sighting was seed 2617 of a planted-bug build.

## 4. A crash could keep a snapshot and forget its term

**What happened.** When a leader's snapshot arrived with a new term, the term waited in the log's write buffer while the snapshot file was already renamed into place. A crash between the two left a server with a snapshot from term 4 that thought it was in term 2.

**Fix.** Storage syncs whatever is waiting before it touches the snapshot.

**Caught by.** `TestCrashBetweenAnyTwoWrites`, which stops before every change to the disk and allows only the states that the simulator's disk allows.

## 5. An hour of chaos would have missed stale reads

**What happened.** Before the long run, real servers were built with the leadership check for reads removed. Two minutes of chaos called the history fine. Clients stayed with the leader they knew, so nobody asked a server that had just lost its place.

**Fix.** A quarter of all reads now go to a random server first, frozen and cut-off ones included. The same planted bug was then rejected in the first minute.

**Caught by.** `make mutant-chaos`.
