//go:build mutant_commit

package raft

// A planted bug: entries from older terms commit as soon as a majority stores
// them, which is the mistake that Fig. 8 of the paper warns about.
const currentTermOnly = false
