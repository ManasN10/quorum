//go:build !mutant_commit

package raft

// currentTermOnly is the commit rule of section 5.4.2. The mutant_commit build
// turns it off to show that the simulator notices.
const currentTermOnly = true
