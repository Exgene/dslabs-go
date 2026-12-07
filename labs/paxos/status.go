// Package paxos is lab 3: a replicated state machine using Multi-Paxos.
package paxos

// PaxosLogSlotStatus is the status of a slot in a server's log.
type PaxosLogSlotStatus int

const (
	// Empty means no command is known by the server for this slot.
	Empty PaxosLogSlotStatus = iota
	// Accepted means a command has been tentatively accepted by this server.
	Accepted
	// Chosen means the server knows a command to be permanently chosen for
	// this slot.
	Chosen
	// Cleared means the command in this slot has been garbage-collected at
	// the server.
	Cleared
)

func (s PaxosLogSlotStatus) String() string {
	switch s {
	case Empty:
		return "EMPTY"
	case Accepted:
		return "ACCEPTED"
	case Chosen:
		return "CHOSEN"
	case Cleared:
		return "CLEARED"
	}
	return "UNKNOWN"
}
