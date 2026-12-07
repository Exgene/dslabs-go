package paxos

import "github.com/Exgene/dslabs-go/framework"

// PaxosServer is a Multi-Paxos replica.
type PaxosServer struct {
	framework.BaseNode

	// servers are all servers in the Paxos group, including this one.
	servers []framework.Address

	// Your code here...
}

// NewPaxosServer creates a replica in the given group that runs app.
func NewPaxosServer(address framework.Address, servers []framework.Address, app framework.Application) *PaxosServer {
	s := &PaxosServer{BaseNode: framework.NewBaseNode(address), servers: servers}
	// Your code here...
	return s
}

// Init implements framework.Node.
func (s *PaxosServer) Init() {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Interface Methods
 *
 *  Be sure to implement the following methods correctly. The test code uses
 *  them to check correctness more efficiently.
 * -----------------------------------------------------------------------*/

// Status returns the status of a given slot in the server's local log.
//
// If this server has garbage-collected this slot, it should return Cleared
// even if it has previously accepted or chosen a command for this slot. If
// this server has both accepted and chosen a command for this slot, it should
// return Chosen.
//
// Log slots are numbered starting with 1.
func (s *PaxosServer) Status(logSlotNum int) PaxosLogSlotStatus {
	// Your code here...
	return Empty
}

// Command returns the command associated with a given slot in the server's
// local log.
//
// If the slot has status Cleared or Empty, this method should return nil.
// Otherwise, return the command this server has chosen or accepted,
// according to Status.
//
// If clients wrapped commands in atmostonce.AMOCommand, this method should
// unwrap them before returning.
//
// Log slots are numbered starting with 1.
func (s *PaxosServer) Command(logSlotNum int) framework.Command {
	// Your code here...
	return nil
}

// FirstNonCleared returns the index of the first non-cleared slot in the
// server's local log. The first non-cleared slot is the first slot which has
// not yet been garbage-collected. By default, the first non-cleared slot is
// 1.
//
// Log slots are numbered starting with 1.
func (s *PaxosServer) FirstNonCleared() int {
	// Your code here...
	return 1
}

// LastNonEmpty returns the index of the last non-empty slot in the server's
// local log, according to the defined states in PaxosLogSlotStatus. If there
// are no non-empty slots in the log, this method should return 0.
//
// Log slots are numbered starting with 1.
func (s *PaxosServer) LastNonEmpty() int {
	// Your code here...
	return 0
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandlePaxosRequest handles a PaxosRequest from a client.
func (s *PaxosServer) HandlePaxosRequest(m PaxosRequest, sender framework.Address) {
	// Your code here...
}

// Your code here...

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// Your code here...

/* -------------------------------------------------------------------------
 *  Utils
 * -----------------------------------------------------------------------*/

// Your code here...
