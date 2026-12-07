package clientserver

import "github.com/Exgene/dslabs-go/framework"

// SimpleServer receives requests and returns responses.
//
// See the documentation of framework.Node for important implementation notes.
type SimpleServer struct {
	framework.BaseNode

	// Your code here...
}

// NewSimpleServer creates a server that runs app.
func NewSimpleServer(address framework.Address, app framework.Application) *SimpleServer {
	s := &SimpleServer{BaseNode: framework.NewBaseNode(address)}
	// Your code here...
	return s
}

// Init implements framework.Node.
func (s *SimpleServer) Init() {
	// No initialization necessary
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandleRequest handles a Request from a client.
func (s *SimpleServer) HandleRequest(m Request, sender framework.Address) {
	// Your code here...
}
