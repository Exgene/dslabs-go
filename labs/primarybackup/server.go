package primarybackup

import "github.com/Exgene/dslabs-go/framework"

// PBServer is a primary-backup replica.
type PBServer struct {
	framework.BaseNode

	viewServer framework.Address

	// Your code here...
}

// NewPBServer creates a replica that runs app.
func NewPBServer(address, viewServer framework.Address, app framework.Application) *PBServer {
	s := &PBServer{BaseNode: framework.NewBaseNode(address), viewServer: viewServer}
	// Your code here...
	return s
}

// Init implements framework.Node.
func (s *PBServer) Init() {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandleRequest handles a Request from a client.
func (s *PBServer) HandleRequest(m Request, sender framework.Address) {
	// Your code here...
}

// HandleViewReply handles a ViewReply from the view server.
func (s *PBServer) HandleViewReply(m ViewReply, sender framework.Address) {
	// Your code here...
}

// Your code here...

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// OnPingTimer pings the view server.
func (s *PBServer) OnPingTimer(t PingTimer) {
	// Your code here...
}

// Your code here...

/* -------------------------------------------------------------------------
 *  Utils
 * -----------------------------------------------------------------------*/

// Your code here...
