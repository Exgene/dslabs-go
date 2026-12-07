package primarybackup

import "github.com/Exgene/dslabs-go/framework"

const (
	startupViewNum = 0
	initialViewNum = 1
)

// ViewServer decides which servers are primary and backup.
type ViewServer struct {
	framework.BaseNode

	// Your code here...
}

// NewViewServer creates a view server with the given address.
func NewViewServer(address framework.Address) *ViewServer {
	return &ViewServer{BaseNode: framework.NewBaseNode(address)}
}

// Init implements framework.Node.
func (v *ViewServer) Init() {
	v.Set(PingCheckTimer{}, pingCheckInterval)
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandlePing handles a Ping from a server.
func (v *ViewServer) HandlePing(m Ping, sender framework.Address) {
	// Your code here...
}

// HandleGetView handles a GetView request.
func (v *ViewServer) HandleGetView(m GetView, sender framework.Address) {
	// Your code here...
}

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// OnPingCheckTimer checks which servers have pinged recently.
func (v *ViewServer) OnPingCheckTimer(t PingCheckTimer) {
	// Your code here...
	v.Set(t, pingCheckInterval)
}

/* -------------------------------------------------------------------------
 *  Utils
 * -----------------------------------------------------------------------*/

// Your code here...
