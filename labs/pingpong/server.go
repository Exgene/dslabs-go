package pingpong

import "github.com/Exgene/dslabs-go/framework"

// PingServer answers every PingRequest with a PongReply.
type PingServer struct {
	framework.BaseNode
	app PingApplication
}

// NewPingServer creates a server with the given address.
func NewPingServer(address framework.Address) *PingServer {
	return &PingServer{BaseNode: framework.NewBaseNode(address)}
}

// Init implements framework.Node.
func (s *PingServer) Init() {
	// No initialization necessary
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandlePingRequest executes the ping and replies to the sender.
func (s *PingServer) HandlePingRequest(m PingRequest, sender framework.Address) {
	p := s.app.Execute(m.Ping).(Pong)
	s.Send(PongReply{Pong: p}, sender)
}
