package pingpong

import (
	"context"
	"fmt"

	"github.com/Exgene/dslabs-go/framework"
)

// PingClient sends one Ping at a time to the server, retrying until it gets
// the matching Pong.
type PingClient struct {
	framework.BaseNode
	framework.Monitor

	serverAddress framework.Address
	ping          *Ping
	pong          *Pong
}

// NewPingClient creates a client that talks to the given server.
func NewPingClient(address, serverAddress framework.Address) *PingClient {
	return &PingClient{BaseNode: framework.NewBaseNode(address), serverAddress: serverAddress}
}

// Init implements framework.Node.
func (c *PingClient) Init() {
	// No initialization necessary
}

/* -------------------------------------------------------------------------
 *  Client Methods
 * -----------------------------------------------------------------------*/

// SendCommand implements framework.Client.
func (c *PingClient) SendCommand(command framework.Command) {
	c.Lock()
	defer c.Unlock()

	p, ok := command.(Ping)
	if !ok {
		panic(fmt.Sprintf("illegal command %T", command))
	}
	c.ping = &p
	c.pong = nil
	c.Send(PingRequest{Ping: p}, c.serverAddress)
	c.Set(PingTimer{Ping: p}, retryInterval)
}

// HasResult implements framework.Client.
func (c *PingClient) HasResult() bool {
	c.Lock()
	defer c.Unlock()
	return c.pong != nil
}

// GetResult implements framework.Client.
func (c *PingClient) GetResult(ctx context.Context) (framework.Result, error) {
	c.Lock()
	defer c.Unlock()
	for c.pong == nil {
		if err := c.Wait(ctx); err != nil {
			return nil, err
		}
	}
	return *c.pong, nil
}

/* -------------------------------------------------------------------------
 *  Message Handlers
 * -----------------------------------------------------------------------*/

// HandlePongReply records the Pong if it matches the outstanding Ping.
func (c *PingClient) HandlePongReply(m PongReply, sender framework.Address) {
	if c.ping != nil && c.ping.Value == m.Pong.Value {
		pong := m.Pong
		c.pong = &pong
		c.NotifyAll()
	}
}

/* -------------------------------------------------------------------------
 *  Timer Handlers
 * -----------------------------------------------------------------------*/

// OnPingTimer resends the PingRequest if it has not been answered.
func (c *PingClient) OnPingTimer(t PingTimer) {
	if c.ping != nil && *c.ping == t.Ping && c.pong == nil {
		c.Send(PingRequest{Ping: *c.ping}, c.serverAddress)
		c.Set(t, retryInterval)
	}
}
