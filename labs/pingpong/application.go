package pingpong

import "fmt"

// Ping is the command sent by clients.
type Ping struct {
	Value string
}

// Pong is the result returned for a Ping.
type Pong struct {
	Value string
}

// PingApplication echoes each Ping back as a Pong.
type PingApplication struct{}

// Execute implements framework.Application.
func (PingApplication) Execute(command any) any {
	p, ok := command.(Ping)
	if !ok {
		panic(fmt.Sprintf("illegal command %T", command))
	}
	return Pong{Value: p.Value}
}
