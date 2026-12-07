package pingpong

import "time"

const retryInterval = 10 * time.Millisecond

// PingTimer makes the client resend its PingRequest until it gets a reply.
type PingTimer struct {
	Ping Ping
}
