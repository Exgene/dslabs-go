package primarybackup

import "time"

const (
	pingCheckInterval   = 100 * time.Millisecond
	pingInterval        = 25 * time.Millisecond
	clientRetryInterval = 100 * time.Millisecond
)

// PingCheckTimer makes the view server check which servers are alive.
type PingCheckTimer struct{}

// PingTimer makes servers ping the view server.
type PingTimer struct{}

// ClientTimer makes clients retry their requests.
type ClientTimer struct {
	// Your code here...
}

// Your code here...
