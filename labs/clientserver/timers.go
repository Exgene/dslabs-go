package clientserver

import "time"

const clientRetryInterval = 100 * time.Millisecond

// ClientTimer makes the client retry its outstanding request.
type ClientTimer struct {
	// Your code here...
}
