package pingpong

// PingRequest carries a Ping from a client to the server.
type PingRequest struct {
	Ping Ping
}

// PongReply carries a Pong from the server back to the client.
type PongReply struct {
	Pong Pong
}
