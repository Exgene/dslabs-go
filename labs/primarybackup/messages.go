package primarybackup

/* -------------------------------------------------------------------------
 *  ViewServer Messages
 * -----------------------------------------------------------------------*/

// Ping is sent by servers to the view server.
type Ping struct {
	ViewNum int
}

// GetView asks the view server for the current view.
type GetView struct{}

// ViewReply carries the view server's current view.
type ViewReply struct {
	View View
}

/* -------------------------------------------------------------------------
 *  Primary-Backup Messages
 * -----------------------------------------------------------------------*/

// Request is sent by clients to the primary.
type Request struct {
	// Your code here...
}

// Reply is sent by the primary to clients.
type Reply struct {
	// Your code here...
}

// Your code here...
