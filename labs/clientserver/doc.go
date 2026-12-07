// Package clientserver is lab 1, parts 2 and 3: a single server running an
// application (the KVStore) for many clients over an unreliable network.
// Clients retry until they get a reply, and the server wraps its
// application in an atmostonce.AMOApplication so retried commands are
// executed exactly once.
package clientserver
