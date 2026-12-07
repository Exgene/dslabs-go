// Package primarybackup is lab 2: a primary-backup replicated key-value
// store coordinated by a view server.
package primarybackup

import "dslabs/framework"

// View is a numbered assignment of primary and backup servers. Primary and
// Backup may be nil.
type View struct {
	ViewNum         int
	Primary, Backup framework.Address
}
