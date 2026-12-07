package framework

import (
	"slices"
	"strings"
)

// Address is an opaque identifier for a Node. Addresses are comparable with
// == and can be used as map keys. While String gives a printable form, code
// should not depend on its contents.
type Address interface {
	// RootAddress returns the address of the root Node of the hierarchy this
	// address belongs to (the address itself, unless it is a sub-address).
	RootAddress() Address
	String() string
}

// LocalAddress is the address type used by the test harness.
type LocalAddress string

// RootAddress implements Address.
func (a LocalAddress) RootAddress() Address { return a }

func (a LocalAddress) String() string { return string(a) }

// SubAddress identifies a sub-Node registered under a parent Node.
type SubAddress struct {
	Parent Address
	ID     string
}

// NewSubAddress returns the sub-address of parent with the given id. Use it
// to create the address of a sub-Node (see BaseNode.AddSubNode).
func NewSubAddress(parent Address, id string) Address {
	return SubAddress{Parent: parent, ID: id}
}

// RootAddress implements Address.
func (s SubAddress) RootAddress() Address { return s.Parent.RootAddress() }

func (s SubAddress) String() string { return s.Parent.String() + "/" + s.ID }

// CompareAddresses gives a total order on addresses (by their string form).
func CompareAddresses(a, b Address) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	return strings.Compare(a.String(), b.String())
}

// SortAddresses sorts addrs in place using CompareAddresses.
func SortAddresses(addrs []Address) {
	slices.SortFunc(addrs, CompareAddresses)
}
