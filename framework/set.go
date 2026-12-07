package framework

import (
	"cmp"
	"slices"
)

// Set is a simple generic set. Sets are compared structurally by the
// framework (order does not matter).
type Set[T comparable] map[T]struct{}

// NewSet returns a set containing items.
func NewSet[T comparable](items ...T) Set[T] {
	s := make(Set[T], len(items))
	for _, it := range items {
		s[it] = struct{}{}
	}
	return s
}

// Add inserts items into the set.
func (s Set[T]) Add(items ...T) {
	for _, it := range items {
		s[it] = struct{}{}
	}
}

// Remove deletes items from the set.
func (s Set[T]) Remove(items ...T) {
	for _, it := range items {
		delete(s, it)
	}
}

// Contains reports whether item is in the set.
func (s Set[T]) Contains(item T) bool {
	_, ok := s[item]
	return ok
}

// Len returns the number of items in the set.
func (s Set[T]) Len() int { return len(s) }

// Clone returns a copy of the set.
func (s Set[T]) Clone() Set[T] {
	c := make(Set[T], len(s))
	for k := range s {
		c[k] = struct{}{}
	}
	return c
}

// Union returns a new set containing the items of s and o.
func (s Set[T]) Union(o Set[T]) Set[T] {
	c := s.Clone()
	for k := range o {
		c[k] = struct{}{}
	}
	return c
}

// Equal reports whether s and o contain the same items.
func (s Set[T]) Equal(o Set[T]) bool {
	if len(s) != len(o) {
		return false
	}
	for k := range s {
		if _, ok := o[k]; !ok {
			return false
		}
	}
	return true
}

// Items returns the set's items in unspecified order.
func (s Set[T]) Items() []T {
	out := make([]T, 0, len(s))
	for k := range s {
		out = append(out, k)
	}
	return out
}

// SortedItems returns the items of an ordered set in increasing order.
func SortedItems[T cmp.Ordered](s Set[T]) []T {
	out := s.Items()
	slices.Sort(out)
	return out
}
