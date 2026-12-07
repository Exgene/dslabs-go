package framework

import (
	"slices"
	"testing"
)

func TestSet(t *testing.T) {
	s := NewSet(3, 1, 2)
	s.Add(4)
	s.Remove(2)
	if !s.Contains(1) || s.Contains(2) || s.Len() != 3 {
		t.Fatalf("unexpected set contents %v", s)
	}
	if got := SortedItems(s); !slices.Equal(got, []int{1, 3, 4}) {
		t.Errorf("SortedItems = %v", got)
	}
	if got := slices.Sorted(s.All()); !slices.Equal(got, []int{1, 3, 4}) {
		t.Errorf("All = %v", got)
	}
	u := s.Union(NewSet(5))
	if u.Len() != 4 || s.Len() != 3 {
		t.Errorf("Union modified the receiver or missed items: %v, %v", s, u)
	}
	if !s.Equal(NewSet(4, 3, 1)) || s.Equal(u) {
		t.Error("Equal is wrong")
	}
	var empty Set[int]
	c := empty.Clone()
	c.Add(1) // must not panic: Clone never returns nil
}
