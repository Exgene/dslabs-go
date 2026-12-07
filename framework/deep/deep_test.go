package deep

import (
	"strings"
	"sync"
	"testing"
)

type inner struct {
	vals map[string]int
	list []string
}

type node struct {
	mu        sync.Mutex
	name      string
	in        *inner
	alias     *inner
	any       any
	self      *node `dslabs:"ignore"`
	scratch   []int `dslabs:"transient"`
	notHashed int   `dslabs:"ignore"`
}

type label string

func (l label) String() string { return "L:" + string(l) }

func TestCopyIsDeepAndPreservesAliasing(t *testing.T) {
	in := &inner{vals: map[string]int{"a": 1}, list: []string{"x"}}
	n := &node{name: "n", in: in, alias: in, any: inner{vals: map[string]int{"b": 2}}, scratch: []int{1}}
	n.self = n
	c := Copy(n)
	if c == n || c.in == n.in {
		t.Fatal("copy shares pointers")
	}
	if c.in != c.alias {
		t.Fatal("aliasing not preserved")
	}
	if c.self != c {
		t.Fatal("self pointer not remapped")
	}
	if c.scratch != nil {
		t.Fatal("transient field copied")
	}
	c.in.vals["a"] = 5
	c.in.list[0] = "y"
	if n.in.vals["a"] != 1 || n.in.list[0] != "x" {
		t.Fatal("mutating copy changed original")
	}
	ci := c.any.(inner)
	ci.vals["b"] = 3
	if n.any.(inner).vals["b"] != 2 {
		t.Fatal("interface contents shared")
	}
}

func TestHashAndEqual(t *testing.T) {
	a := &node{name: "n", in: &inner{vals: map[string]int{"a": 1, "b": 2, "c": 3}}, notHashed: 1}
	b := &node{name: "n", in: &inner{vals: map[string]int{"c": 3, "b": 2, "a": 1}}, notHashed: 2}
	if !Equal(a, b) {
		t.Fatal("expected equal")
	}
	b.in.vals["a"] = 9
	if Equal(a, b) {
		t.Fatal("expected different")
	}
	if Equal(struct{ X int }{1}, struct{ Y int }{1}) {
		t.Fatal("different types should differ")
	}
	if !Equal(map[string]int(nil), map[string]int{}) {
		t.Fatal("nil and empty maps should be equal")
	}
	a.self = a // cycles must terminate
	_ = HashOf(a)
}

func TestString(t *testing.T) {
	type msg struct {
		From  label
		Value map[string]int
	}
	s := String(msg{From: "x", Value: map[string]int{"b": 2, "a": 1}})
	if s != "msg(from=L:x, value={a=1, b=2})" {
		t.Fatalf("unexpected string %q", s)
	}
	if !strings.Contains(String(&node{name: "q"}), "name=q") {
		t.Fatal("pointer struct rendering")
	}
}

func TestSize(t *testing.T) {
	small := Size(&inner{})
	big := Size(&inner{list: []string{strings.Repeat("x", 1<<20)}})
	if big-small < 1<<20 {
		t.Fatalf("size too small: %d", big-small)
	}
}

type embedsSkipped struct {
	skipMe
	X int
}

type skipMe struct{ n int }

func (*skipMe) DSLabsSkipDeep() {}

func TestEmbeddedSkippedNotPromoted(t *testing.T) {
	v := embedsSkipped{skipMe: skipMe{n: 3}, X: 7}
	c := Copy(v)
	if c.X != 7 || c.n != 0 {
		t.Fatalf("got %+v", c)
	}
}

func TestShortTypeName(t *testing.T) {
	for in, want := range map[string]string{
		"Plain":                             "Plain",
		"Box[dslabs/framework.Application]": "Box[Application]",
		"Pair[int,*a/b.C]":                  "Pair[int,*C]",
		"M[map[string]x/y.Z]":               "M[map[string]Z]",
	} {
		if got := shortTypeName(in); got != want {
			t.Errorf("shortTypeName(%q) = %q, want %q", in, got, want)
		}
	}
}
