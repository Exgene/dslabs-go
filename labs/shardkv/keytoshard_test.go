package shardkv

import "testing"

// KeyToShard must agree with the Java DSLabs (which uses String.hashCode).
func TestKeyToShard(t *testing.T) {
	cases := []struct {
		key       string
		numShards int
		want      int
	}{
		{"key-10", 10, 10},
		{"key-3", 10, 3},
		{"key-13", 10, 3},
		{"key5#2", 2, 2},
		{"key5#1", 2, 1},
		{"foo", 10, 4},                // "foo".hashCode() == 101574
		{"hello", 7, 7},               // "hello".hashCode() == 99162322 (divisible by 7)
		{"polygenelubricants", 10, 2}, // hashCode() == Integer.MIN_VALUE
	}
	for _, c := range cases {
		if got := KeyToShard(c.key, c.numShards); got != c.want {
			t.Errorf("KeyToShard(%q, %d) = %d, want %d", c.key, c.numShards, got, c.want)
		}
	}
}
