package kvstoretest

import (
	"testing"

	"github.com/Exgene/dslabs-go/framework"
	"github.com/Exgene/dslabs-go/framework/deep"
	"github.com/Exgene/dslabs-go/labs/kvstore"
)

func TestParseTransactions(t *testing.T) {
	w := Builder().
		CommandStrings("MULTIPUT:key%i#1:foo%i:key%i#2:foo%i", "MULTIGET:a:b", "SWAP:a:b").
		ResultStrings(OK, "1:2", OK).
		Build()
	a := framework.LocalAddress("client1")
	want := []struct {
		c framework.Command
		r framework.Result
	}{
		{MultiPut("key1#1", "foo1", "key1#2", "foo1"), MultiPutOk()},
		{MultiGet("a", "b"), MultiGetResult("a", "1", "b", "2")},
		{Swap("a", "b"), SwapOk()},
	}
	for i, wt := range want {
		c, r := w.NextCommandAndResult(a)
		if !deep.Equal(c, wt.c) || !deep.Equal(r, wt.r) {
			t.Errorf("command %d: got %s -> %s, want %s -> %s", i,
				deep.String(c), deep.String(r), deep.String(wt.c), deep.String(wt.r))
		}
	}
}

func TestTransactionRun(t *testing.T) {
	db := map[string]string{"a": "1"}
	if r := Swap("a", "b").Run(db); r != (kvstore.SwapOk{}) || len(db) != 1 || db["b"] != "1" {
		t.Fatalf("swap with one missing key: %v, db=%v", r, db)
	}
	r := MultiGet("a", "b").Run(db)
	if !deep.Equal(r, kvstore.KVStoreResult(MultiGetResult("a", kvstore.MultiGetKeyNotFound, "b", "1"))) {
		t.Fatalf("multiget: %s", deep.String(r))
	}
}
