package kvstore_test

import (
	"testing"
	"time"

	"github.com/Exgene/dslabs-go/framework/harness"
	"github.com/Exgene/dslabs-go/labs/kvstore"
	. "github.com/Exgene/dslabs-go/labs/kvstore/kvstoretest"
)

// Lab 1, part 1.

func TestKVStore01BasicKVTests(t *testing.T) {
	tt := harness.NewTest(t, harness.TestOpts{
		Description: "Basic key-value operations",
		Timeout:     5 * time.Second,
		Points:      5,
	})
	kv := kvstore.NewKVStore()
	tt.AssertEqual(KeyNotFoundResult(), kv.Execute(Get("FOO")))
	tt.AssertEqual(PutOk(), kv.Execute(Put("FOO", "BAR")))
	tt.AssertEqual(AppendResult("BARBAZ"), kv.Execute(Append("FOO", "BAZ")))
	tt.AssertEqual(AppendResult("BARBAZBAZ"), kv.Execute(Append("FOO", "BAZ")))
	tt.AssertEqual(AppendResult("BAR2"), kv.Execute(Append("FOO2", "BAR2")))
	tt.AssertEqual(GetResult("BAR2"), kv.Execute(Get("FOO2")))
	tt.AssertEqual(PutOk(), kv.Execute(Put("FOO2", "BAZ2")))
	tt.AssertEqual(GetResult("BAZ2"), kv.Execute(Get("FOO2")))
	tt.AssertEqual(PutOk(), kv.Execute(Put("fizz", "buzz")))
	tt.AssertEqual(GetResult("buzz"), kv.Execute(Get("fizz")))
	tt.AssertEqual(GetResult("BARBAZBAZ"), kv.Execute(Get("FOO")))
	tt.AssertEqual(AppendResult("BARBAZBAZ[c:1, v:2]"), kv.Execute(Append("FOO", "[c:1, v:2]")))
	tt.AssertEqual(GetResult("BARBAZBAZ[c:1, v:2]"), kv.Execute(Get("FOO")))

	value := harness.RandomASCII(1000)
	tt.AssertEqual(PutOk(), kv.Execute(Put("key", value)))
	tt.AssertEqual(GetResult(value), kv.Execute(Get("key")))
}
