package clientserver

import (
	"testing"

	"dslabs/framework"
	"dslabs/framework/harness"
	"dslabs/labs/kvstore"
	"dslabs/labs/kvstore/kvstoretest"
)

var serverAddr framework.Address = framework.LocalAddress("server")

func generator() *harness.NodeGenerator {
	return &harness.NodeGenerator{
		ServerSupplier: func(a framework.Address) framework.Node {
			if a != serverAddr {
				panic("unexpected server address")
			}
			return NewSimpleServer(serverAddr, kvstore.NewKVStore())
		},
		ClientSupplier:   func(a framework.Address) framework.Client { return NewSimpleClient(a, serverAddr) },
		WorkloadSupplier: harness.FixedWorkload(kvstoretest.EmptyWorkload()),
	}
}

func newTest(t *testing.T, opts harness.TestOpts) *harness.Test {
	tt := harness.NewTest(t, opts)
	if opts.Categories&harness.RunTest != 0 {
		tt.RunState = harness.NewRunState(generator())
		tt.RunState.AddServer(serverAddr)
	}
	if opts.Categories&harness.SearchTest != 0 {
		tt.InitSearchState = harness.NewSearchState(generator())
		tt.InitSearchState.AddServer(serverAddr)
	}
	return tt
}
