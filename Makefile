# Run a lab's tests: make lab<N> [PART=<P>] [RUN=<regexp>] [ARGS=<go test flags>]
#   make lab1 PART=2
#   make lab3 RUN='TestPaxos0[1-5]' ARGS=-v

GO      ?= go
TIMEOUT ?= 30m
ARGS    ?=

lab0_1 := ./labs/pingpong/
lab1_1 := -run '^TestKVStore' ./labs/kvstore/
lab1_2 := -run '^TestClientServerPart1_' ./labs/clientserver/
lab1_3 := -run '^TestClientServerPart2_' ./labs/clientserver/
lab2_1 := -run '^TestViewServer' ./labs/primarybackup/
lab2_2 := -run '^TestPrimaryBackup' ./labs/primarybackup/
lab3_1 := ./labs/paxos/
lab4_1 := ./labs/shardmaster/
lab4_2 := -run '^TestShardStorePart1_' ./labs/shardkv/
lab4_3 := -run '^TestShardStorePart2_' ./labs/shardkv/

parts_lab0 := 1
parts_lab1 := 1 2 3
parts_lab2 := 1 2
parts_lab3 := 1
parts_lab4 := 1 2 3

LABS := lab0 lab1 lab2 lab3 lab4

.PHONY: $(LABS) vet fmt check

# With RUN, the pattern replaces the part's -run filter.
define run_part
$(GO) test -count=1 -timeout $(TIMEOUT) $(ARGS) $(if $(RUN),-run '$(RUN)' $(lastword $($(1)_$(2))),$($(1)_$(2)))
endef

$(LABS):
	@set -e; $(foreach p,$(if $(PART),$(PART),$(parts_$@)),echo "== $@ part $(p)"; $(call run_part,$@,$(p));)

vet:
	$(GO) vet ./...

fmt:
	gofmt -l -w .

# Framework self-tests.
check: vet
	$(GO) test -count=1 ./framework/... ./labs/pingpong/
