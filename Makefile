ERLC ?= erlc
EBIN := ebin
SRC := $(wildcard src/*.erl)
TEST := $(wildcard test/*.erl)

all: compile

compile:
	mkdir -p $(EBIN)
	$(ERLC) -o $(EBIN) $(SRC)
	cp src/nestd.app.src $(EBIN)/nestd.app

test: compile
	$(ERLC) -o $(EBIN) $(TEST)
	NESTD_ALLOW_FAKE=1 NESTD_HTTP_PORT=0 NESTD_WS_PORT=0 erl -noshell -pa $(EBIN) -eval 'case {nestd_tests:run(), nestd_v2_tests:run(), nestd_v3_tests:run(), nestd_v4a_tests:run(), nestd_v4b_tests:run(), nestd_v4c_tests:run(), nestd_v4d_tests:run(), nestd_conformance_tests:run(), nestd_v5a_tests:run(), nestd_v5b_tests:run(), nestd_v6_tests:run(), nestd_v7_tests:run(), nestd_v8_tests:run(), nestd_v9_tests:run(), nestd_v10_tests:run(), nestd_v11_tests:run(), nestd_slicea_tests:run(), nestd_v12_tests:run(), parity_tests:run()} of {ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok,ok} -> halt(0); _ -> halt(1) end.'

run: compile
	erl -pa $(EBIN) -eval 'application:ensure_all_started(nestd), io:format("nestd on ~p~n",[nestd_http:port()]).'

bench: compile
	$(ERLC) -o $(EBIN) bench/nestd_bench.erl
	bash -c 'set -o pipefail; erl -noshell -pa $(EBIN) -eval '\''ok = nestd_bench:run(), halt(0).'\'' | tee BENCHMARK.md.tmp' && mv BENCHMARK.md.tmp BENCHMARK.md

clean:
	rm -rf $(EBIN) data

parity: compile
	$(ERLC) -o $(EBIN) $(TEST)
	NESTD_ALLOW_FAKE=1 NESTD_HTTP_PORT=0 NESTD_WS_PORT=0 erl -noshell -pa $(EBIN) -eval 'ok = parity_tests:run(), halt(0).'

check:
	mkdir -p $(EBIN)
	$(ERLC) -Wall -o $(EBIN) $(SRC)

VSN := $(shell sed -n 's/.*{vsn, "\([^"]*\)"}.*/\1/p' src/nestd.app.src)
PREV_VSN ?= 0.5.0

# Single-file nestd escript archive (beams embedded).
escript: compile
	cp bin/nestd.src $(EBIN)/nestd.erl
	$(ERLC) -o $(EBIN) $(EBIN)/nestd.erl scripts/make_escript.erl
	rm -f $(EBIN)/nestd.erl
	erl -noshell -pa $(EBIN) -run make_escript main

# Release tarball: ebin + bin/nestd launcher + appup/relup
# (hot upgrade: nestd_cell code_change via {advanced, []}).
release: escript
	sh scripts/release.sh $(VSN) $(PREV_VSN)
