-module(nestd_v4a_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).

run() ->
    Tests = [wasm_registry_dispatch, wasm_validation_and_unavailable,
             paged_lazy_fetch, oci_parse_ref, oci_pull_fake_registry,
             otlp_encode, otlp_exporter_fake_collector, otlp_shed,
             tls_https_health, tls_missing_cert,
             js_local_executor, wasm_node_add, python_local_worker,
             cell_constructor_rerun, gate_proof_ownership],
    Results = [begin io:format("test ~p ... ",[T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n",[C,R,St]), fail end
        end || T <- Tests],
    case lists:member(fail,Results) of
        true -> {error,failures};
        false -> io:format("all ~p v4a tests passed~n",[length(Tests)]), ok end.

tmp_dir(Tag) ->
    Dir = "/tmp/nestd-v4a-" ++ Tag ++ "-" ++ os:getpid() ++ "-" ++
          integer_to_list(erlang:system_time(microsecond)),
    ok = filelib:ensure_dir(filename:join(Dir, "dummy")),
    Dir.

wasm_bytes() -> <<0, "asm", 1, 0, 0, 0, 0>>.

wasm_registry_dispatch() ->
    Self = self(),
    Executor = fun(_Req, Guarded) ->
                   {ok, {Guarded(kv, <<"k">>), Guarded(sql, <<"q">>)}} end,
    ok = nestd_wasm:register(<<"kv-handler">>,
             #{bytes => wasm_bytes(), capabilities => [kv],
               limits => #{timeout_ms => 1000}, executor => Executor}),
    {ok, Info} = nestd_wasm:lookup(<<"kv-handler">>),
    ?assertEqual([kv], maps:get(capabilities, Info)),
    Env = fun(Cap, Args) -> Self ! {env_called, Cap}, {ok, {Cap, Args}} end,
    {ok, {{ok, {kv, <<"k">>}}, {error, {capability_denied, sql}}}} =
        nestd_wasm:dispatch(<<"kv-handler">>, #{capability => kv}, Env),
    receive {env_called, kv} -> ok after 1000 -> error(env_not_called) end,
    receive {env_called, sql} -> error(denied_cap_reached_env)
    after 100 -> ok end,
    %% Pre-check: requesting a denied capability never reaches env/executor.
    ?assertEqual({error, {capability_denied, sql}},
                 nestd_wasm:dispatch(<<"kv-handler">>,
                                       #{capability => sql}, Env)),
    receive {env_called, _} -> error(env_called_on_denied)
    after 100 -> ok end,
    ok = nestd_wasm:unregister(<<"kv-handler">>).

wasm_validation_and_unavailable() ->
    ?assertEqual({error, invalid_wasm_magic},
                 nestd_wasm:register(<<"bad">>, #{bytes => <<"nope">>,
                                                    capabilities => []})),
    ?assertEqual({error, {invalid_capabilities, [root]}},
                 nestd_wasm:register(<<"bad2">>, #{bytes => wasm_bytes(),
                                                     capabilities => [root]})),
    ?assertEqual({error, {handler_not_found, <<"ghost">>}},
                 nestd_wasm:dispatch(<<"ghost">>, #{}, #{})),
    Dir = tmp_dir("wasm"),
    Path = filename:join(Dir, "mod.wasm"),
    ok = file:write_file(Path, wasm_bytes()),
    ok = nestd_wasm:register(<<"from-path">>,
             #{module_path => Path, capabilities => [fetch],
               backend => wasmtime, container_image => <<"img-1">>}),
    case nestd_wasm:executor_available(wasmtime) of
        {error, {executor_unavailable, wasmtime_not_found}} ->
            %% Forced wasmtime backend, no wasmtime on this host:
            %% typed error, no fake success, even though a VM image
            %% is configured.
            ?assertEqual({error, {executor_unavailable, wasmtime_not_found}},
                         nestd_wasm:dispatch(<<"from-path">>,
                                               #{capability => fetch}, #{}));
        {ok, {wasmtime, _}} -> ok
    end,
    %% Auto backend falls back to node WebAssembly: the minimal
    %% magic-only module must fail instantiation typed, not succeed.
    ok = nestd_wasm:register(<<"auto-minimal">>,
             #{bytes => wasm_bytes(), capabilities => [fetch]}),
    case nestd_wasm:executor_available() of
        {ok, {node, _}} ->
            {error, {wasm_instantiate_failed, _}} =
                nestd_wasm:dispatch(<<"auto-minimal">>,
                    #{capability => fetch, function => <<"add">>,
                      args => [1, 2]}, #{});
        {ok, {wasmtime, _}} -> ok;
        {error, {executor_unavailable, no_wasm_executor}} ->
            ?assertEqual({error, {executor_unavailable, no_wasm_executor}},
                         nestd_wasm:dispatch(<<"auto-minimal">>,
                             #{capability => fetch, function => <<"add">>,
                               args => []}, #{}))
    end,
    ok = nestd_wasm:unregister(<<"auto-minimal">>),
    %% Local executor injection via set_executor/2.
    ok = nestd_wasm:set_executor(<<"from-path">>,
             fun(_Req, _Guarded) -> {ok, <<"ran">>} end),
    ?assertEqual({ok, <<"ran">>},
                 nestd_wasm:dispatch(<<"from-path">>,
                                       #{capability => fetch}, #{})),
    ok = nestd_wasm:unregister(<<"from-path">>).

paged_lazy_fetch() ->
    Dir = tmp_dir("paged"),
    Path = filename:join(Dir, "snap.npag"),
    PageSize = 4096,
    Pages = maps:from_list(
              [{Pg, <<Pg:32, (binary:copy(<<Pg>>, PageSize - 4))/binary>>}
               || Pg <- lists:seq(1, 100)]),
    ok = nestd_paged:write_paged(Path, Pages, PageSize),
    {ok, H} = nestd_paged:open(Path),
    Stats0 = nestd_paged:stats(H),
    ?assertEqual(0, maps:get(fetched, Stats0)),
    ?assertEqual(100, maps:get(pages, Stats0)),
    {ok, Page42} = nestd_paged:fetch_page(H, 42),
    ?assertEqual(maps:get(42, Pages), Page42),
    ?assertEqual(1, maps:get(fetched, nestd_paged:stats(H))),
    {ok, Page42} = nestd_paged:fetch_page(H, 42),
    Stats1 = nestd_paged:stats(H),
    ?assertEqual(1, maps:get(fetched, Stats1)),
    ?assertEqual(1, maps:get(cached, Stats1)),
    ?assertEqual({error, {page_not_found, 101}},
                 nestd_paged:fetch_page(H, 101)),
    ok = nestd_paged:close(H),
    ?assertEqual({error, {snapshot_not_found, Path ++ ".nope"}},
                 nestd_paged:open(Path ++ ".nope")).

oci_parse_ref() ->
    {ok, A} = nestd_oci:parse_ref("nginx"),
    ?assertEqual("docker.io", maps:get(registry, A)),
    ?assertEqual("library/nginx", maps:get(repository, A)),
    ?assertEqual("latest", maps:get(tag, A)),
    ?assertEqual("https://registry-1.docker.io", maps:get(base_url, A)),
    {ok, B} = nestd_oci:parse_ref("ghcr.io/owner/app:v1.2"),
    ?assertEqual("ghcr.io", maps:get(registry, B)),
    ?assertEqual("owner/app", maps:get(repository, B)),
    ?assertEqual("v1.2", maps:get(tag, B)),
    {ok, C} = nestd_oci:parse_ref("quay.io/team/app"),
    ?assertEqual("quay.io", maps:get(registry, C)),
    ?assertEqual("team/app", maps:get(repository, C)),
    {ok, D} = nestd_oci:parse_ref("localhost:5000/team/app:dev"),
    ?assertEqual("localhost:5000", maps:get(registry, D)),
    ?assertEqual("http://localhost:5000", maps:get(base_url, D)),
    {ok, E} = nestd_oci:parse_ref("docker.io/library/redis:7"),
    ?assertEqual("library/redis", maps:get(repository, E)),
    ?assertEqual("7", maps:get(tag, E)).

oci_pull_fake_registry() ->
    Self = self(),
    Dir = tmp_dir("oci"),
    Hello = filename:join(Dir, "hello.txt"),
    ok = file:write_file(Hello, <<"hello layer\n">>),
    TarPath = filename:join(Dir, "layer.tar"),
    ok = erl_tar:create(TarPath, [{"hello.txt", Hello}]),
    {ok, Tar} = file:read_file(TarPath),
    LayerBlob = zlib:gzip(Tar),
    ConfigBlob = <<"{\"architecture\":\"amd64\"}">>,
    LayerDigest = digest(LayerBlob),
    ConfigDigest = digest(ConfigBlob),
    Manifest = nestd_json:encode(
        #{<<"schemaVersion">> => 2,
          <<"mediaType">> => <<"application/vnd.oci.image.manifest.v1+json">>,
          <<"config">> => #{<<"mediaType">> => <<"application/vnd.oci.image.config.v1+json">>,
                            <<"digest">> => list_to_binary(ConfigDigest),
                            <<"size">> => byte_size(ConfigBlob)},
          <<"layers">> => [#{<<"mediaType">> => <<"application/vnd.oci.image.layer.v1.tar+gzip">>,
                             <<"digest">> => list_to_binary(LayerDigest),
                             <<"size">> => byte_size(LayerBlob)}]}),
    Handler = fun(Port) ->
        fun(Path, Headers, _Body) ->
            Self ! {registry_req, Path},
            Auth = proplists:get_value("authorization", Headers, ""),
            case Path of
                "/token" ++ _ ->
                    {200, [{"content-type", "application/json"}],
                     <<"{\"token\":\"test-token\"}">>};
                _ when Auth =/= "Bearer test-token" ->
                    Realm = "http://127.0.0.1:" ++ integer_to_list(Port) ++ "/token",
                    Challenge = "Bearer realm=\"" ++ Realm ++
                                "\",service=\"fake\",scope=\"repository:team/app:pull\"",
                    {401, [{"www-authenticate", Challenge}], <<"unauthorized">>};
                "/v2/team/app/manifests/v1" ->
                    {200, [{"content-type",
                            "application/vnd.oci.image.manifest.v1+json"}], Manifest};
                "/v2/team/app/blobs/" ++ D when D =:= LayerDigest ->
                    {200, [], LayerBlob};
                "/v2/team/app/blobs/" ++ D when D =:= ConfigDigest ->
                    {200, [], ConfigBlob};
                _ -> {404, [], <<"not found">>}
            end
        end
    end,
    {Server, Port} = start_fake(Handler),
    Base = "http://127.0.0.1:" ++ integer_to_list(Port),
    Convert = fun(Result) -> Result#{converted => true} end,
    {ok, Pulled} = nestd_oci:pull("localhost/team/app:v1",
                                    #{base_url => Base, convert => Convert}),
    ?assertEqual(true, maps:get(converted, Pulled)),
    ?assertEqual(ConfigBlob, maps:get(config, Pulled)),
    [Layer] = maps:get(layers, Pulled),
    ?assertEqual(LayerBlob, maps:get(blob, Layer)),
    ?assert(lists:member("hello.txt", maps:get(files, Layer))),
    Paths = drain_registry_reqs([]),
    ?assert(lists:any(fun(P) -> string:prefix(P, "/token") =/= nomatch end, Paths)),
    ?assert(length([P || P <- Paths, P =:= "/v2/team/app/manifests/v1"]) >= 2),
    exit(Server, shutdown).

digest(Bin) ->
    "sha256:" ++ lists:flatten(
        [io_lib:format("~2.16.0b", [B]) || <<B>> <= crypto:hash(sha256, Bin)]).

drain_registry_reqs(Acc) ->
    receive {registry_req, P} -> drain_registry_reqs([P | Acc])
    after 100 -> lists:reverse(Acc) end.

otlp_encode() ->
    Metrics = nestd_otlp:encode_metrics(
                [#{name => <<"nestd_requests_total">>, value => 42,
                   type => counter, attributes => #{<<"route">> => <<"/health">>}},
                 {<<"nestd_resident">>, 3}]),
    Json = nestd_json:encode(Metrics),
    ?assert(binary:match(Json, <<"resourceMetrics">>) =/= nomatch),
    ?assert(binary:match(Json, <<"nestd_requests_total">>) =/= nomatch),
    ?assert(binary:match(Json, <<"\"asInt\":\"42\"">>) =/= nomatch),
    Logs = nestd_otlp:encode_logs(
             [#{body => <<"cell activated">>, severity => <<"INFO">>}]),
    LogJson = nestd_json:encode(Logs),
    ?assert(binary:match(LogJson, <<"resourceLogs">>) =/= nomatch),
    ?assert(binary:match(LogJson, <<"cell activated">>) =/= nomatch).

otlp_exporter_fake_collector() ->
    Self = self(),
    Handler = fun(_Port) ->
        fun(Path, _Headers, Body) ->
            Self ! {collector_req, Path, Body},
            {200, [{"content-type", "application/json"}], <<"{}">>}
        end
    end,
    {Server, Port} = start_fake(Handler),
    Endpoint = "http://127.0.0.1:" ++ integer_to_list(Port),
    {ok, Exporter} = nestd_otlp:start_link(
                       #{endpoint => Endpoint, name => none,
                         batch_size => 100, flush_ms => 0}),
    ok = nestd_otlp:enqueue_metric(Exporter,
             #{name => <<"nestd_test_metric">>, value => 7, type => counter}),
    ok = nestd_otlp:enqueue_log(Exporter, #{body => <<"hello otlp">>}),
    ?assertEqual({ok, 2}, nestd_otlp:flush(Exporter)),
    Bodies = drain_collector([]),
    ?assert(lists:any(fun({P, B}) -> P =:= "/v1/metrics" andalso
                        binary:match(B, <<"nestd_test_metric">>) =/= nomatch
                      end, Bodies)),
    ?assert(lists:any(fun({P, B}) -> P =:= "/v1/logs" andalso
                        binary:match(B, <<"hello otlp">>) =/= nomatch
                      end, Bodies)),
    Stats = nestd_otlp:stats(Exporter),
    ?assertEqual(2, maps:get(sent, Stats)),
    ?assertEqual(0, maps:get(queued, Stats)),
    ok = nestd_otlp:stop(Exporter),
    exit(Server, shutdown).

drain_collector(Acc) ->
    receive {collector_req, P, B} -> drain_collector([{P, B} | Acc])
    after 200 -> lists:reverse(Acc) end.

otlp_shed() ->
    {ok, Exporter} = nestd_otlp:start_link(
                       #{endpoint => "http://127.0.0.1:1", name => none,
                         max_queue => 2, batch_size => 100, flush_ms => 0}),
    ok = nestd_otlp:enqueue_metric(Exporter, {<<"m">>, 1}),
    ok = nestd_otlp:enqueue_metric(Exporter, {<<"m">>, 2}),
    ?assertEqual({error, shed},
                 nestd_otlp:enqueue_metric(Exporter, {<<"m">>, 3})),
    Stats = nestd_otlp:stats(Exporter),
    ?assertEqual(1, maps:get(shed, Stats)),
    ?assertEqual(2, maps:get(queued, Stats)),
    ok = nestd_otlp:stop(Exporter).

tls_https_health() ->
    Dir = tmp_dir("tls"),
    case nestd_tls:generate_self_signed(Dir) of
        {error, openssl_not_found} -> ok; %% typed, host without openssl
        {ok, #{cert := Cert, key := Key}} ->
            {ok, Pid, Port} = nestd_tls:start(0, Cert, Key),
            {ok, _} = application:ensure_all_started(ssl),
            {ok, Sock} = ssl:connect("127.0.0.1", Port,
                                     [binary, {active, false},
                                      {verify, verify_none}], 5000),
            ok = ssl:send(Sock, "GET /health HTTP/1.1\r\nHost: localhost\r\n"
                                "Connection: close\r\n\r\n"),
            Resp = recv_all(Sock, <<>>),
            ssl:close(Sock),
            ?assert(binary:match(Resp, <<"200">>) =/= nomatch),
            ?assert(binary:match(Resp, <<"\"status\":\"ok\"">>) =/= nomatch),
            ok = nestd_tls:stop(Pid)
    end.

recv_all(Sock, Acc) ->
    case ssl:recv(Sock, 0, 5000) of
        {ok, Data} -> recv_all(Sock, <<Acc/binary, Data/binary>>);
        {error, closed} -> Acc;
        {error, _} -> Acc
    end.

tls_missing_cert() ->
    ?assertEqual({error, {cert_not_found, "/tmp/no-such-cert.pem"}},
                 nestd_tls:start(0, "/tmp/no-such-cert.pem",
                                   "/tmp/no-such-key.pem")).

%% ---- v0.4 slice A: local executors, constructor, output gate ------

ensure_started(Mod) ->
    case whereis(Mod) of
        undefined -> {ok, _} = Mod:start_link(), true;
        _ -> false
    end.

maybe_stop(Mod, true) -> ok = Mod:stop();
maybe_stop(_Mod, false) -> ok.

js_local_executor() ->
    Started = ensure_started(nestd_js_worker),
    Echo = #{runtime => node, entry => "index.js", executor => local,
             node_shims => [path],
             source => <<"console.log('noise');\n"
                         "const p = require('path');\n"
                         "module.exports = async (req) => ({\n"
                         "  got: req, base: p.basename('/a/b.txt'),\n"
                         "  uuid: typeof crypto.randomUUID(),\n"
                         "  enc: Array.from(new TextEncoder().encode('ab')),\n"
                         "  dec: new TextDecoder().decode(\n"
                         "         new Uint8Array([104, 105])) });">>},
    ok = nestd_js_worker:register_handler("v4a-echo", Echo),
    case nestd_js_worker:local_available() of
        {error, {executor_unavailable, node_not_found}} ->
            %% No node on host: typed error, no fake success.
            ?assertEqual({error, {executor_unavailable, node_not_found}},
                         nestd_js_worker:dispatch("v4a-echo", #{}));
        {ok, _Node} ->
            {ok, R} = nestd_js_worker:dispatch(
                        "v4a-echo", #{<<"x">> => 1}),
            ?assertEqual(#{<<"x">> => 1}, maps:get(<<"got">>, R)),
            ?assertEqual(<<"b.txt">>, maps:get(<<"base">>, R)),
            ?assertEqual(<<"string">>, maps:get(<<"uuid">>, R)),
            ?assertEqual([97, 98], maps:get(<<"enc">>, R)),
            ?assertEqual(<<"hi">>, maps:get(<<"dec">>, R)),
            %% fetch denied unless allowlisted.
            ok = nestd_js_worker:register_handler("v4a-fetch",
                   Echo#{node_shims => [],
                         source => <<"module.exports = async () => {\n"
                                     "  await fetch('https://example.com/');\n"
                                     "  return 1; };">>}),
            {error, {js_handler_error, FetchMsg}} =
                nestd_js_worker:dispatch("v4a-fetch", #{}),
            ?assert(binary:match(FetchMsg, <<"fetch_denied">>) =/= nomatch),
            %% Allowlisted host: real fetch goes through.
            {FakeSrv, FakePort} = start_fake(
                fun(_P) -> fun(_Path, _H, _B) ->
                               {200, [], <<"pong">>} end end),
            FetchUrl = "http://127.0.0.1:" ++ integer_to_list(FakePort)
                       ++ "/ping",
            ok = nestd_js_worker:register_handler("v4a-fetch-ok",
                   Echo#{node_shims => [],
                         fetch_allowlist => [<<"127.0.0.1">>],
                         source => iolist_to_binary(
                             ["module.exports = async () => {\n"
                              "  const r = await fetch('", FetchUrl, "');\n"
                              "  return await r.text(); };"])}),
            ?assertEqual({ok, <<"pong">>},
                         nestd_js_worker:dispatch("v4a-fetch-ok", #{})),
            exit(FakeSrv, shutdown),
            %% require() outside node_shims denied.
            ok = nestd_js_worker:register_handler("v4a-req",
                   Echo#{node_shims => [],
                         source => <<"const cp = require('child_process');\n"
                                     "module.exports = () => 1;">>}),
            {error, {js_handler_error, ReqMsg}} =
                nestd_js_worker:dispatch("v4a-req", #{}),
            ?assert(binary:match(ReqMsg, <<"require_denied">>) =/= nomatch),
            %% Handler throw -> typed handler error.
            ok = nestd_js_worker:register_handler("v4a-boom",
                   Echo#{source => <<"module.exports = () => {\n"
                                     "  throw new Error('kaboom'); };">>}),
            ?assertEqual({error, {js_handler_error, <<"kaboom">>}},
                         nestd_js_worker:dispatch("v4a-boom", #{})),
            %% Timeout kills the node process.
            ok = nestd_js_worker:register_handler("v4a-slow",
                   Echo#{timeout_ms => 300,
                         source => <<"module.exports = async () => {\n"
                                     "  await new Promise(r =>\n"
                                     "    setTimeout(r, 5000));\n"
                                     "  return 1; };">>}),
            T0 = erlang:monotonic_time(millisecond),
            ?assertEqual({error, {js_timeout, 300}},
                         nestd_js_worker:dispatch("v4a-slow", #{})),
            ?assert(erlang:monotonic_time(millisecond) - T0 < 3000),
            %% container_then_local: no VM exec fun -> local fallback runs.
            ok = nestd_js_worker:register_handler("v4a-fallback",
                   Echo#{executor => container_then_local,
                         source => <<"module.exports = (req) => req.n + 1;">>}),
            ?assertEqual({ok, 42},
                         nestd_js_worker:dispatch("v4a-fallback",
                                                    #{<<"n">> => 41})),
            %% Default executor is vm (primary): source alone does
            %% not run locally without opting in.
            ok = nestd_js_worker:register_handler("v4a-vmdefault",
                   maps:remove(executor, Echo)),
            {error, {container_unavailable, _}} =
                nestd_js_worker:dispatch("v4a-vmdefault", #{})
    end,
    %% Absent node (explicit bad path) -> typed error.
    ok = nestd_js_worker:register_handler("v4a-nonode",
           #{runtime => node, entry => "index.js", executor => local,
             node_path => "/nonexistent/node",
             source => <<"module.exports = () => 1;">>}),
    ?assertEqual({error, {executor_unavailable,
                          {node_not_found, "/nonexistent/node"}}},
                 nestd_js_worker:dispatch("v4a-nonode", #{})),
    %% Non-JSON request rejected before spawning.
    ?assertEqual({error, {invalid_request, not_jsonable}},
                 nestd_js_worker:dispatch("v4a-echo", {tuple, req})),
    [nestd_js_worker:unregister_handler(N)
     || N <- ["v4a-echo", "v4a-fetch", "v4a-fetch-ok", "v4a-req",
              "v4a-boom",
              "v4a-slow", "v4a-fallback", "v4a-vmdefault", "v4a-nonode"]],
    maybe_stop(nestd_js_worker, Started).

%% Handcrafted minimal module: (func (export "add")
%%   (param i32 i32) (result i32) local.get 0 local.get 1 i32.add)
wasm_add_bytes() ->
    <<0, "asm", 1, 0, 0, 0,
      1, 7, 1, 16#60, 2, 16#7f, 16#7f, 1, 16#7f,   %% type section
      3, 2, 1, 0,                                  %% function section
      7, 7, 1, 3, "add", 0, 0,                     %% export section
      10, 9, 1, 7, 0, 16#20, 0, 16#20, 1, 16#6a, 16#0b>>. %% code

wasm_node_add() ->
    ok = nestd_wasm:register(<<"v4a-add">>,
             #{bytes => wasm_add_bytes(), capabilities => [kv],
               backend => node, limits => #{timeout_ms => 5000}}),
    case nestd_wasm:executor_available(node) of
        {error, {executor_unavailable, node_not_found}} ->
            ?assertEqual({error, {executor_unavailable, node_not_found}},
                         nestd_wasm:dispatch(<<"v4a-add">>,
                             #{function => <<"add">>, args => [1, 2]}, #{}));
        {ok, {node, _}} ->
            ?assertEqual({ok, 42},
                         nestd_wasm:dispatch(<<"v4a-add">>,
                             #{function => <<"add">>, args => [20, 22]},
                             #{})),
            ?assertEqual({ok, -1},
                         nestd_wasm:dispatch(<<"v4a-add">>,
                             {call, <<"add">>, [5, -6]}, #{})),
            %% Capability checked before execution: denied cap wins
            %% even over otherwise-invalid args.
            ?assertEqual({error, {capability_denied, sql}},
                         nestd_wasm:dispatch(<<"v4a-add">>,
                             #{capability => sql, function => <<"add">>,
                               args => [<<"not-a-number">>]}, #{})),
            ?assertEqual({ok, 3},
                         nestd_wasm:dispatch(<<"v4a-add">>,
                             #{capability => kv, function => <<"add">>,
                               args => [1, 2]}, #{})),
            %% Missing export / bad args: typed, no fake success.
            ?assertEqual({error, {wasm_export_not_found, <<"nope">>}},
                         nestd_wasm:dispatch(<<"v4a-add">>,
                             {call, <<"nope">>, []}, #{})),
            {error, {invalid_call_args, _}} =
                nestd_wasm:dispatch(<<"v4a-add">>,
                    #{function => <<"add">>, args => [<<"x">>]}, #{})
    end,
    %% Absent node via explicit path: typed.
    ok = nestd_wasm:register(<<"v4a-add-nonode">>,
             #{bytes => wasm_add_bytes(), capabilities => [],
               backend => node, node_path => "/nonexistent/node"}),
    ?assertEqual({error, {executor_unavailable,
                          {node_not_found, "/nonexistent/node"}}},
                 nestd_wasm:dispatch(<<"v4a-add-nonode">>,
                     #{function => <<"add">>, args => [1, 2]}, #{})),
    ok = nestd_wasm:unregister(<<"v4a-add">>),
    ok = nestd_wasm:unregister(<<"v4a-add-nonode">>).

python_local_worker() ->
    Started = ensure_started(nestd_python_worker),
    Base = #{entry => "handler.py", executor => local,
             source => <<"def handler(req):\n"
                         "    print('noise')\n"
                         "    return {'sum': req['a'] + req['b']}\n">>},
    ok = nestd_python_worker:register_handler("v4a-py", Base),
    case nestd_python_worker:local_available() of
        {error, {executor_unavailable, python3_not_found}} ->
            ?assertEqual({error, {executor_unavailable,
                                  python3_not_found}},
                         nestd_python_worker:dispatch("v4a-py", #{}));
        {ok, _Python} ->
            ?assertEqual({ok, #{<<"sum">> => 42}},
                         nestd_python_worker:dispatch(
                           "v4a-py", #{<<"a">> => 2, <<"b">> => 40})),
            %% Async handler.
            ok = nestd_python_worker:register_handler("v4a-py-async",
                   Base#{source => <<"async def handler(req):\n"
                                     "    return {'n': req['n'] * 2}\n">>}),
            ?assertEqual({ok, #{<<"n">> => 42}},
                         nestd_python_worker:dispatch(
                           "v4a-py-async", #{<<"n">> => 21})),
            %% Injected fetch() denied unless allowlisted.
            ok = nestd_python_worker:register_handler("v4a-py-fetch",
                   Base#{source => <<"def handler(req):\n"
                                     "    return fetch('https://example.com/')\n">>}),
            {error, {python_handler_error, PyFetchMsg}} =
                nestd_python_worker:dispatch("v4a-py-fetch", #{}),
            ?assert(binary:match(PyFetchMsg, <<"fetch_denied">>)
                    =/= nomatch),
            %% Handler raise -> typed error.
            ok = nestd_python_worker:register_handler("v4a-py-boom",
                   Base#{source => <<"def handler(req):\n"
                                     "    raise ValueError('kaboom')\n">>}),
            {error, {python_handler_error, BoomMsg}} =
                nestd_python_worker:dispatch("v4a-py-boom", #{}),
            ?assert(binary:match(BoomMsg, <<"kaboom">>) =/= nomatch),
            %% Timeout kills the python3 process.
            ok = nestd_python_worker:register_handler("v4a-py-slow",
                   Base#{timeout_ms => 300,
                         source => <<"import time\n"
                                     "def handler(req):\n"
                                     "    time.sleep(5)\n"
                                     "    return 1\n">>}),
            T0 = erlang:monotonic_time(millisecond),
            ?assertEqual({error, {python_timeout, 300}},
                         nestd_python_worker:dispatch("v4a-py-slow", #{})),
            ?assert(erlang:monotonic_time(millisecond) - T0 < 3000),
            %% container_then_local fallback + vm default stays primary.
            ok = nestd_python_worker:register_handler("v4a-py-fallback",
                   Base#{executor => container_then_local}),
            ?assertEqual({ok, #{<<"sum">> => 3}},
                         nestd_python_worker:dispatch(
                           "v4a-py-fallback", #{<<"a">> => 1, <<"b">> => 2})),
            ok = nestd_python_worker:register_handler("v4a-py-vm",
                   maps:remove(executor, Base)),
            {error, {container_unavailable, _}} =
                nestd_python_worker:dispatch("v4a-py-vm", #{})
    end,
    ok = nestd_python_worker:register_handler("v4a-py-nopy",
           Base#{python_path => "/nonexistent/python3"}),
    ?assertEqual({error, {executor_unavailable,
                          {python3_not_found, "/nonexistent/python3"}}},
                 nestd_python_worker:dispatch("v4a-py-nopy", #{})),
    [nestd_python_worker:unregister_handler(N)
     || N <- ["v4a-py", "v4a-py-async", "v4a-py-fetch", "v4a-py-boom",
              "v4a-py-slow", "v4a-py-fallback", "v4a-py-vm", "v4a-py-nopy"]],
    maybe_stop(nestd_python_worker, Started).

%% Module-constructor target (this test module, export_all).
init_cell(Context) ->
    State = maps:get(state, Context),
    {ok, State#{module_ctor => maps:get(activation, Context)}}.

wait_down(Pid) ->
    Mon = erlang:monitor(process, Pid),
    receive {'DOWN', Mon, process, Pid, _} -> ok
    after 3000 -> error({cell_did_not_shed, Pid}) end.

cell_constructor_rerun() ->
    Dir = tmp_dir("ctor"),
    OldDir = application:get_env(nestd, store_dir),
    OldIdle = application:get_env(nestd, idle_ms),
    OldBackend = application:get_env(nestd, cell_state_backend),
    application:set_env(nestd, store_dir, Dir),
    application:set_env(nestd, idle_ms, 60000),
    application:set_env(nestd, cell_state_backend, term),
    Suffix = integer_to_list(erlang:system_time(microsecond)),
    Class = "ctor-" ++ Suffix,
    ModClass = "ctormod-" ++ Suffix,
    BadClass = "ctorbad-" ++ Suffix,
    Self = self(),
    Ctor = fun(Context) ->
               State = maps:get(state, Context),
               Self ! {ctor_ran, maps:get(activation, Context),
                       maps:get(count, State)},
               {ok, State#{ctor_runs =>
                           maps:get(ctor_runs, State, 0) + 1}}
           end,
    try
        ok = nestd_cell:register_constructor(Class, Ctor),
        {ok, Pid1} = nestd_cell:start_link(Class, "n1"),
        receive {ctor_ran, 1, 0} -> ok
        after 2000 -> error(ctor_not_run_on_first_activation) end,
        ?assertEqual({ok, 1}, nestd_cell:activation_count(Pid1)),
        {ok, S1} = nestd_cell:message(Pid1, <<"hello">>),
        ?assertEqual(1, maps:get(count, S1)),
        ?assertEqual(1, maps:get(ctor_runs, S1)),
        %% Shed, then next message path re-activates: constructor
        %% must run again, with preserved state.
        nestd_cell:shed(Pid1),
        wait_down(Pid1),
        {ok, Pid2} = nestd_cell:start_link(Class, "n1"),
        receive {ctor_ran, 2, 1} -> ok
        after 2000 -> error(ctor_not_rerun_after_shed) end,
        ?assertEqual({ok, 2}, nestd_cell:activation_count(Pid2)),
        {ok, S2} = nestd_cell:get_state(Pid2),
        ?assertEqual(1, maps:get(count, S2)),
        ?assertEqual([<<"hello">>], maps:get(messages, S2)),
        ?assertEqual(2, maps:get(ctor_runs, S2)),
        ?assertEqual(2, maps:get(activations, S2)),
        {ok, S3} = nestd_cell:message(Pid2, <<"again">>),
        ?assertEqual(2, maps:get(count, S3)),
        nestd_cell:shed(Pid2),
        wait_down(Pid2),
        %% Persisted activation count readable without activating.
        ?assertEqual({ok, 2},
                     nestd_cell:activation_count("default", Class, "n1")),
        %% Handler-module constructor.
        ok = nestd_cell:register_constructor(ModClass, ?MODULE),
        {ok, Pid3} = nestd_cell:start_link(ModClass, "m1"),
        {ok, S4} = nestd_cell:get_state(Pid3),
        ?assertEqual(1, maps:get(module_ctor, S4)),
        nestd_cell:shed(Pid3),
        wait_down(Pid3),
        %% Failing constructor fails activation, typed.
        ok = nestd_cell:register_constructor(
               BadClass, fun(_) -> {error, nope} end),
        ?assertEqual({error, {constructor_failed, BadClass, "b1", nope}},
                     nestd_cell:start_link(BadClass, "b1")),
        {error, {invalid_constructor, _}} =
            nestd_cell:register_constructor(BadClass, not_a_ctor)
    after
        nestd_cell:unregister_constructor(Class),
        nestd_cell:unregister_constructor(ModClass),
        nestd_cell:unregister_constructor(BadClass),
        restore_env(store_dir, OldDir),
        restore_env(idle_ms, OldIdle),
        restore_env(cell_state_backend, OldBackend)
    end.

restore_env(Key, undefined) -> application:unset_env(nestd, Key);
restore_env(Key, {ok, Value}) -> application:set_env(nestd, Key, Value).

gate_proof_ownership() ->
    {ok, Gate} = nestd_gate:start_link(),
    Self = self(),
    %% Delayed proof: reply held, ownership not re-read early.
    {ok, Ref} = nestd_gate:submit_proven(Gate, reply1,
        #{proof => fun() ->
                       Self ! {proof_waiting, self()},
                       receive go -> ok end
                   end,
          epoch => 7,
          ownership => fun() -> Self ! ownership_read, {ok, 7} end}),
    Worker = receive {proof_waiting, W} -> W
             after 2000 -> error(proof_not_started) end,
    ?assertEqual(1, nestd_gate:pending(Gate)),
    receive {gate_released, Ref, _} -> error(released_before_proof)
    after 150 -> ok end,
    receive ownership_read -> error(ownership_read_before_proof)
    after 50 -> ok end,
    Worker ! go,
    receive {gate_released, Ref, reply1} -> ok
    after 2000 -> error(not_released_after_proof) end,
    receive ownership_read -> ok
    after 1000 -> error(ownership_not_reread) end,
    ?assertEqual(0, nestd_gate:pending(Gate)),
    %% Failing proof: error reply, success never released,
    %% ownership not consulted.
    {ok, Ref2} = nestd_gate:submit_proven(Gate, reply2,
        #{proof => fun() -> {error, bucket_down} end,
          epoch => 7,
          ownership => fun() -> Self ! ownership_read2, {ok, 7} end}),
    receive {gate_failed, Ref2, {proof_failed, bucket_down}} -> ok
    after 2000 -> error(proof_failure_not_reported) end,
    receive {gate_released, Ref2, _} -> error(released_on_proof_failure)
    after 100 -> ok end,
    receive ownership_read2 -> error(ownership_read_on_proof_failure)
    after 50 -> ok end,
    %% Stale epoch on re-read: held reply fails, never released.
    {ok, Ref3} = nestd_gate:submit_proven(Gate, reply3,
        #{proof => fun() -> {ok, proof_term} end,
          epoch => 7,
          ownership => fun() -> {ok, 8} end}),
    receive {gate_failed, Ref3, {stale_epoch, 7, 8}} -> ok
    after 2000 -> error(stale_epoch_not_reported) end,
    receive {gate_released, Ref3, _} -> error(released_on_stale_epoch)
    after 100 -> ok end,
    ?assertEqual(0, nestd_gate:pending(Gate)),
    %% Synchronous form + invalid options.
    ?assertEqual({ok, r},
        nestd_gate:release_after_proven(r,
            #{proof => fun() -> ok end, epoch => e1,
              ownership => fun() -> e1 end})),
    ?assertEqual({error, {proof_failed, down}},
        nestd_gate:release_after_proven(r,
            #{proof => fun() -> {error, down} end, epoch => e1,
              ownership => fun() -> {ok, e1} end})),
    ?assertEqual({error, {stale_epoch, e1, e2}},
        nestd_gate:release_after_proven(r,
            #{proof => fun() -> ok end, epoch => e1,
              ownership => fun() -> {ok, e2} end})),
    ?assertEqual({error, {invalid_gate_options, ownership}},
        nestd_gate:submit_proven(Gate, r,
            #{proof => fun() -> ok end, epoch => e1})),
    nestd_gate:stop(Gate).

%% ---- fake HTTP server (gen_tcp, sequential) --------------------------
%% HandlerFactory(Port) -> fun(Path, Headers, Body) -> {Code, Headers, Body}
start_fake(HandlerFactory) ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false},
                                      {reuseaddr, true}, {packet, raw}]),
    {ok, Port} = inet:port(Listen),
    Handler = HandlerFactory(Port),
    Pid = spawn(fun() -> fake_accept(Listen, Handler) end),
    {Pid, Port}.

fake_accept(Listen, Handler) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            fake_handle(Sock, Handler),
            fake_accept(Listen, Handler);
        {error, _} -> ok
    end.

fake_handle(Sock, Handler) ->
    case fake_recv(Sock, <<>>) of
        {ok, Path, Headers, Body} ->
            {Code, RespHeaders, RespBody} = Handler(Path, Headers, Body),
            HeaderBin = iolist_to_binary(
                [["HTTP/1.1 ", integer_to_binary(Code), " X\r\n",
                  [[K, ": ", V, "\r\n"] || {K, V} <- RespHeaders],
                  "Content-Length: ", integer_to_binary(byte_size(RespBody)),
                  "\r\nConnection: close\r\n\r\n"]]),
            gen_tcp:send(Sock, [HeaderBin, RespBody]);
        _ -> ok
    end,
    gen_tcp:close(Sock).

fake_recv(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Body] ->
            Len = fake_content_length(Head),
            case byte_size(Body) >= Len of
                true ->
                    [Line | HeaderLines] = binary:split(Head, <<"\r\n">>, [global]),
                    [_Method, Path, _] = binary:split(Line, <<" ">>, [global]),
                    Headers = [{string:lowercase(binary_to_list(K)),
                                string:trim(binary_to_list(V))}
                               || L <- HeaderLines,
                                  [K, V] <- [binary:split(L, <<":">>)]],
                    {ok, binary_to_list(Path), Headers,
                     binary:part(Body, 0, Len)};
                false -> fake_recv_more(Sock, Acc)
            end;
        _ -> fake_recv_more(Sock, Acc)
    end.

fake_recv_more(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, Data} -> fake_recv(Sock, <<Acc/binary, Data/binary>>);
        E -> E
    end.

fake_content_length(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    case [L || L <- Lines, binary:match(string:lowercase(L),
                                        <<"content-length:">>) =/= nomatch] of
        [L | _] -> [_, V] = binary:split(L, <<":">>),
                   binary_to_integer(string:trim(V));
        [] -> 0
    end.
