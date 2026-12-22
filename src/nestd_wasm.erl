%% Wasm handler registry + capability-gated dispatch.
%% Handler spec: #{bytes => Bin} | #{module_path => Path},
%%   capabilities => [sql|kv|queue|fetch|container_exec],
%%   limits => #{timeout_ms => pos_integer(), max_bytes => pos_integer()},
%%   executor => fun((Request, GuardedEnv) -> {ok,_}|{error,_})  (injection),
%%   backend => auto|wasmtime|node  (default auto),
%%   node_path => path (opt; override node lookup for node backend),
%%   container_image => term()  (recorded; does not fake execution)
%%
%% dispatch/3: capability is checked BEFORE any executor/env call.
%% The injected executor only ever sees a guarded env fun:
%% fun(Cap, Args) -> ... end, which re-checks the capability and only
%% then calls the real Env. Env may be fun(Cap, Args) or a map
%% Cap => fun(Args).
%%
%% Real execution backends (auto order): injected executor, then
%% wasmtime binary if present, then node WebAssembly fallback.
%% backend => wasmtime|node forces that backend (typed error if the
%% binary is absent; no silent substitution).
%%
%% Node fallback request forms (numeric args only):
%%   #{function => <<"add">>, args => [2, 3]}   (export key also ok,
%%                                                capability key optional)
%%   {call, <<"add">>, [2, 3]} | {<<"add">>, [2, 3]}
%% It instantiates the module bytes in a node process (no imports:
%% a module needing imports fails typed), calls the exported
%% function, and returns {ok, Number} (bigint results come back as
%% decimal binaries, undefined as null). Timeout kills the process.
%% Note: node WebAssembly is not a capability sandbox beyond the
%% wasm boundary itself; imports are empty, so the module gets no
%% host access through this path.
-module(nestd_wasm).
-export([register/2, unregister/1, lookup/1, list/0, dispatch/3,
         set_executor/2, validate_wasm/1, executor_available/0,
         executor_available/1, capabilities/0, backends/0]).

-define(TAB, nestd_wasm_handlers).
-define(CAPS, [sql, kv, queue, fetch, container_exec]).
-define(DEFAULT_TIMEOUT, 5000).
-define(DEFAULT_MAX_BYTES, 16777216).

capabilities() -> ?CAPS.
backends() -> [auto, wasmtime, node].

%% Registry lives in a public ETS table owned by a holder process so it
%% survives the registering process.
ensure_table() ->
    case ets:info(?TAB) of
        undefined ->
            Parent = self(),
            spawn(fun() ->
                      case catch ets:new(?TAB, [named_table, public, set]) of
                          ?TAB -> Parent ! {wasm_table_ready, self()}, holder();
                          _ -> Parent ! {wasm_table_ready, self()}
                      end
                  end),
            receive {wasm_table_ready, _} -> ok after 5000 -> ok end,
            case ets:info(?TAB) of
                undefined -> ensure_table();
                _ -> ok
            end;
        _ -> ok
    end.
holder() -> receive _ -> holder() end.

validate_wasm(<<0, "asm", _Ver:4/binary, _/binary>>) -> ok;
validate_wasm(Bin) when is_binary(Bin) -> {error, invalid_wasm_magic};
validate_wasm(_) -> {error, invalid_wasm_magic}.

register(Name, Spec) when is_map(Spec) ->
    ensure_table(),
    Caps = maps:get(capabilities, Spec, []),
    Limits = maps:get(limits, Spec, #{}),
    Backend = maps:get(backend, Spec, auto),
    case [C || C <- Caps, not lists:member(C, ?CAPS)] of
        [] ->
            case lists:member(Backend, backends()) of
                true -> register_bytes(Name, Spec, Caps, Limits, Backend);
                false -> {error, {invalid_backend, Backend}}
            end;
        Bad -> {error, {invalid_capabilities, Bad}}
    end;
register(_, _) -> {error, invalid_spec}.

register_bytes(Name, Spec, Caps, Limits, Backend) ->
    MaxBytes = maps:get(max_bytes, Limits, ?DEFAULT_MAX_BYTES),
    Loaded = case Spec of
        #{bytes := Bin} when is_binary(Bin) -> {ok, Bin, none};
        #{module_path := Path} ->
            case file:read_file(Path) of
                {ok, Bin} -> {ok, Bin, Path};
                {error, enoent} -> {error, {module_not_found, Path}};
                {error, R} -> {error, {module_read_failed, Path, R}}
            end;
        _ -> {error, missing_module}
    end,
    case Loaded of
        {error, _} = E -> E;
        {ok, Bytes, ModPath} ->
            case validate_wasm(Bytes) of
                {error, _} = E -> E;
                ok when byte_size(Bytes) > MaxBytes ->
                    {error, {module_too_large, byte_size(Bytes), MaxBytes}};
                ok ->
                    Handler = #{name => Name, bytes => Bytes,
                                module_path => ModPath,
                                capabilities => Caps, limits => Limits,
                                backend => Backend,
                                node_path => maps:get(node_path, Spec, none),
                                executor => maps:get(executor, Spec, none),
                                container_image => maps:get(container_image, Spec, none)},
                    ets:insert(?TAB, {Name, Handler}),
                    ok
            end
    end.

unregister(Name) -> ensure_table(), ets:delete(?TAB, Name), ok.
list() -> ensure_table(), [N || {N, _} <- ets:tab2list(?TAB)].
lookup(Name) ->
    ensure_table(),
    case ets:lookup(?TAB, Name) of
        [{_, H}] -> {ok, maps:without([bytes, executor], H)};
        [] -> {error, {handler_not_found, Name}}
    end.

%% Test/local executor injection. Fun(Request, GuardedEnv).
set_executor(Name, Fun) when is_function(Fun, 2) ->
    ensure_table(),
    case ets:lookup(?TAB, Name) of
        [{_, H}] -> ets:insert(?TAB, {Name, H#{executor := Fun}}), ok;
        [] -> {error, {handler_not_found, Name}}
    end;
set_executor(_, _) -> {error, invalid_executor}.

%% Which real backend would run: wasmtime preferred, node fallback.
executor_available() -> executor_available(auto).
executor_available(wasmtime) ->
    case os:find_executable("wasmtime") of
        false -> {error, {executor_unavailable, wasmtime_not_found}};
        Path -> {ok, {wasmtime, Path}}
    end;
executor_available(node) -> node_available(none);
executor_available(auto) ->
    case executor_available(wasmtime) of
        {ok, _} = Ok -> Ok;
        {error, _} -> node_available(none)
    end;
executor_available(Other) -> {error, {invalid_backend, Other}}.

node_available(none) ->
    case os:find_executable("node") of
        false -> {error, {executor_unavailable, node_not_found}};
        Path -> {ok, {node, Path}}
    end;
node_available(P0) ->
    P = to_list(P0),
    case filelib:is_regular(P) of
        true -> {ok, {node, P}};
        false -> {error, {executor_unavailable, {node_not_found, P}}}
    end.

dispatch(Name, Request, Env) ->
    ensure_table(),
    case ets:lookup(?TAB, Name) of
        [] -> {error, {handler_not_found, Name}};
        [{_, H}] ->
            Caps = maps:get(capabilities, H),
            case required_capability(Request) of
                {ok, Cap} ->
                    case lists:member(Cap, Caps) of
                        true -> execute(H, Request, Env);
                        false -> {error, {capability_denied, Cap}}
                    end;
                none -> execute(H, Request, Env)
            end
    end.

required_capability(#{capability := Cap}) -> {ok, Cap};
required_capability({call, _Fun, _Args}) -> none;
required_capability({Cap, _Op}) when is_atom(Cap) -> {ok, Cap};
required_capability({Cap, _Op, _Args}) when is_atom(Cap) -> {ok, Cap};
required_capability(_) -> none.

guarded_env(Caps, Env) ->
    fun(Cap, Args) ->
        case lists:member(Cap, Caps) of
            false -> {error, {capability_denied, Cap}};
            true -> call_env(Env, Cap, Args)
        end
    end.

call_env(Fun, Cap, Args) when is_function(Fun, 2) -> Fun(Cap, Args);
call_env(Env, Cap, Args) when is_map(Env) ->
    case maps:get(Cap, Env, none) of
        F when is_function(F, 1) -> F(Args);
        F when is_function(F, 2) -> F(Cap, Args);
        none -> {error, {env_capability_unavailable, Cap}}
    end;
call_env(_, Cap, _) -> {error, {env_capability_unavailable, Cap}}.

execute(H, Request, Env) ->
    case maps:get(executor, H) of
        Fun when is_function(Fun, 2) ->
            Guarded = guarded_env(maps:get(capabilities, H), Env),
            try Fun(Request, Guarded)
            catch C:R -> {error, {executor_crashed, C, R}} end;
        none -> execute_backend(H, Request)
    end.

execute_backend(H, Request) ->
    case maps:get(backend, H, auto) of
        wasmtime ->
            case executor_available(wasmtime) of
                {ok, {wasmtime, Path}} -> run_wasmtime(Path, H, Request);
                {error, _} = E -> E
            end;
        node ->
            case node_available(maps:get(node_path, H, none)) of
                {ok, {node, Path}} -> run_node(Path, H, Request);
                {error, _} = E -> E
            end;
        auto ->
            case executor_available(wasmtime) of
                {ok, {wasmtime, Path}} -> run_wasmtime(Path, H, Request);
                {error, _} ->
                    case node_available(maps:get(node_path, H, none)) of
                        {ok, {node, Path}} -> run_node(Path, H, Request);
                        {error, _} ->
                            {error, {executor_unavailable,
                                     no_wasm_executor}}
                    end
            end
    end.

%% ---- node WebAssembly fallback --------------------------------------

%% Normalise a call request; anything else is a typed error on this
%% backend (the wasmtime backend keeps its stdin-payload semantics).
call_request(#{function := F} = Req) ->
    call_request({call, F, maps:get(args, Req, [])});
call_request(#{export := F} = Req) ->
    call_request({call, F, maps:get(args, Req, [])});
call_request({call, F, Args}) -> check_call(F, Args);
call_request({F, Args}) when is_binary(F); is_list(F); is_atom(F) ->
    check_call(F, Args);
call_request(_) -> {error, invalid_call_request}.

check_call(F, Args) when is_list(Args) ->
    Name = to_binary(F),
    case Name =/= <<>> andalso
         lists:all(fun(A) -> is_number(A) end, Args) of
        true -> {ok, Name, Args};
        false -> {error, {invalid_call_args, Args}}
    end;
check_call(_, Args) -> {error, {invalid_call_args, Args}}.

run_node(Node, H, Request) ->
    case call_request(Request) of
        {error, _} = E -> E;
        {ok, FunName, Args} ->
            Timeout = maps:get(timeout_ms, maps:get(limits, H),
                               ?DEFAULT_TIMEOUT),
            Payload = nestd_json:encode(
                        #{<<"bytes_b64">> =>
                              base64:encode(maps:get(bytes, H)),
                          <<"function">> => FunName,
                          <<"args">> => Args}),
            Result = run_port(Node, ["-e", node_runner()],
                              <<Payload/binary, "\n">>, Timeout),
            decode_node_result(Result, FunName)
    end.

node_runner() ->
    "let buf='';process.stdin.setEncoding('utf8');"
    "process.stdin.on('data',async(c)=>{buf+=c;"
    "const i=buf.indexOf('\\n');if(i<0)return;process.stdin.pause();"
    "const done=(e)=>process.stdout.write(JSON.stringify(e)+'\\n',"
    "()=>process.exit(0));"
    "let stage='instantiate';"
    "try{const req=JSON.parse(buf.slice(0,i));"
    "const bytes=Buffer.from(req.bytes_b64,'base64');"
    "const {instance}=await WebAssembly.instantiate(bytes,{});"
    "stage='export';"
    "const fn=instance.exports[req.function];"
    "if(typeof fn!=='function')"
    "throw new Error('export_not_found: '+req.function);"
    "stage='call';"
    "const r=fn(...req.args);"
    "done({nestd_ok:true,result:"
    "typeof r==='bigint'?r.toString():"
    "(r===undefined?null:r)});"
    "}catch(e){done({nestd_ok:false,stage:stage,"
    "error:String((e&&e.message)||e)});}});".

decode_node_result({error, _} = E, _FunName) -> E;
decode_node_result({ok, Status, Out}, FunName) ->
    case find_envelope(Out) of
        {ok, #{<<"nestd_ok">> := true, <<"result">> := Result}}
          when is_number(Result); is_binary(Result); Result =:= null ->
            {ok, Result};
        {ok, #{<<"nestd_ok">> := true}} ->
            {error, {wasm_bad_result, FunName}};
        {ok, #{<<"nestd_ok">> := false, <<"stage">> := <<"export">>}} ->
            {error, {wasm_export_not_found, FunName}};
        {ok, #{<<"nestd_ok">> := false, <<"stage">> := <<"instantiate">>,
               <<"error">> := Msg}} ->
            {error, {wasm_instantiate_failed, Msg}};
        {ok, #{<<"nestd_ok">> := false, <<"error">> := Msg}} ->
            {error, {wasm_call_failed, Msg}};
        none when Status =:= 0 ->
            {error, {bad_executor_output, tail(Out)}};
        none ->
            {error, {executor_failed, Status, tail(Out)}}
    end.

%% ---- wasmtime backend ------------------------------------------------

run_wasmtime(Wasmtime, H, Request) ->
    Timeout = maps:get(timeout_ms, maps:get(limits, H), ?DEFAULT_TIMEOUT),
    {Path, Cleanup} = case maps:get(module_path, H) of
        none ->
            Tmp = filename:join("/tmp", "nestd-wasm-" ++ os:getpid() ++ "-" ++
                                integer_to_list(erlang:unique_integer([positive])) ++ ".wasm"),
            ok = file:write_file(Tmp, maps:get(bytes, H)),
            {Tmp, fun() -> file:delete(Tmp) end};
        P -> {P, fun() -> ok end}
    end,
    Payload = case Request of
                  B when is_binary(B) -> B;
                  M when is_map(M) -> nestd_json:encode(jsonable(M));
                  _ -> iolist_to_binary(io_lib:format("~p", [Request]))
              end,
    Result = run_port(Wasmtime, ["run", Path], Payload, Timeout,
                      stderr_to_stdout),
    Cleanup(),
    case Result of
        {ok, 0, Out} -> {ok, Out};
        {ok, Status, Out} -> {error, {executor_failed, Status, Out}};
        {error, _} = E -> E
    end.

jsonable(M) -> maps:map(fun(_, V) when is_atom(V) -> atom_to_binary(V, utf8);
                           (_, V) -> V end, M).

%% ---- port helpers -----------------------------------------------------

run_port(Exe, Args, Payload, Timeout) ->
    run_port(Exe, Args, Payload, Timeout, none).
run_port(Exe, Args, Payload, Timeout, Stderr) ->
    Opts = [{args, Args}, binary, exit_status, use_stdio] ++
           case Stderr of stderr_to_stdout -> [stderr_to_stdout];
                          none -> [] end,
    try open_port({spawn_executable, Exe}, Opts) of
        Port ->
            port_command(Port, Payload),
            Deadline = erlang:monotonic_time(millisecond) + Timeout,
            collect_port(Port, <<>>, Deadline, Timeout)
    catch C:R -> {error, {executor_spawn_failed, {C, R}}}
    end.

collect_port(Port, Acc, Deadline, Timeout) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    if Remaining =< 0 -> kill_port(Port),
                        {error, {executor_timeout, Timeout}};
       true ->
           receive
               {Port, {data, Data}} ->
                   collect_port(Port, <<Acc/binary, Data/binary>>,
                                Deadline, Timeout);
               {Port, {exit_status, Status}} -> {ok, Status, Acc}
           after Remaining ->
               kill_port(Port), {error, {executor_timeout, Timeout}}
           end
    end.

kill_port(Port) ->
    case erlang:port_info(Port, os_pid) of
        {os_pid, Pid} -> os:cmd("kill -9 " ++ integer_to_list(Pid) ++
                                " 2>/dev/null");
        _ -> ok
    end,
    catch port_close(Port),
    ok.

find_envelope(Out) ->
    Lines = [L || L <- binary:split(Out, <<"\n">>, [global]),
                  string:trim(L) =/= <<>>],
    find_envelope_rev(lists:reverse(Lines)).

find_envelope_rev([]) -> none;
find_envelope_rev([Line | Rest]) ->
    case catch nestd_json:decode(string:trim(Line)) of
        M = #{<<"nestd_ok">> := _} -> {ok, M};
        _ -> find_envelope_rev(Rest)
    end.

tail(Bin) when byte_size(Bin) =< 512 -> Bin;
tail(Bin) -> binary:part(Bin, byte_size(Bin) - 512, 512).

to_list(B) when is_binary(B) -> binary_to_list(B);
to_list(L) when is_list(L) -> L.
to_binary(B) when is_binary(B) -> B;
to_binary(L) when is_list(L) -> iolist_to_binary(L);
to_binary(A) when is_atom(A) -> atom_to_binary(A, utf8).
