%% JS worker handlers: registry of named JS entrypoints.
%%
%% Executor selection (contract key `executor`, default `container`):
%%   container     Primary path. Dispatch goes through a container exec fun
%%                 (injected, or nestd_container:exec/2 in a Docker container
%%                 via container_exec_fun/1). No exec fun = typed
%%                 {error, {container_unavailable, _}}, never a fake run.
%%   local         Local fallback: run the handler source in a `node`
%%                 OS process (open_port). JSON request on stdin (one
%%                 line), JSON envelope on stdout. This is a dev /
%%                 no-Docker fallback, NOT a sandbox: it is a plain node
%%                 process on this host. The prelude still gates the
%%                 obvious surfaces: console.* goes to stderr,
%%                 TextEncoder/TextDecoder and crypto.randomUUID are
%%                 provided, fetch is denied unless the host/URL prefix
%%                 is in `fetch_allowlist`, and require() only resolves
%%                 modules named in `node_shims`.
%%   container_then_local container first; fall back to local only when the container path
%%                 reports container_unavailable (or no exec fun exists).
%%                 Real container/handler errors are never masked by a retry.
%%
%% Local handler source convention (CommonJS style, may be async):
%%   module.exports = async (req) => ({...});
%%   exports.handler = (req) => ...;   const handler = (req) => ...;
%% Source comes from contract `source` (binary/list), or, if absent,
%% from reading the `entry` file on this host.
%% node_shims is an allowlist: only the named Node-compat shims may be
%% present; anything else (child_process, vm, worker_threads, ...) is
%% rejected at registration, before any dispatch.
-module(nestd_js_worker).
-behaviour(gen_server).
-export([start_link/0, stop/0, register_handler/2, register_handler/3,
         unregister_handler/1, lookup/1, list_handlers/0,
         dispatch/2, dispatch/3, dispatch_local/2, validate_contract/1,
         allowed_shims/0, runtimes/0, container_exec_fun/1, local_available/0,
         local_available/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(DEFAULT_TIMEOUT_MS, 5000).

runtimes() -> [node, deno, bun].
executors() -> [container, local, container_then_local].

allowed_shims() ->
    [buffer, crypto, events, fs, http, https, os, path,
     querystring, stream, string_decoder, timers, url, util, zlib].

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
stop() ->
    case whereis(?MODULE) of
        undefined -> {error, not_started};
        _ -> gen_server:stop(?MODULE)
    end.

%% Contract: #{runtime => node|deno|bun, entry => "index.js",
%%             node_shims => [fs, path], image => "js-node" (opt),
%%             executor => container|local|container_then_local (opt, default container),
%%             source => binary() (opt, local executor),
%%             timeout_ms => pos_integer() (opt, local executor),
%%             fetch_allowlist => [HostOrUrlPrefix] (opt, local),
%%             node_path => path (opt, local; override node lookup),
%%             exec_fun => fun((Contract, Req) -> {ok,_}|{error,_}) (opt)}
register_handler(Name, Contract) -> register_handler(Name, Contract, none).
register_handler(Name, Contract, ExecFun) ->
    case validate_contract(Contract) of
        ok -> call({register, Name, Contract, ExecFun});
        {error, _} = E -> E
    end.
unregister_handler(Name) -> call({unregister, Name}).
lookup(Name) -> call({lookup, Name}).
list_handlers() -> call(list).

dispatch(Name, Req) -> dispatch(Name, Req, none).
dispatch(Name, Req, ExecFun) ->
    case lookup(Name) of
        {ok, Contract, RegisteredFun} ->
            Fun = first_fun([ExecFun, RegisteredFun,
                             maps:get(exec_fun, Contract, none)]),
            case maps:get(executor, Contract, container) of
                local -> run_local(Contract, Req);
                container -> run(Fun, Contract, Req);
                container_then_local ->
                    case run(Fun, Contract, Req) of
                        {error, {container_unavailable, _}} ->
                            run_local(Contract, Req);
                        Other -> Other
                    end
            end;
        {error, _} = E -> E
    end.

%% Force the local node executor for a registered handler,
%% regardless of its configured executor.
dispatch_local(Name, Req) ->
    case lookup(Name) of
        {ok, Contract, _} -> run_local(Contract, Req);
        {error, _} = E -> E
    end.

first_fun([]) -> none;
first_fun([F | _]) when is_function(F, 2) -> F;
first_fun([_ | Rest]) -> first_fun(Rest).

run(none, Contract, _Req) ->
    {error, {container_unavailable,
             {no_exec_fun, maps:get(runtime, Contract, unknown)}}};
run(Fun, Contract, Req) ->
    try Fun(Contract, Req) of
        {ok, _} = Ok -> Ok;
        {error, {container_start_failed, _, R}} -> {error, {container_unavailable, R}};
        {error, _} = E -> E;
        Other -> {ok, Other}
    catch C:R -> {error, {container_exec_failed, {C, R}}}
    end.

%% Default exec fun: run the entrypoint inside a running
%% Docker container instance via container exec.
container_exec_fun(Instance) ->
    fun(Contract, Req) ->
        case whereis(nestd_container) of
            undefined -> {error, {container_unavailable, container_not_started}};
            _ ->
                Cmd = runtime_cmd(maps:get(runtime, Contract)) ++ " " ++
                      maps:get(entry, Contract),
                _ = Req,
                case nestd_container:exec(Instance, Cmd) of
                    {ok, Out} -> {ok, Out};
                    {error, {not_running, S}} ->
                        {error, {container_unavailable, {not_running, S}}};
                    {error, not_found} ->
                        {error, {container_unavailable, {instance_not_found, Instance}}};
                    {error, _} = E -> E
                end
        end
    end.

runtime_cmd(node) -> "node";
runtime_cmd(deno) -> "deno run --no-prompt";
runtime_cmd(bun) -> "bun run";
runtime_cmd(Other) -> atom_to_list(Other).

%% ---- local node executor -------------------------------------------

local_available() -> local_available(#{}).
local_available(Contract) -> node_path(Contract).

node_path(Contract) ->
    case maps:get(node_path, Contract, none) of
        none ->
            case os:find_executable("node") of
                false -> {error, {executor_unavailable, node_not_found}};
                Path -> {ok, Path}
            end;
        P0 ->
            P = to_list(P0),
            case filelib:is_regular(P) of
                true -> {ok, P};
                false -> {error, {executor_unavailable,
                                  {node_not_found, P}}}
            end
    end.

run_local(Contract, Req) ->
    case jsonable(Req) of
        false -> {error, {invalid_request, not_jsonable}};
        true ->
            case node_path(Contract) of
                {error, _} = E -> E;
                {ok, Node} -> run_local_node(Node, Contract, Req)
            end
    end.

run_local_node(Node, Contract, Req) ->
    case handler_source(Contract) of
        {error, _} = E -> E;
        {ok, Source} ->
            Timeout = maps:get(timeout_ms, Contract, ?DEFAULT_TIMEOUT_MS),
            Script = iolist_to_binary(
                       [prelude(Contract), Source, bootstrap()]),
            Tmp = tmp_path("nestd-js-", ".cjs"),
            case file:write_file(Tmp, Script) of
                {error, R} -> {error, {local_script_write_failed, R}};
                ok ->
                    Result = run_port(Node, [Tmp],
                                      <<(nestd_json:encode(Req))/binary,
                                        "\n">>, Timeout),
                    file:delete(Tmp),
                    decode_envelope(Result)
            end
    end.

handler_source(Contract) ->
    case maps:get(source, Contract, none) of
        none ->
            Entry = maps:get(entry, Contract),
            case file:read_file(Entry) of
                {ok, Bin} -> {ok, Bin};
                {error, enoent} ->
                    {error, {local_source_missing, Entry}};
                {error, R} -> {error, {local_source_read_failed, Entry, R}}
            end;
        Src when is_binary(Src) -> {ok, Src};
        Src when is_list(Src) -> {ok, iolist_to_binary(Src)}
    end.

prelude(Contract) ->
    Allow = [to_binary(A) || A <- maps:get(fetch_allowlist, Contract, [])],
    Shims = [atom_to_binary(S, utf8)
             || S <- maps:get(node_shims, Contract, [])],
    ["const __nestdAllow = ", nestd_json:encode(Allow), ";\n",
     "const __nestdShims = ", nestd_json:encode(Shims), ";\n",
     "const __nestdRequire = require;\n",
     "for (const __m of ['log','info','debug']) "
     "console[__m] = (...a) => console.error(...a);\n",
     "if (typeof TextEncoder === 'undefined') "
     "globalThis.TextEncoder = __nestdRequire('util').TextEncoder;\n",
     "if (typeof TextDecoder === 'undefined') "
     "globalThis.TextDecoder = __nestdRequire('util').TextDecoder;\n",
     "if (!globalThis.crypto || !globalThis.crypto.randomUUID) {\n",
     "  const __c = __nestdRequire('crypto');\n",
     "  globalThis.crypto = { randomUUID: () => __c.randomUUID(),\n",
     "    getRandomValues: (a) => __c.randomFillSync(a) };\n}\n",
     "const __nestdFetch = globalThis.fetch;\n",
     "globalThis.fetch = async (input, init) => {\n",
     "  const url = typeof input === 'string' ? input\n",
     "    : (input && input.url) || String(input);\n",
     "  let host = '';\n",
     "  try { host = new URL(url).hostname; } catch (_) {}\n",
     "  const ok = __nestdAllow.some((a) => a === '*' || a === host\n",
     "    || url.startsWith(a));\n",
     "  if (!ok) throw new Error('fetch_denied: ' + (host || url));\n",
     "  if (!__nestdFetch) throw new Error('fetch_unavailable');\n",
     "  return __nestdFetch(input, init);\n};\n",
     "const __nestdShimRequire = (name) => {\n",
     "  const base = String(name).replace(/^node:/, '');\n",
     "  if (__nestdShims.includes(base)) return __nestdRequire(name);\n",
     "  throw new Error('require_denied: ' + name);\n};\n",
     "const __nestdModule = { exports: {} };\n",
     "try {\n(function (module, exports, require) {\n"].

bootstrap() ->
    ["\n;if (typeof handler !== 'undefined' &&\n",
     "    typeof module.exports !== 'function' &&\n",
     "    !module.exports.handler && !module.exports.default)\n",
     "  module.exports = handler;\n",
     "})(__nestdModule, __nestdModule.exports, __nestdShimRequire);\n",
     "} catch (__e) {\n",
     "  __nestdRequire('fs').writeSync(1, JSON.stringify(\n",
     "    { nestd_ok: false,\n",
     "      error: String((__e && __e.message) || __e) }) + '\\n');\n",
     "  process.exit(0);\n}\n",
     "const __nestdHandler =\n",
     "  typeof __nestdModule.exports === 'function'\n",
     "    ? __nestdModule.exports\n",
     "    : (__nestdModule.exports.handler\n",
     "       || __nestdModule.exports.default);\n",
     "let __nestdBuf = '';\n",
     "process.stdin.setEncoding('utf8');\n",
     "process.stdin.on('data', async (chunk) => {\n",
     "  __nestdBuf += chunk;\n",
     "  const i = __nestdBuf.indexOf('\\n');\n",
     "  if (i < 0) return;\n",
     "  process.stdin.pause();\n",
     "  const line = __nestdBuf.slice(0, i);\n",
     "  const done = (env) => process.stdout.write(\n",
     "    JSON.stringify(env) + '\\n', () => process.exit(0));\n",
     "  try {\n",
     "    if (typeof __nestdHandler !== 'function')\n",
     "      throw new Error('handler_not_exported');\n",
     "    const req = JSON.parse(line);\n",
     "    const result = await __nestdHandler(req);\n",
     "    done({ nestd_ok: true,\n",
     "           result: result === undefined ? null : result });\n",
     "  } catch (e) {\n",
     "    done({ nestd_ok: false,\n",
     "           error: String((e && e.message) || e) });\n",
     "  }\n",
     "});\n"].

%% ---- port / envelope helpers ----------------------------------------

run_port(Exe, Args, Payload, Timeout) ->
    try open_port({spawn_executable, Exe},
                  [{args, Args}, binary, exit_status, use_stdio]) of
        Port ->
            port_command(Port, Payload),
            Deadline = erlang:monotonic_time(millisecond) + Timeout,
            collect_port(Port, <<>>, Deadline, Timeout)
    catch C:R -> {error, {executor_spawn_failed, {C, R}}}
    end.

collect_port(Port, Acc, Deadline, Timeout) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    if Remaining =< 0 -> kill_port(Port), {error, {js_timeout, Timeout}};
       true ->
           receive
               {Port, {data, Data}} ->
                   collect_port(Port, <<Acc/binary, Data/binary>>,
                                Deadline, Timeout);
               {Port, {exit_status, Status}} -> {ok, Status, Acc}
           after Remaining ->
               kill_port(Port), {error, {js_timeout, Timeout}}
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

decode_envelope({error, _} = E) -> E;
decode_envelope({ok, Status, Out}) ->
    case find_envelope(Out) of
        {ok, #{<<"nestd_ok">> := true, <<"result">> := Result}} ->
            {ok, Result};
        {ok, #{<<"nestd_ok">> := false, <<"error">> := Msg}} ->
            {error, {js_handler_error, Msg}};
        none when Status =:= 0 ->
            {error, {bad_executor_output, tail(Out)}};
        none ->
            {error, {js_exit, Status, tail(Out)}}
    end.

%% Last stdout line that decodes to an envelope map wins, so stray
%% handler stdout cannot be mistaken for the reply.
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

tmp_path(Prefix, Ext) ->
    filename:join("/tmp", Prefix ++ os:getpid() ++ "-" ++
                  integer_to_list(erlang:unique_integer([positive])) ++ Ext).

jsonable(M) when is_map(M) ->
    lists:all(fun({K, V}) -> (is_atom(K) orelse is_binary(K))
                             andalso jsonable(V)
              end, maps:to_list(M));
jsonable(L) when is_list(L) -> lists:all(fun jsonable/1, L);
jsonable(B) when is_binary(B) -> true;
jsonable(N) when is_number(N) -> true;
jsonable(A) when is_atom(A) -> true;
jsonable(_) -> false.

%% ---- validation -----------------------------------------------------

validate_contract(Contract) when is_map(Contract) ->
    Runtime = norm_atom(maps:get(runtime, Contract, none)),
    Entry = maps:get(entry, Contract, none),
    Shims0 = maps:get(node_shims, Contract, []),
    Shims = case is_list(Shims0) of
                true -> [norm_atom(S) || S <- Shims0];
                false -> []
            end,
    Denied = [S || S <- Shims, not lists:member(S, allowed_shims())],
    Executor = norm_atom(maps:get(executor, Contract, container)),
    Timeout = maps:get(timeout_ms, Contract, ?DEFAULT_TIMEOUT_MS),
    Source = maps:get(source, Contract, none),
    Allow = maps:get(fetch_allowlist, Contract, []),
    cond_error(not lists:member(Runtime, runtimes()),
               {invalid_runtime, Runtime},
      cond_error(not valid_entry(Entry), {invalid_entry, Entry},
        cond_error(Denied =/= [], {denied_node_shims, Denied},
          cond_error(not is_list(Shims0), invalid_node_shims,
            cond_error(not lists:member(Executor, executors()),
                       {invalid_executor, Executor},
              cond_error(not (is_integer(Timeout) andalso Timeout > 0),
                         {invalid_timeout_ms, Timeout},
                cond_error(not (Source =:= none orelse is_binary(Source)
                                orelse is_list(Source)),
                           invalid_source,
                  cond_error(not valid_allowlist(Allow),
                             invalid_fetch_allowlist, ok))))))));
validate_contract(_) -> {error, invalid_contract}.

valid_allowlist(L) when is_list(L) ->
    lists:all(fun(A) -> is_binary(A) orelse is_list(A) end, L);
valid_allowlist(_) -> false.

cond_error(true, Reason, _) -> {error, Reason};
cond_error(false, _, Next) -> Next.

valid_entry(E) when is_binary(E) -> valid_entry(binary_to_list(E));
valid_entry(E) when is_list(E), E =/= [] ->
    ExtOk = lists:any(fun(X) -> lists:suffix(X, E) end,
                      [".js", ".mjs", ".cjs"]),
    ExtOk andalso hd(E) =/= $/ andalso
        string:find(E, "..") =:= nomatch;
valid_entry(_) -> false.

to_list(B) when is_binary(B) -> binary_to_list(B);
to_list(L) when is_list(L) -> L.
to_binary(B) when is_binary(B) -> B;
to_binary(L) when is_list(L) -> iolist_to_binary(L).

norm_atom(A) when is_atom(A) -> A;
norm_atom(B) when is_binary(B) ->
    try binary_to_existing_atom(B) catch _:_ -> B end;
norm_atom(L) when is_list(L) ->
    try list_to_existing_atom(L) catch _:_ -> L end;
norm_atom(Other) -> Other.

call(Msg) ->
    case whereis(?MODULE) of
        undefined -> {error, registry_not_started};
        _ -> gen_server:call(?MODULE, Msg)
    end.

init([]) -> {ok, #{}}.
handle_call({register, Name, Contract, ExecFun}, _From, M) ->
    Norm = Contract#{runtime := norm_atom(maps:get(runtime, Contract)),
                     entry := to_list(maps:get(entry, Contract)),
                     executor => norm_atom(maps:get(executor, Contract, container)),
                     node_shims => [norm_atom(S) || S <-
                                     maps:get(node_shims, Contract, [])]},
    {reply, ok, M#{Name => {Norm, ExecFun}}};
handle_call({unregister, Name}, _From, M) ->
    {reply, ok, maps:remove(Name, M)};
handle_call({lookup, Name}, _From, M) ->
    case maps:get(Name, M, none) of
        none -> {reply, {error, {handler_not_found, Name}}, M};
        {Contract, ExecFun} -> {reply, {ok, Contract, ExecFun}, M}
    end;
handle_call(list, _From, M) -> {reply, maps:keys(M), M};
handle_call(_, _From, M) -> {reply, {error, unknown_call}, M}.
handle_cast(_, M) -> {noreply, M}.
handle_info(_, M) -> {noreply, M}.
