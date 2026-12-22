%% Python worker handlers: registry of named Python entrypoints,
%% mirroring nestd_js_worker.
%%
%% Executor selection (contract key `executor`, default `container`):
%%   container     Primary path. Dispatch goes through a container exec fun
%%                 (injected, or nestd_container:exec/2 in a Docker container
%%                 via container_exec_fun/1). No exec fun = typed
%%                 {error, {container_unavailable, _}}, never a fake run.
%%   local         Local fallback: run the handler source in a
%%                 `python3` OS process (open_port). JSON request on
%%                 stdin (one line), JSON envelope on stdout. This is
%%                 a dev / no-Docker fallback, NOT a sandbox: it is a
%%                 plain python3 process on this host. Handler print()
%%                 is redirected to stderr, and the injected fetch()
%%                 helper is denied unless the host/URL prefix is in
%%                 `fetch_allowlist` (direct urllib imports are not
%%                 gated locally; use the container path for isolation).
%%   container_then_local VM first; fall back to local only when the container path
%%                 reports container_unavailable (or no exec fun exists).
%%
%% Local handler source convention (sync or async):
%%   def handler(req): return {...}
%%   async def handler(req): ...        (main/HANDLER also accepted)
%% Source comes from contract `source` (binary/list), or, if absent,
%% from reading the `entry` file on this host.
-module(nestd_python_worker).
-behaviour(gen_server).
-export([start_link/0, stop/0, register_handler/2, register_handler/3,
         unregister_handler/1, lookup/1, list_handlers/0,
         dispatch/2, dispatch/3, dispatch_local/2, validate_contract/1,
         executors/0, container_exec_fun/1, local_available/0, local_available/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(DEFAULT_TIMEOUT_MS, 5000).

executors() -> [container, local, container_then_local].

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
stop() ->
    case whereis(?MODULE) of
        undefined -> {error, not_started};
        _ -> gen_server:stop(?MODULE)
    end.

%% Contract: #{entry => "handler.py", image => "py-3" (opt),
%%             executor => container|local|container_then_local (opt, default container),
%%             source => binary() (opt, local executor),
%%             timeout_ms => pos_integer() (opt, local executor),
%%             fetch_allowlist => [HostOrUrlPrefix] (opt, local),
%%             python_path => path (opt, local; override lookup),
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
             {no_exec_fun, maps:get(entry, Contract, unknown)}}};
run(Fun, Contract, Req) ->
    try Fun(Contract, Req) of
        {ok, _} = Ok -> Ok;
        {error, {container_start_failed, _, R}} -> {error, {container_unavailable, R}};
        {error, _} = E -> E;
        Other -> {ok, Other}
    catch C:R -> {error, {container_exec_failed, {C, R}}}
    end.

container_exec_fun(Instance) ->
    fun(Contract, _Req) ->
        case whereis(nestd_container) of
            undefined -> {error, {container_unavailable, container_not_started}};
            _ ->
                Cmd = "python3 " ++ maps:get(entry, Contract),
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

%% ---- local python3 executor -----------------------------------------

local_available() -> local_available(#{}).
local_available(Contract) -> python_path(Contract).

python_path(Contract) ->
    case maps:get(python_path, Contract, none) of
        none ->
            case os:find_executable("python3") of
                false -> {error, {executor_unavailable, python3_not_found}};
                Path -> {ok, Path}
            end;
        P0 ->
            P = to_list(P0),
            case filelib:is_regular(P) of
                true -> {ok, P};
                false -> {error, {executor_unavailable,
                                  {python3_not_found, P}}}
            end
    end.

run_local(Contract, Req) ->
    case jsonable(Req) of
        false -> {error, {invalid_request, not_jsonable}};
        true ->
            case python_path(Contract) of
                {error, _} = E -> E;
                {ok, Python} -> run_local_python(Python, Contract, Req)
            end
    end.

run_local_python(Python, Contract, Req) ->
    case handler_source(Contract) of
        {error, _} = E -> E;
        {ok, Source} ->
            Timeout = maps:get(timeout_ms, Contract, ?DEFAULT_TIMEOUT_MS),
            SrcPath = tmp_path("nestd-py-src-", ".py"),
            RunnerPath = tmp_path("nestd-py-run-", ".py"),
            Allow = nestd_json:encode(
                      [to_binary(A) || A <-
                       maps:get(fetch_allowlist, Contract, [])]),
            case {file:write_file(SrcPath, Source),
                  file:write_file(RunnerPath, runner_source())} of
                {ok, ok} ->
                    Result = run_port(
                               Python,
                               [RunnerPath, SrcPath,
                                binary_to_list(Allow)],
                               <<(nestd_json:encode(Req))/binary, "\n">>,
                               Timeout),
                    file:delete(SrcPath), file:delete(RunnerPath),
                    decode_envelope(Result);
                {{error, R}, _} ->
                    file:delete(SrcPath), file:delete(RunnerPath),
                    {error, {local_script_write_failed, R}};
                {_, {error, R}} ->
                    file:delete(SrcPath), file:delete(RunnerPath),
                    {error, {local_script_write_failed, R}}
            end
    end.

handler_source(Contract) ->
    case maps:get(source, Contract, none) of
        none ->
            Entry = maps:get(entry, Contract),
            case file:read_file(Entry) of
                {ok, Bin} -> {ok, Bin};
                {error, enoent} -> {error, {local_source_missing, Entry}};
                {error, R} -> {error, {local_source_read_failed, Entry, R}}
            end;
        Src when is_binary(Src) -> {ok, Src};
        Src when is_list(Src) -> {ok, iolist_to_binary(Src)}
    end.

runner_source() ->
    <<"import sys, json, asyncio, contextlib, inspect\n"
      "from urllib.parse import urlparse\n"
      "src_path = sys.argv[1]\n"
      "allow = json.loads(sys.argv[2]) if len(sys.argv) > 2 else []\n"
      "real_stdout = sys.stdout\n"
      "def fetch(url, **kw):\n"
      "    host = urlparse(url).hostname or ''\n"
      "    if not any(a == '*' or a == host or url.startswith(a)\n"
      "               for a in allow):\n"
      "        raise RuntimeError('fetch_denied: ' + (host or url))\n"
      "    import urllib.request\n"
      "    with urllib.request.urlopen(url, timeout=10) as r:\n"
      "        return r.read().decode('utf-8', 'replace')\n"
      "def done(env):\n"
      "    real_stdout.write(json.dumps(env) + '\\n')\n"
      "    real_stdout.flush()\n"
      "try:\n"
      "    line = sys.stdin.readline()\n"
      "    req = json.loads(line) if line.strip() else None\n"
      "    with open(src_path, 'r', encoding='utf-8') as f:\n"
      "        source = f.read()\n"
      "    ns = {'__name__': 'nestd_handler', '__file__': src_path,\n"
      "          'fetch': fetch}\n"
      "    with contextlib.redirect_stdout(sys.stderr):\n"
      "        exec(compile(source, src_path, 'exec'), ns)\n"
      "        handler = (ns.get('handler') or ns.get('main')\n"
      "                   or ns.get('HANDLER'))\n"
      "        if not callable(handler):\n"
      "            raise RuntimeError('handler_not_defined')\n"
      "        result = handler(req)\n"
      "        if inspect.isawaitable(result):\n"
      "            result = asyncio.run(result)\n"
      "    done({'nestd_ok': True, 'result': result})\n"
      "except Exception as e:\n"
      "    done({'nestd_ok': False,\n"
      "          'error': type(e).__name__ + ': ' + str(e)})\n">>.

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
    if Remaining =< 0 -> kill_port(Port), {error, {python_timeout, Timeout}};
       true ->
           receive
               {Port, {data, Data}} ->
                   collect_port(Port, <<Acc/binary, Data/binary>>,
                                Deadline, Timeout);
               {Port, {exit_status, Status}} -> {ok, Status, Acc}
           after Remaining ->
               kill_port(Port), {error, {python_timeout, Timeout}}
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
            {error, {python_handler_error, Msg}};
        none when Status =:= 0 ->
            {error, {bad_executor_output, tail(Out)}};
        none ->
            {error, {python_exit, Status, tail(Out)}}
    end.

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
    Entry = maps:get(entry, Contract, none),
    Executor = norm_atom(maps:get(executor, Contract, container)),
    Timeout = maps:get(timeout_ms, Contract, ?DEFAULT_TIMEOUT_MS),
    Source = maps:get(source, Contract, none),
    Allow = maps:get(fetch_allowlist, Contract, []),
    cond_error(not valid_entry(Entry), {invalid_entry, Entry},
      cond_error(not lists:member(Executor, executors()),
                 {invalid_executor, Executor},
        cond_error(not (is_integer(Timeout) andalso Timeout > 0),
                   {invalid_timeout_ms, Timeout},
          cond_error(not (Source =:= none orelse is_binary(Source)
                          orelse is_list(Source)),
                     invalid_source,
            cond_error(not valid_allowlist(Allow),
                       invalid_fetch_allowlist, ok)))));
validate_contract(_) -> {error, invalid_contract}.

valid_allowlist(L) when is_list(L) ->
    lists:all(fun(A) -> is_binary(A) orelse is_list(A) end, L);
valid_allowlist(_) -> false.

cond_error(true, Reason, _) -> {error, Reason};
cond_error(false, _, Next) -> Next.

valid_entry(E) when is_binary(E) -> valid_entry(binary_to_list(E));
valid_entry(E) when is_list(E), E =/= [] ->
    lists:suffix(".py", E) andalso hd(E) =/= $/ andalso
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
    Norm = Contract#{entry := to_list(maps:get(entry, Contract)),
                     executor => norm_atom(maps:get(executor, Contract, container))},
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
