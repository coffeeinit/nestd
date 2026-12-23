%% Container/sandbox API. Backend is Docker only (Engine API over
%% unix socket via nestd_docker; a Podman compat socket speaks the
%% same API and is accepted as runtime=podman). `fake` is an
%% in-memory backend for tests only. Dynamic/untrusted code
%% isolation = a Docker container; there is no other sandbox.
%%
%% Lifecycle: start/stop/destroy/exec/ports/files, pause/unpause,
%% sleep (pause) / wake (unpause or start), snapshot (pause +
%% commit to image + unpause) / restore_snapshot (recreate from the
%% committed image). Instance limits + deny-by-default firewall
%% allowlist (private/metadata ranges always denied).
%% Fail-closed: absent daemon = typed docker_unavailable, disabled
%% feature = {error, {feature_disabled, container}}.
-module(nestd_container).
-behaviour(gen_server).
-export([start_link/0, start/2, stop/1, destroy/1, exec/2,
         expose_port/2, expose_port/3, ports/1, file_put/3, file_get/2,
         pause/1, unpause/1, sleep/1, wake/1, wake/2,
         snapshot/1, snapshot/2, restore_snapshot/1,
         status/1, list/0, firewall_rules/1, private_ranges/0,
         validate_config/1, backends/0, hardened_config/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(CALL_TIMEOUT, 180000).

backends() -> [docker, podman, fake].

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
start(Name, Config) ->
    gen_server:call(?MODULE, {start, Name, Config}, ?CALL_TIMEOUT).
%% Stop must outlast daemon stop_timeout + kill fallback; the old
%% 5s default gen_server:call timeout was the snapshot-stop bug.
stop(Name) -> gen_server:call(?MODULE, {stop, Name}, ?CALL_TIMEOUT).
destroy(Name) -> gen_server:call(?MODULE, {destroy, Name}, ?CALL_TIMEOUT).
exec(Name, Cmd) -> gen_server:call(?MODULE, {exec, Name, Cmd}, ?CALL_TIMEOUT).
expose_port(Name, Port) -> expose_port(Name, Port, Port).
expose_port(Name, GuestPort, HostPort) ->
    gen_server:call(?MODULE, {expose_port, Name, GuestPort, HostPort},
                    ?CALL_TIMEOUT).
ports(Name) -> gen_server:call(?MODULE, {ports, Name}).
file_put(Name, Path, Bin) ->
    gen_server:call(?MODULE, {file_put, Name, Path, Bin}, ?CALL_TIMEOUT).
file_get(Name, Path) ->
    gen_server:call(?MODULE, {file_get, Name, Path}, ?CALL_TIMEOUT).
pause(Name) -> gen_server:call(?MODULE, {pause, Name}, ?CALL_TIMEOUT).
unpause(Name) -> gen_server:call(?MODULE, {unpause, Name}, ?CALL_TIMEOUT).
sleep(Name) -> gen_server:call(?MODULE, {sleep, Name}, ?CALL_TIMEOUT).
wake(Name) -> wake(Name, #{}).
%% wake/2 Opts: #{from_snapshot => true} recreates from the last
%% snapshot image instead of unpausing/starting in place.
wake(Name, Opts) -> gen_server:call(?MODULE, {wake, Name, Opts}, ?CALL_TIMEOUT).
snapshot(Name) -> snapshot(Name, #{}).
snapshot(Name, Opts) ->
    gen_server:call(?MODULE, {snapshot, Name, Opts}, ?CALL_TIMEOUT).
restore_snapshot(Name) ->
    gen_server:call(?MODULE, {restore_snapshot, Name}, ?CALL_TIMEOUT).
status(Name) -> gen_server:call(?MODULE, {status, Name}).
list() -> gen_server:call(?MODULE, list).

private_ranges() ->
    [<<"10.0.0.0/8">>, <<"172.16.0.0/12">>, <<"192.168.0.0/16">>,
     <<"127.0.0.0/8">>, <<"169.254.0.0/16">>, <<"100.64.0.0/10">>,
     <<"::1/128">>, <<"fc00::/7">>, <<"fe80::/10">>].

firewall_rules(Config) ->
    Allow = maps:get(allow, Config, []),
    Internet = maps:get(enable_internet, Config, false),
    DenyPrivate = [<<"ip daddr ", R/binary, " drop">>
                   || R <- private_ranges(),
                      binary:match(R, <<":">>) =:= nomatch],
    AllowRules = [allow_rule(A) || A <- Allow],
    InternetRule = case Internet of
                       true -> [<<"ct state established,related accept">>,
                                <<"oifname != \"lo\" accept">>];
                       false -> []
                   end,
    [<<"table inet nestd {">>,
     <<"  chain forward { type filter hook forward priority 0; policy drop;">>]
     ++ [<<"    ", R/binary>> || R <- DenyPrivate ++ AllowRules ++ InternetRule]
     ++ [<<"  }">>, <<"}">>].

%% Strict IP:port only: a hostname or metacharacters in an nft
%% rule would be rule injection. Invalid entries become comments.
allow_rule(Entry) when is_binary(Entry) ->
    case binary:split(Entry, <<":">>, [global]) of
        [Host, Port] ->
            case {inet:parse_address(binary_to_list(Host)),
                  (catch binary_to_integer(Port))} of
                {{ok, {_, _, _, _}}, P} when is_integer(P), P > 0, P =< 65535 ->
                    case integer_to_binary(P) =:= Port of
                        true ->
                            <<"ip daddr ", Host/binary, " tcp dport ",
                              Port/binary, " accept">>;
                        false -> <<"# invalid allow entry">>
                    end;
                _ -> <<"# invalid allow entry">>
            end;
        _ -> <<"# invalid allow entry">>
    end;
allow_rule(Entry) when is_list(Entry) ->
    allow_rule(list_to_binary(Entry));
allow_rule(_Entry) -> <<"# invalid allow entry">>.

%% Privileged container options are operator-only: rejected
%% unless Config has operator => true, app env
%% container_operator_opts=true, or NESTD_CONTAINER_OPERATOR_OPTS=1.
%% Fake backend is test-only: refused unless NESTD_ALLOW_FAKE=1.
operator_opts_allowed(Config) ->
    maps:get(operator, Config, false) =:= true orelse
    application:get_env(nestd, container_operator_opts, false) =:= true orelse
    os:getenv("NESTD_CONTAINER_OPERATOR_OPTS") =:= "1".
privileged_keys() ->
    [binds, cap_add, networks, host_config, dns, docker_socket,
     privileged, security_opt, extra_hosts, hostname].
validate_config(Config) when not is_map(Config) ->
    {error, {invalid_config, not_a_map}};
validate_config(Config) ->
    Backend = backend_of(Config),
    Checks = [{vcpu, maps:get(vcpu, Config, 1),
               fun(V) -> is_number(V) andalso V >= 1 andalso V =< 32 end},
              {mem_mib, maps:get(mem_mib, Config, 512),
               fun(V) -> is_number(V) andalso V >= 64 andalso V =< 65536 end},
              {max_instances, maps:get(max_instances, Config, 1),
               fun(V) -> is_integer(V) andalso V >= 1 end},
              {backend, Backend,
               fun(V) -> lists:member(V, backends()) end}],
    Bad = [K || {K, V, F} <- Checks, not F(V)],
    Priv = case operator_opts_allowed(Config) of
               true -> [];
               false ->
                   [K || K <- privileged_keys(), maps:is_key(K, Config)] ++
                   case maps:get(network_mode, Config, none) of
                       none -> [];
                       "none" -> [];
                       <<"none">> -> [];
                       _ -> [network_mode]
                   end
           end,
    FakeBad = Backend =:= fake andalso os:getenv("NESTD_ALLOW_FAKE") =/= "1",
    if Bad =/= [] ->
           case Bad of
               [backend] -> {error, {unsupported_backend, Backend}};
               _ -> {error, {invalid_config, Bad}}
           end;
       Priv =/= [] ->
           {error, {operator_opts_required, lists:usort(Priv)}};
       FakeBad ->
           {error, {fake_backend_disabled, set_NESTD_ALLOW_FAKE_1_for_tests}};
       true -> ok
    end.

%% Secure create defaults applied over user config: network none,
%% cap_drop ALL, no-new-privileges, pids limit, vcpu/mem translated,
%% published ports bound to 127.0.0.1 unless operator supplied host_ip.
hardened_config(Config) ->
    Ports = [case P of
                 {H, C} -> #{host => H, container => C,
                             host_ip => "127.0.0.1"};
                 {H, C, Proto} -> #{host => H, container => C,
                                    proto => Proto,
                                    host_ip => "127.0.0.1"};
                 M when is_map(M) ->
                     case maps:is_key(host_ip, M) of
                         true -> M;
                         false -> M#{host_ip => "127.0.0.1"}
                     end
             end || P <- maps:get(ports, Config, [])],
    Base = #{network_mode => maps:get(network_mode, Config, "none"),
             cap_drop => maps:get(cap_drop, Config, ["ALL"]),
             security_opt => maps:get(security_opt, Config,
                                      ["no-new-privileges:true"]),
             pids_limit => maps:get(pids_limit, Config, 256),
             memory_bytes => maps:get(memory_bytes, Config,
                               round(maps:get(mem_mib, Config, 512)
                                     * 1048576)),
             nano_cpus => maps:get(nano_cpus, Config,
                            round(maps:get(vcpu, Config, 1)
                                  * 1000000000)),
             ports => Ports},
    maps:merge(Config, Base).

init([]) -> {ok, #{instances => #{}}}.

valid_name(Name) when is_list(Name), Name =/= "",
                      length(Name) =< 128 ->
    lists:all(fun(C) -> C > 32 andalso C < 127 andalso
                        C =/= $/ andalso C =/= $\\ end, Name);
valid_name(_) -> false.
valid_port(P) -> is_integer(P) andalso P >= 1 andalso P =< 65535.
%% Host port 0 = ephemeral assignment (legacy expose_port/3).
valid_host_port(P) -> is_integer(P) andalso P >= 0 andalso P =< 65535.

handle_call({start, Name, Config}, _From, S) ->
    Instances = maps:get(instances, S),
    {Class, Max} = case Config of
                       M when is_map(M) ->
                           {maps:get(class, M, "default"),
                            maps:get(max_instances, M, 1)};
                       _ -> {"default", 1}
                   end,
    %% Instance limit counts every live instance of the class,
    %% not just running ones: pausing/sleeping must not free a
    %% slot for unbounded starts (SEP-C).
    Live = length([1 || {_, I} <- maps:to_list(Instances),
                         maps:get(class, I) =:= Class]),
    Result = case nestd_features:check(container) of
                 {error, _} = E -> E;
                 ok ->
                     case {valid_name(Name), validate_config(Config)} of
                         {false, _} ->
                             {error, {invalid_name, Name}};
                         {_, {error, _} = E} -> E;
                         {true, ok} ->
                             case maps:is_key(Name, Instances) of
                                 true ->
                                     {error, {already_exists, Name}};
                                 false when Live >= Max ->
                                     {error,
                                      {instance_limit, Class, Max}};
                                 false -> boot(Name, Config)
                             end
                     end
             end,
    case Result of
        {ok, Inst} ->
            {reply, {ok, Name}, S#{instances := Instances#{Name => Inst}}};
        {error, _} = Err -> {reply, Err, S}
    end;
handle_call({stop, Name}, _From, S) ->
    update(Name, S, fun(Inst) ->
        case stop_instance(Inst) of
            ok -> {ok, Inst#{state := stopped}};
            {error, _} = E -> E
        end end);
handle_call({destroy, Name}, _From, S) ->
    Instances = maps:get(instances, S),
    case maps:get(Name, Instances, none) of
        none -> ok;
        Inst -> destroy_instance(Inst)
    end,
    {reply, ok, S#{instances := maps:remove(Name, Instances)}};
handle_call({exec, Name, Cmd}, _From, S) ->
    {reply, with_running(Name, S, fun(Inst) -> exec_instance(Inst, Cmd) end), S};
handle_call({expose_port, Name, GuestPort, HostPort}, _From, S) ->
    Instances = maps:get(instances, S),
    case {valid_port(GuestPort), valid_host_port(HostPort),
          maps:get(Name, Instances, none)} of
        {false, _, _} ->
            {reply, {error, {invalid_port, GuestPort}}, S};
        {_, false, _} ->
            {reply, {error, {invalid_port, HostPort}}, S};
        {_, _, none} -> {reply, {error, not_found}, S};
        {_, _, Inst} ->
            Ports = lists:usort([GuestPort | maps:get(ports, Inst, [])]),
            {reply, ok,
             S#{instances := Instances#{Name => Inst#{ports := Ports}}}}
    end;
handle_call({ports, Name}, _From, S) ->
    {reply, case maps:get(Name, maps:get(instances, S), none) of
                none -> {error, not_found};
                Inst -> {ok, maps:get(ports, Inst, [])}
            end, S};
handle_call({file_put, Name, Path, Bin}, _From, S) ->
    {reply, with_running(Name, S,
             fun(Inst) -> file_put_instance(Inst, Path, Bin) end), S};
handle_call({file_get, Name, Path}, _From, S) ->
    {reply, with_running(Name, S,
             fun(Inst) -> file_get_instance(Inst, Path) end), S};
handle_call({pause, Name}, _From, S) ->
    update(Name, S, fun(Inst) -> pause_instance(Inst, paused) end);
handle_call({unpause, Name}, _From, S) ->
    update(Name, S, fun(Inst) -> unpause_instance(Inst) end);
handle_call({sleep, Name}, _From, S) ->
    update(Name, S, fun(Inst) -> pause_instance(Inst, sleeping) end);
handle_call({wake, Name, Opts}, _From, S) ->
    update(Name, S, fun(Inst) ->
        case maps:get(from_snapshot, Opts, false) of
            true -> restore_instance(Name, Inst);
            false ->
                case maps:get(state, Inst) of
                    St when St =:= sleeping; St =:= paused ->
                        unpause_instance(Inst);
                    stopped -> start_instance(Inst);
                    running -> {ok, Inst}
                end
        end end);
handle_call({snapshot, Name, Opts}, _From, S) ->
    Instances = maps:get(instances, S),
    case maps:get(Name, Instances, none) of
        none -> {reply, {error, not_found}, S};
        Inst ->
            case snapshot_instance(Name, Inst, Opts) of
                {ok, Image, Inst2} ->
                    {reply, {ok, Image},
                     S#{instances := Instances#{Name := Inst2}}};
                {error, _} = E -> {reply, E, S}
            end
    end;
handle_call({restore_snapshot, Name}, _From, S) ->
    update(Name, S, fun(Inst) -> restore_instance(Name, Inst) end);
handle_call({status, Name}, _From, S) ->
    {reply, case maps:get(Name, maps:get(instances, S), none) of
                none -> {error, not_found};
                Inst -> {ok, maps:with([state, class, ports, backend,
                                        image, snapshot_image], Inst)}
            end, S};
handle_call(list, _From, S) ->
    {reply, maps:keys(maps:get(instances, S)), S};
handle_call(_, _From, S) -> {reply, ok, S}.

handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

update(Name, S, Fun) ->
    Instances = maps:get(instances, S),
    case maps:get(Name, Instances, none) of
        none -> {reply, {error, not_found}, S};
        Inst ->
            case Fun(Inst) of
                {ok, Inst2} ->
                    {reply, ok, S#{instances := Instances#{Name := Inst2}}};
                {error, _} = E -> {reply, E, S}
            end
    end.

with_running(Name, S, Fun) ->
    case maps:get(Name, maps:get(instances, S), none) of
        none -> {error, not_found};
        #{state := running} = Inst -> Fun(Inst);
        #{state := State} -> {error, {not_running, State}}
    end.

backend_of(Config) ->
    maps:get(backend, Config,
             application:get_env(nestd, container_backend, docker)).
is_docker(Inst) ->
    lists:member(maps:get(backend, Inst, docker), [docker, podman]).
docker_opts(Config, Runtime) ->
    case maps:get(docker_socket, Config, none) of
        none -> #{runtime => Runtime};
        Sock -> #{runtime => Runtime, socket => Sock}
    end.

boot(Name, Config) ->
    case backend_of(Config) of
        fake -> boot_fake(Name, Config);
        Runtime -> boot_docker(Name, Config, Runtime)
    end.

boot_docker(Name, Config, Runtime) ->
    Opts = docker_opts(Config, Runtime),
    Hard = hardened_config(Config),
    Create = maps:with([cmd, entrypoint, env, labels, ports, network_mode,
                        networks, working_dir, user, binds, memory,
                        memory_bytes, mem_mib, vcpu, pids_limit,
                        security_opt, host_config,
                        nano_cpus, cpus, read_only_rootfs, cap_drop,
                        cap_add, dns, restart, stop_timeout], Hard),
    Image = maps:get(image, Config, "alpine:latest"),
    Create2 = Create#{image => Image,
                      name => maps:get(docker_name, Config, Name)},
    case nestd_docker:container_create(Create2, Opts) of
        {ok, #{id := Id}} ->
            case nestd_docker:container_start(Id, Opts) of
                R when R =:= ok; element(1, R) =:= ok ->
                    {ok, base_inst(Name, Config, Runtime,
                                   #{docker_id => Id, docker_opts => Opts,
                                     image => Image})};
                {error, _} = E ->
                    _ = nestd_docker:container_remove(Id, Opts#{force => true}),
                    E
            end;
        {error, _} = E -> E
    end.

boot_fake(Name, Config) ->
    Root = filename:join("/tmp", "nestd-fake-" ++ sanitize(Name) ++ "-" ++
                         integer_to_list(erlang:unique_integer([positive]))),
    ok = filelib:ensure_dir(filename:join(Root, "keep")),
    {ok, base_inst(Name, Config, fake,
                   #{root => Root, image => maps:get(image, Config, "fake")})}.

base_inst(Name, Config, Backend, Extra) ->
    maps:merge(#{state => running, backend => Backend, name => Name,
                 class => maps:get(class, Config, "default"),
                 config => Config,
                 ports => guest_ports(maps:get(ports, Config, [])),
                 snapshot_image => none,
                 firewall => firewall_rules(Config)}, Extra).

guest_ports(Ports) ->
    lists:usort([case P of {_, G} -> G; G -> G end || P <- Ports]).

stop_instance(Inst) ->
    case is_docker(Inst) of
        true ->
            Cfg = maps:get(config, Inst, #{}),
            Opts = (maps:get(docker_opts, Inst))#{
                     stop_timeout => maps:get(stop_timeout, Cfg, 5)},
            nestd_docker:container_stop_robust(maps:get(docker_id, Inst), Opts);
        false -> ok
    end.

start_instance(Inst) ->
    case is_docker(Inst) of
        true ->
            case nestd_docker:container_start(maps:get(docker_id, Inst),
                                              maps:get(docker_opts, Inst)) of
                R when R =:= ok; element(1, R) =:= ok ->
                    {ok, Inst#{state := running}};
                {error, _} = E -> E
            end;
        false -> {ok, Inst#{state := running}}
    end.

destroy_instance(Inst) ->
    case is_docker(Inst) of
        true ->
            _ = stop_instance(Inst),
            _ = nestd_docker:container_remove(
                  maps:get(docker_id, Inst),
                  (maps:get(docker_opts, Inst))#{force => true}),
            ok;
        false ->
            _ = file:del_dir_r(maps:get(root, Inst, "/tmp/none")), ok
    end.

exec_instance(Inst, Cmd) ->
    case is_docker(Inst) of
        true ->
            case nestd_docker:exec(maps:get(docker_id, Inst), Cmd,
                                   maps:get(docker_opts, Inst)) of
                {ok, #{stdout := Out, exit_code := Code}} when Code =:= 0; Code =:= unknown -> {ok, Out};
                {ok, #{stdout := Out, stderr := Err, exit_code := Code}} -> {error, {exec_failed, Code, Out, Err}};
                {error, _} = E -> E
            end;
        false ->
            Root = maps:get(root, Inst),
            Shell = case Cmd of
                        L when is_list(L), L =/= [], is_integer(hd(L)) -> L;
                        B when is_binary(B) -> binary_to_list(B);
                        Parts -> string:join([to_str(P) || P <- Parts], " ")
                    end,
            %% Capture the exit code like the docker backend:
            %% nonzero is {error,{exec_failed,Code,Out,_}}, never
            %% a silent {ok,_} (SEP-C).
            Wrapped = "cd " ++ shell_quote(Root) ++ " && ( " ++ Shell ++
                      " ) 2>&1; printf '\\n__NESTD_EXIT__:%s\\n' \"$?\"",
            Out = list_to_binary(os:cmd(Wrapped)),
            case binary:split(Out, <<"\n__NESTD_EXIT__:">>) of
                [Body, CodeBin] ->
                    Code = (catch binary_to_integer(
                                    string:trim(CodeBin))),
                    case Code of
                        0 -> {ok, Body};
                        I when is_integer(I) ->
                            {error, {exec_failed, I, Body, <<>>}};
                        _ -> {ok, Out}
                    end;
                _ -> {ok, Out}
            end
    end.

%% Single-quote a path for /bin/sh: embedded ' becomes '\''.
shell_quote(S) ->
    "'" ++ lists:flatmap(fun($') -> "'\\''"; (C) -> [C] end, S) ++ "'".

file_put_instance(Inst, Path, Bin) ->
    case is_docker(Inst) of
        true ->
            nestd_docker:archive_put(maps:get(docker_id, Inst),
                                     filename:dirname(Path),
                                     [{filename:basename(Path), Bin}],
                                     maps:get(docker_opts, Inst));
        false ->
            case fake_path(maps:get(root, Inst), Path) of
                {ok, Full} ->
                    case filelib:ensure_dir(Full) of
                        ok -> file:write_file(Full, Bin);
                        {error, R} -> {error, R}
                    end;
                {error, _} = E -> E
            end
    end.

file_get_instance(Inst, Path) ->
    case is_docker(Inst) of
        true ->
            case nestd_docker:archive_get(maps:get(docker_id, Inst), Path,
                                          maps:get(docker_opts, Inst)) of
                {ok, Files} ->
                    case lists:keyfind(filename:basename(Path), 1, Files) of
                        {_, B} -> {ok, B};
                        false -> {error, not_found}
                    end;
                {error, _} = E -> E
            end;
        false ->
            case fake_path(maps:get(root, Inst), Path) of
                {ok, Full} ->
                    case file:read_file(Full) of
                        {ok, B} -> {ok, B};
                        {error, enoent} -> {error, not_found};
                        {error, _} = E -> E
                    end;
                {error, _} = E -> E
            end
    end.

%% Fake-backend file API confinement: relative paths only, no
%% ".." components, and no symlink component (parent or final)
%% may redirect the operation outside the container root.
fake_path(Root, Path0) ->
    Path = case Path0 of
               B when is_binary(B) -> binary_to_list(B);
               L when is_list(L) -> L;
               _ -> ""
           end,
    Parts = string:split(Path, "/", all),
    Valid = Path =/= "" andalso hd(Path) =/= $/ andalso
            not lists:member(0, Path) andalso
            lists:all(fun(P) -> P =/= "" andalso P =/= ".." end,
                      Parts),
    case Valid of
        false -> {error, {path_escape, Path0}};
        true ->
            Clean = [P || P <- Parts, P =/= "."],
            case Clean of
                [] -> {error, {path_escape, Path0}};
                _ ->
                    Full = filename:join([Root | Clean]),
                    case has_symlink_component(Root, Clean) of
                        true -> {error, {path_escape, Path0}};
                        false -> {ok, Full}
                    end
            end
    end.
has_symlink_component(_Root, []) -> false;
has_symlink_component(Root, [Part | Rest]) ->
    Path = filename:join(Root, Part),
    case file:read_link_info(Path) of
        {ok, Info} ->
            case element(3, Info) of
                symlink -> true;
                _ -> has_symlink_component(Path, Rest)
            end;
        _ -> false
    end.

pause_instance(Inst, NewState) ->
    case maps:get(state, Inst) of
        running ->
            case is_docker(Inst) of
                true ->
                    case nestd_docker:container_pause(
                           maps:get(docker_id, Inst),
                           maps:get(docker_opts, Inst)) of
                        R when R =:= ok; element(1, R) =:= ok ->
                            {ok, Inst#{state := NewState}};
                        {error, _} = E -> E
                    end;
                false -> {ok, Inst#{state := NewState}}
            end;
        State -> {error, {not_running, State}}
    end.

unpause_instance(Inst) ->
    %% Only paused/sleeping can unpause; a stopped container
    %% must go through wake/start, not silently become running.
    case maps:get(state, Inst) of
        running -> {ok, Inst};
        stopped -> {error, {not_paused, stopped}};
        _ -> unpause_live(Inst)
    end.
unpause_live(Inst) ->
    case is_docker(Inst) of
        true ->
            case nestd_docker:container_unpause(maps:get(docker_id, Inst),
                                                maps:get(docker_opts, Inst)) of
                R when R =:= ok; element(1, R) =:= ok ->
                    {ok, Inst#{state := running}};
                {error, _} = E -> E
            end;
        false -> {ok, Inst#{state := running}}
    end.

snapshot_instance(Name, Inst, Opts) ->
    Repo = maps:get(repo, Opts, "nestd-snapshot"),
    Tag = maps:get(tag, Opts, sanitize(Name)),
    Image = Repo ++ ":" ++ Tag,
    case is_docker(Inst) of
        true ->
            WasRunning = maps:get(state, Inst) =:= running,
            Paused = case WasRunning of
                         true -> pause_instance(Inst, paused);
                         false -> {ok, Inst}
                     end,
            case Paused of
                {error, _} = E -> E;
                {ok, Inst1} ->
                    Commit = nestd_docker:container_commit(
                               maps:get(docker_id, Inst1),
                               #{repo => Repo, tag => Tag, pause => false},
                               maps:get(docker_opts, Inst1)),
                    Inst2 = case WasRunning of
                                true ->
                                    case unpause_instance(Inst1) of
                                        {ok, I} -> I;
                                        _ -> Inst1
                                    end;
                                false -> Inst1
                            end,
                    case Commit of
                        {ok, _} -> {ok, Image, Inst2#{snapshot_image := Image}};
                        {error, _} = E -> E
                    end
            end;
        false ->
            Files = read_tree(maps:get(root, Inst)),
            {ok, Image, Inst#{snapshot_image := Image,
                              snapshot_files => Files}}
    end.

restore_instance(Name, Inst) ->
    case maps:get(snapshot_image, Inst, none) of
        none -> {error, no_snapshot};
        Image ->
            case is_docker(Inst) of
                true ->
                    Config = (maps:get(config, Inst, #{}))#{image => Image},
                    destroy_instance(Inst),
                    case boot_docker(Name, Config, maps:get(backend, Inst)) of
                        {ok, New} -> {ok, New#{snapshot_image := Image}};
                        {error, _} = E -> E
                    end;
                false ->
                    Root = maps:get(root, Inst),
                    _ = file:del_dir_r(Root),
                    ok = filelib:ensure_dir(filename:join(Root, "keep")),
                    [begin
                         Full = filename:join(Root, Rel),
                         ok = filelib:ensure_dir(Full),
                         ok = file:write_file(Full, Bin)
                     end || {Rel, Bin} <- maps:get(snapshot_files, Inst, [])],
                    {ok, Inst#{state := running}}
            end
    end.

read_tree(Root) ->
    filelib:fold_files(Root, ".*", true,
                       fun(F, Acc) ->
                           Rel = string:prefix(F, Root ++ "/"),
                           case file:read_file(F) of
                               {ok, B} -> [{Rel, B} | Acc];
                               _ -> Acc
                           end
                       end, []).

sanitize(Name) ->
    [case C of
         _ when C >= $a, C =< $z -> C;
         _ when C >= $0, C =< $9 -> C;
         _ when C >= $A, C =< $Z -> C + 32;
         _ -> $-
     end || C <- to_str(Name)].

to_str(B) when is_binary(B) -> binary_to_list(B);
to_str(L) when is_list(L) -> L;
to_str(A) when is_atom(A) -> atom_to_list(A).
