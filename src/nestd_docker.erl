%% Docker Engine API client over a unix socket (also works with a
%% Podman compat-API socket). Pure OTP, zero deps, HTTP/1.1 via
%% gen_tcp {local, Path}, JSON via nestd_json.
%%
%% Clean-room: generic container terms only, no daemon code copied.
%% Fail-closed, no fake success: absent/refused socket is
%% {error, {docker_unavailable, {Path, Reason}}}, a non-2xx reply is
%% {error, {docker_api, Status, BodyBinary}}, a pull stream carrying
%% an error event is {error, {docker_pull_failed, Message}}, a recv
%% timeout is {error, {docker_timeout, Path}}.
%%
%% Every call takes an optional Opts map as last argument:
%%   #{socket => "/var/run/docker.sock",  %% default: app env
%%                                        %% nestd/docker_socket,
%%                                        %% else $DOCKER_HOST unix://,
%%                                        %% else /var/run/docker.sock
%%     runtime => docker | podman,        %% podman: app env
%%                                        %% nestd/podman_socket,
%%                                        %% else $XDG_RUNTIME_DIR/
%%                                        %% podman/podman.sock,
%%                                        %% else /run/podman/podman.sock
%%     timeout => Milliseconds}           %% per-recv timeout
%%
%% Unversioned API paths are used; both daemons accept them.
-module(nestd_docker).
-export([default_socket/0, socket_path/1, available/0, available/1,
         ping/0, ping/1, version/0, version/1,
         image_pull/1, image_pull/2, image_pull/3,
         image_list/0, image_list/1, image_inspect/1, image_inspect/2,
         image_remove/1, image_remove/2,
         container_create/1, container_create/2, build_create_body/1,
         container_start/1, container_start/2,
         container_stop/1, container_stop/2, container_stop_robust/2,
         container_pause/1, container_pause/2,
         container_unpause/1, container_unpause/2,
         container_commit/2, container_commit/3,
         container_kill/1, container_kill/2,
         container_remove/1, container_remove/2,
         container_inspect/1, container_inspect/2,
         container_list/0, container_list/1,
         container_logs/1, container_logs/2,
         container_wait/1, container_wait/2,
         container_stats/1, container_stats/2,
         exec_create/2, exec_create/3, exec_start/1, exec_start/2,
         exec_inspect/1, exec_inspect/2, exec/2, exec/3,
         archive_put/3, archive_put/4, archive_get/2, archive_get/3,
         archive_get_tar/2, archive_get_tar/3,
         tar_create/1, tar_extract/1, demux/1,
         network_create/1, network_create/2, network_list/0,
         network_list/1, network_inspect/1, network_inspect/2,
         network_remove/1, network_remove/2, network_connect/2,
         network_connect/3, network_disconnect/2, network_disconnect/3,
         fence_config/1, create_fence/1, create_fence/2,
         private_ranges/0]).

-define(DEFAULT_TIMEOUT, 30000).

%% ---------- socket resolution ----------

default_socket() -> socket_path(#{}).

socket_path(Opts) ->
    case maps:get(socket, Opts, none) of
        none ->
            case maps:get(runtime, Opts, docker) of
                podman -> podman_socket();
                _ -> docker_socket()
            end;
        Path -> to_list(Path)
    end.

docker_socket() ->
    case application:get_env(nestd, docker_socket, none) of
        none ->
            case os:getenv("DOCKER_HOST") of
                "unix://" ++ Path -> Path;
                _ -> "/var/run/docker.sock"
            end;
        Path -> to_list(Path)
    end.

podman_socket() ->
    case application:get_env(nestd, podman_socket, none) of
        none ->
            case os:getenv("XDG_RUNTIME_DIR") of
                false -> "/run/podman/podman.sock";
                Dir -> filename:join([Dir, "podman", "podman.sock"])
            end;
        Path -> to_list(Path)
    end.

available() -> available(#{}).
available(Opts) -> case ping(Opts) of {ok, _} -> true; _ -> false end.

%% ---------- daemon / images ----------

ping() -> ping(#{}).
ping(Opts) ->
    case request(get, "/_ping", none, Opts) of
        {ok, 200, _H, Body} -> {ok, string:trim(Body)};
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

version() -> version(#{}).
version(Opts) -> json_request(get, "/version", none, Opts).

image_pull(Image) -> image_pull(Image, #{}).
image_pull(Image, Opts) when is_map(Opts) ->
    {Name, Tag} = split_image(to_bin(Image)),
    image_pull(Name, Tag, Opts).
image_pull(Image, Tag, Opts) ->
    Path = "/images/create?fromImage=" ++ quote(Image) ++
           "&tag=" ++ quote(Tag),
    PullOpts = Opts#{timeout => maps:get(timeout, Opts, 300000)},
    case request(post, Path, none, PullOpts) of
        {ok, 200, _H, Body} -> pull_events(Body);
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

%% Pull replies 200 with one JSON event per line; a failure mid-pull
%% arrives as an event with "error"/"errorDetail", not an HTTP error.
pull_events(Body) ->
    Lines = [L || L <- binary:split(Body, <<"\n">>, [global]),
                  string:trim(L) =/= <<>>],
    Events = [case catch nestd_json:decode(L) of
                  {'EXIT', _} -> #{<<"raw">> => L};
                  V -> V
              end || L <- Lines],
    Failed = [E || E <- Events, is_map(E),
                   maps:is_key(<<"error">>, E) orelse
                   maps:is_key(<<"errorDetail">>, E)],
    case Failed of
        [] -> {ok, Events};
        [First | _] ->
            Msg = maps:get(<<"error">>, First,
                           nestd_json:encode(
                             maps:get(<<"errorDetail">>, First, #{}))),
            {error, {docker_pull_failed, Msg}}
    end.

split_image(Image) ->
    case binary:split(Image, <<"@">>) of
        [Name, _Digest] -> {Name, <<"latest">>};
        [_] ->
            LastSlash = last_index(Image, $/),
            case last_index(Image, $:) of
                I when I > LastSlash ->
                    <<Name:I/binary, $:, Tag/binary>> = Image,
                    {Name, Tag};
                _ -> {Image, <<"latest">>}
            end
    end.

last_index(Bin, Char) ->
    case binary:matches(Bin, <<Char>>) of
        [] -> -1;
        Matches -> element(1, lists:last(Matches))
    end.

image_list() -> image_list(#{}).
image_list(Opts) ->
    Q = case maps:get(all, Opts, false) of
            true -> "?all=1"; false -> "" end,
    json_request(get, "/images/json" ++ Q, none, Opts).

image_inspect(Name) -> image_inspect(Name, #{}).
image_inspect(Name, Opts) ->
    json_request(get, "/images/" ++ quote(Name) ++ "/json", none, Opts).

image_remove(Name) -> image_remove(Name, #{}).
image_remove(Name, Opts) ->
    Q = query([{force, bool(maps:get(force, Opts, false))},
               {noprune, bool(maps:get(noprune, Opts, false))}]),
    json_request(delete, "/images/" ++ quote(Name) ++ Q, none, Opts).

%% ---------- containers ----------

%% Config (all optional except image):
%%   #{name, image, cmd, entrypoint,      %% cmd/entrypoint: list, or
%%                                        %% binary = /bin/sh -c
%%     env => #{K=>V} | [{K,V}] | [<<"K=V">>],
%%     labels => #{K=>V} | [{K,V}],
%%     ports => [{HostPort, ContainerPort} |
%%               {HostPort, ContainerPort, tcp|udp} |
%%               #{host, container, proto, host_ip}],
%%     network_mode => bridge|host|none|Name, networks => [Name],
%%     working_dir, user, hostname, tty, stdin_open,
%%     stop_signal, stop_timeout,
%%     binds, memory_bytes, nano_cpus, cpus, privileged,
%%     read_only_rootfs, cap_drop, cap_add, security_opt, dns,
%%     extra_hosts, tmpfs, restart,
%%     host_config => RawMap}  %% merged last, raw keys win
%% Returns {ok, #{id => Id, warnings => [binary()]}}.
container_create(Config) -> container_create(Config, #{}).
container_create(Config, Opts) ->
    case build_create_body(Config) of
        {error, _} = E -> E;
        {ok, {Name, Body}} ->
            Q = case Name of
                    none -> "";
                    _ -> "?name=" ++ quote(Name)
                end,
            case json_request(post, "/containers/create" ++ Q,
                              Body, Opts) of
                {ok, Resp} ->
                    {ok, #{id => maps:get(<<"Id">>, Resp, <<>>),
                           warnings => maps:get(<<"Warnings">>, Resp,
                                                [])}};
                {error, _} = E -> E
            end
    end.

build_create_body(Config) ->
    case maps:get(image, Config, none) of
        none -> {error, {invalid_config, image_required}};
        Image ->
            {Exposed, Bindings} = ports(maps:get(ports, Config, [])),
            Host0 = host_config(Config, Bindings),
            Host = maps:merge(Host0, maps:get(host_config, Config, #{})),
            Body0 = #{<<"Image">> => to_bin(Image),
                      <<"HostConfig">> => Host},
            Body1 = put_opt(Body0, <<"Cmd">>,
                            cmd(maps:get(cmd, Config, none))),
            Body2 = put_opt(Body1, <<"Entrypoint">>,
                            cmd(maps:get(entrypoint, Config, none))),
            Body3 = put_opt(Body2, <<"Env">>,
                            env(maps:get(env, Config, none))),
            Body4 = put_opt(Body3, <<"Labels">>,
                            labels(maps:get(labels, Config, none))),
            Body5 = put_opt(Body4, <<"ExposedPorts">>,
                            case maps:size(Exposed) of
                                0 -> none; _ -> Exposed end),
            Body6 = put_opt(Body5, <<"WorkingDir">>,
                            opt_bin(Config, working_dir)),
            Body7 = put_opt(Body6, <<"User">>, opt_bin(Config, user)),
            Body8 = put_opt(Body7, <<"Hostname">>,
                            opt_bin(Config, hostname)),
            Body9 = put_opt(Body8, <<"Tty">>,
                            maps:get(tty, Config, none)),
            Body10 = put_opt(Body9, <<"OpenStdin">>,
                             maps:get(stdin_open, Config, none)),
            Body11 = put_opt(Body10, <<"StopSignal">>,
                             opt_bin(Config, stop_signal)),
            Body12 = put_opt(Body11, <<"StopTimeout">>,
                             maps:get(stop_timeout, Config, none)),
            Body = case maps:get(networks, Config, []) of
                       [] -> Body12;
                       Nets ->
                           Endpoints = maps:from_list(
                                         [{to_bin(N), #{}} || N <- Nets]),
                           Body12#{<<"NetworkingConfig">> =>
                                       #{<<"EndpointsConfig">> =>
                                             Endpoints}}
                   end,
            {ok, {maps:get(name, Config, none), Body}}
    end.

%% Secure defaults (v1.2.1): network none, cap_drop ALL,
%% no-new-privileges, pids limit, ports on 127.0.0.1 (see ports/1).
%% Explicit config / raw host_config (operator API) still wins.
host_config(Config, Bindings) ->
    H0 = case maps:size(Bindings) of
             0 -> #{};
             _ -> #{<<"PortBindings">> => Bindings}
         end,
    H1 = H0#{<<"NetworkMode">> =>
                 case opt_bin(Config, network_mode) of
                     none -> <<"none">>; NM -> NM end,
             <<"CapDrop">> =>
                 case bin_list(maps:get(cap_drop, Config, none)) of
                     none -> [<<"ALL">>]; CD -> CD end,
             <<"SecurityOpt">> =>
                 case bin_list(maps:get(security_opt, Config, none)) of
                     none -> [<<"no-new-privileges:true">>]; SO -> SO end,
             <<"PidsLimit">> => maps:get(pids_limit, Config, 256)},
    H2 = put_opt(H1, <<"Binds">>, bin_list(maps:get(binds, Config, none))),
    Memory = case {maps:get(memory_bytes, Config, none),
                   maps:get(memory, Config, none),
                   maps:get(mem_mib, Config, none)} of
                 {MB, _, _} when is_integer(MB) -> MB;
                 {_, M, _} when is_integer(M) -> M;
                 {_, _, MiB} when is_number(MiB) -> round(MiB * 1048576);
                 _ -> none
             end,
    H3 = put_opt(H2, <<"Memory">>, Memory),
    NanoCpus = case {maps:get(nano_cpus, Config, none),
                     maps:get(cpus, Config, none),
                     maps:get(vcpu, Config, none)} of
                   {N, _, _} when is_integer(N) -> N;
                   {_, C, _} when is_number(C) -> round(C * 1000000000);
                   {_, _, V} when is_number(V) -> round(V * 1000000000);
                   _ -> none
               end,
    H4 = put_opt(H3, <<"NanoCpus">>, NanoCpus),
    %% Privileged only when explicitly true; absent means daemon
    %% default (false). Never silently widen.
    H5 = case maps:get(privileged, Config, false) of
             true -> H4#{<<"Privileged">> => true};
             _ -> H4
         end,
    H6 = put_opt(H5, <<"ReadonlyRootfs">>,
                 maps:get(read_only_rootfs, Config, none)),
    H7 = H6,
    H8 = put_opt(H7, <<"CapAdd">>,
                 bin_list(maps:get(cap_add, Config, none))),
    H9 = H8,
    H10 = put_opt(H9, <<"Dns">>, bin_list(maps:get(dns, Config, none))),
    H11 = put_opt(H10, <<"ExtraHosts">>,
                  bin_list(maps:get(extra_hosts, Config, none))),
    H12 = put_opt(H11, <<"Tmpfs">>, tmpfs(maps:get(tmpfs, Config, none))),
    put_opt(H12, <<"RestartPolicy">>,
            case maps:get(restart, Config, none) of
                none -> none;
                R -> #{<<"Name">> => to_bin(R)}
            end).

ports(Ports) ->
    lists:foldl(
      fun(P, {Exp, Bind}) ->
              {Host, Cont, Proto, HostIp} = port_spec(P),
              Key = <<(integer_to_binary(Cont))/binary, "/",
                      (to_bin(Proto))/binary>>,
              Binding = #{<<"HostPort">> => integer_to_binary(Host),
                          <<"HostIp">> => case HostIp of
                                              none -> <<"127.0.0.1">>;
                                              _ -> to_bin(HostIp)
                                          end},
              {Exp#{Key => #{}}, Bind#{Key => [Binding]}}
      end, {#{}, #{}}, Ports).

port_spec({Host, Cont}) -> {Host, Cont, tcp, none};
port_spec({Host, Cont, Proto}) -> {Host, Cont, Proto, none};
port_spec(M) when is_map(M) ->
    {maps:get(host, M), maps:get(container, M),
     maps:get(proto, M, tcp), maps:get(host_ip, M, none)}.

cmd(none) -> none;
cmd(B) when is_binary(B) -> [<<"/bin/sh">>, <<"-c">>, B];
cmd(L) when is_list(L) ->
    case L of
        [] -> none;
        [C | _] when is_integer(C) -> cmd(list_to_binary(L));
        _ -> [to_bin(C) || C <- L]
    end.

env(none) -> none;
env(M) when is_map(M) ->
    [<<(to_bin(K))/binary, "=", (to_bin(V))/binary>>
     || {K, V} <- maps:to_list(M)];
env(L) when is_list(L) ->
    [case E of
         {K, V} -> <<(to_bin(K))/binary, "=", (to_bin(V))/binary>>;
         _ -> to_bin(E)
     end || E <- L].

labels(none) -> none;
labels(M) when is_map(M) ->
    maps:from_list([{to_bin(K), to_bin(V)} || {K, V} <- maps:to_list(M)]);
labels(L) when is_list(L) ->
    maps:from_list([{to_bin(K), to_bin(V)} || {K, V} <- L]).

tmpfs(none) -> none;
tmpfs(M) when is_map(M) ->
    maps:from_list([{to_bin(K), to_bin(V)} || {K, V} <- maps:to_list(M)]);
tmpfs(L) when is_list(L) ->
    maps:from_list([{to_bin(P), <<>>} || P <- L]).

bin_list(none) -> none;
bin_list(L) -> [to_bin(X) || X <- L].

opt_bin(Config, Key) ->
    case maps:get(Key, Config, none) of
        none -> none;
        V -> to_bin(V)
    end.

put_opt(Map, _Key, none) -> Map;
put_opt(Map, Key, Value) -> Map#{Key => Value}.

container_start(Id) -> container_start(Id, #{}).
container_start(Id, Opts) ->
    simple_post("/containers/" ++ quote(Id) ++ "/start", Opts).

%% Opts: #{stop_timeout => SecondsToWaitBeforeKill (daemon t=),
%%         timeout => recv timeout ms}. The recv timeout must exceed
%% stop_timeout or a slow-stopping container looks like a hung call
%% (the v0.5 stop-timeout bug): default recv = (t+15)s, min 30s.
container_stop(Id) -> container_stop(Id, #{}).
container_stop(Id, Opts) ->
    T = maps:get(stop_timeout, Opts, 10),
    Q = "?t=" ++ integer_to_list(T),
    Recv = maps:get(timeout, Opts, max(30000, (T + 15) * 1000)),
    simple_post("/containers/" ++ quote(Id) ++ "/stop" ++ Q,
                Opts#{timeout => Recv}).

%% Stop with kill fallback: graceful stop (stop_timeout secs), on
%% timeout/error kill, then confirm not running via inspect when
%% possible. Never hangs past stop_timeout + kill + inspect bounds.
container_stop_robust(Id, Opts) ->
    case container_stop(Id, Opts) of
        ok -> ok;
        {ok, already} -> ok;
        {error, _StopErr} ->
            case container_kill(Id, Opts#{timeout => 15000}) of
                ok -> ok;
                {ok, already} -> ok;
                {error, {docker_api, 409, _}} -> ok;
                {error, {docker_api, 404, _}} -> ok;
                {error, _} = E ->
                    case container_inspect(Id, Opts#{timeout => 5000}) of
                        {ok, Info} ->
                            Running = maps:get(<<"Running">>,
                                maps:get(<<"State">>, Info, #{}), false),
                            case Running of true -> E; false -> ok end;
                        {error, {docker_api, 404, _}} -> ok;
                        _ -> E
                    end
            end
    end.

%% Pause/unpause: freeze/thaw all processes (sleep/wake primitive).
container_pause(Id) -> container_pause(Id, #{}).
container_pause(Id, Opts) ->
    simple_post("/containers/" ++ quote(Id) ++ "/pause", Opts).
container_unpause(Id) -> container_unpause(Id, #{}).
container_unpause(Id, Opts) ->
    simple_post("/containers/" ++ quote(Id) ++ "/unpause", Opts).

%% Commit a container filesystem to an image (snapshot primitive).
%% container_commit(Id, #{repo => R, tag => T, comment => C,
%%                        pause => bool}) -> {ok, #{id => ImageId}}
container_commit(Id, Opts) -> container_commit(Id, #{}, Opts).
container_commit(Id, Commit, Opts) ->
    Params = [{container, Id}] ++
        case maps:get(repo, Commit, none) of
            none -> []; Repo -> [{repo, Repo}] end ++
        case maps:get(tag, Commit, none) of
            none -> []; Tag -> [{tag, Tag}] end ++
        case maps:get(comment, Commit, none) of
            none -> []; C -> [{comment, C}] end ++
        [{pause, case maps:get(pause, Commit, true) of true -> "true"; _ -> "false" end}],
    Body = maps:get(config, Commit, #{}),
    case json_request(post, "/commit" ++ query(Params), Body,
                      Opts#{timeout => maps:get(timeout, Opts, 300000)}) of
        {ok, Resp} -> {ok, #{id => maps:get(<<"Id">>, Resp, <<>>)}};
        {error, _} = E -> E
    end.

container_kill(Id) -> container_kill(Id, #{}).
container_kill(Id, Opts) ->
    Q = case maps:get(signal, Opts, none) of
            none -> "";
            S -> "?signal=" ++ quote(S)
        end,
    simple_post("/containers/" ++ quote(Id) ++ "/kill" ++ Q, Opts).

%% Opts: #{force => bool, volumes => bool}.
container_remove(Id) -> container_remove(Id, #{}).
container_remove(Id, Opts) ->
    Q = query([{force, bool(maps:get(force, Opts, false))},
               {v, bool(maps:get(volumes, Opts, false))}]),
    case request(delete, "/containers/" ++ quote(Id) ++ Q, none, Opts) of
        {ok, Status, _H, _B} when Status =:= 204; Status =:= 200 -> ok;
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

%% 204 = done, 304 = already in that state: both are success.
simple_post(Path, Opts) ->
    case request(post, Path, none, Opts) of
        {ok, 204, _H, _B} -> ok;
        {ok, 304, _H, _B} -> {ok, already};
        {ok, 200, _H, _B} -> ok;
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

container_inspect(Id) -> container_inspect(Id, #{}).
container_inspect(Id, Opts) ->
    json_request(get, "/containers/" ++ quote(Id) ++ "/json", none, Opts).

%% Opts: #{all => bool, limit => N, filters => RawMap}.
container_list() -> container_list(#{}).
container_list(Opts) ->
    Params = [{all, bool(maps:get(all, Opts, false))}] ++
             case maps:get(limit, Opts, none) of
                 none -> []; N -> [{limit, N}] end ++
             case maps:get(filters, Opts, none) of
                 none -> [];
                 F -> [{filters, nestd_json:encode(F)}] end,
    json_request(get, "/containers/json" ++ query(Params), none, Opts).

%% Opts: #{tail => N | all, since => UnixSec, until => UnixSec,
%%         timestamps => bool, follow => bool, tty => bool}.
%% Returns {ok, #{stdout => Bin, stderr => Bin}}; with tty the raw
%% stream is returned as stdout (no framing exists to demux).
container_logs(Id) -> container_logs(Id, #{}).
container_logs(Id, Opts) ->
    Params = [{stdout, 1}, {stderr, 1},
              {timestamps, bool(maps:get(timestamps, Opts, false))},
              {follow, bool(maps:get(follow, Opts, false))}] ++
             case maps:get(tail, Opts, none) of
                 none -> []; all -> [{tail, "all"}];
                 N -> [{tail, N}] end ++
             case maps:get(since, Opts, none) of
                 none -> []; S -> [{since, S}] end ++
             case maps:get(until, Opts, none) of
                 none -> []; U -> [{until, U}] end,
    Path = "/containers/" ++ quote(Id) ++ "/logs" ++ query(Params),
    case request(get, Path, none, Opts) of
        {ok, 200, _H, Body} ->
            case maps:get(tty, Opts, false) of
                true -> {ok, #{stdout => Body, stderr => <<>>}};
                false -> {ok, demux(Body)}
            end;
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

container_wait(Id) -> container_wait(Id, #{}).
container_wait(Id, Opts) ->
    WaitOpts = Opts#{timeout => maps:get(timeout, Opts, 300000)},
    case json_request(post, "/containers/" ++ quote(Id) ++ "/wait",
                      none, WaitOpts) of
        {ok, Resp} -> {ok, maps:get(<<"StatusCode">>, Resp, -1)};
        {error, _} = E -> E
    end.

%% One-shot stats (stream=false); raw daemon map, caller interprets
%% cpu_stats / memory_stats / networks.
container_stats(Id) -> container_stats(Id, #{}).
container_stats(Id, Opts) ->
    json_request(get, "/containers/" ++ quote(Id) ++
                     "/stats?stream=false", none, Opts).

%% ---------- exec ----------

%% Opts: #{env, working_dir, user, tty, privileged (explicit only)}.
exec_create(Id, Cmd) -> exec_create(Id, Cmd, #{}).
exec_create(Id, Cmd, Opts) ->
    Body0 = #{<<"AttachStdout">> => true,
              <<"AttachStderr">> => true,
              <<"AttachStdin">> => false,
              <<"Tty">> => maps:get(tty, Opts, false),
              <<"Cmd">> => cmd(Cmd)},
    Body1 = put_opt(Body0, <<"Env">>, env(maps:get(env, Opts, none))),
    Body2 = put_opt(Body1, <<"WorkingDir">>,
                    opt_bin(Opts, working_dir)),
    Body3 = put_opt(Body2, <<"User">>, opt_bin(Opts, user)),
    Body = case maps:get(privileged, Opts, false) of
               true -> Body3#{<<"Privileged">> => true};
               _ -> Body3
           end,
    case json_request(post, "/containers/" ++ quote(Id) ++ "/exec",
                      Body, Opts) of
        {ok, Resp} -> {ok, maps:get(<<"Id">>, Resp, <<>>)};
        {error, _} = E -> E
    end.

%% Simplified hijack: Detach=false, read the raw (101-upgraded or
%% plain 200) stream to close and demux the stdcopy frames. No stdin.
exec_start(ExecId) -> exec_start(ExecId, #{}).
exec_start(ExecId, Opts) ->
    Body = #{<<"Detach">> => false,
             <<"Tty">> => maps:get(tty, Opts, false)},
    ExecOpts = Opts#{timeout => maps:get(timeout, Opts, 120000)},
    case request(post, "/exec/" ++ quote(ExecId) ++ "/start",
                 {json, Body}, ExecOpts) of
        {ok, Status, _H, RespBody}
          when Status =:= 101; Status =:= 200 ->
            case maps:get(tty, Opts, false) of
                true -> {ok, #{stdout => RespBody, stderr => <<>>}};
                false -> {ok, demux(RespBody)}
            end;
        {ok, Status, _H, RespBody} ->
            {error, {docker_api, Status, RespBody}};
        {error, _} = E -> E
    end.

exec_inspect(ExecId) -> exec_inspect(ExecId, #{}).
exec_inspect(ExecId, Opts) ->
    json_request(get, "/exec/" ++ quote(ExecId) ++ "/json", none, Opts).

%% Create + start + inspect. {ok, #{exit_code => integer() | unknown,
%% stdout => Bin, stderr => Bin}}. exit_code is unknown only when the
%% inspect call itself fails after a successful run.
exec(Id, Cmd) -> exec(Id, Cmd, #{}).
exec(Id, Cmd, Opts) ->
    case exec_create(Id, Cmd, Opts) of
        {error, _} = E -> E;
        {ok, ExecId} ->
            case exec_start(ExecId, Opts) of
                {error, _} = E -> E;
                {ok, Out} ->
                    Code = case exec_inspect(ExecId, Opts) of
                               {ok, Info} ->
                                   maps:get(<<"ExitCode">>, Info, unknown);
                               _ -> unknown
                           end,
                    {ok, Out#{exit_code => Code}}
            end
    end.

%% stdcopy framing: <<Stream:8, 0,0,0, Len:32, Payload:Len>>.
%% Stream 1 = stdout, 2 = stderr (0/stdin counted as stdout).
%% Unframed input (tty) falls back to all-stdout rather than losing
%% bytes; a truncated tail frame is appended to stdout.
demux(Bin) -> demux(Bin, <<>>, <<>>, 0).

demux(<<>>, Out, Err, _Frames) -> #{stdout => Out, stderr => Err};
demux(<<Stream, 0, 0, 0, Len:32, Rest/binary>>, Out, Err, Frames)
  when Stream =< 2, byte_size(Rest) >= Len ->
    <<Payload:Len/binary, Tail/binary>> = Rest,
    case Stream of
        2 -> demux(Tail, Out, <<Err/binary, Payload/binary>>, Frames + 1);
        _ -> demux(Tail, <<Out/binary, Payload/binary>>, Err, Frames + 1)
    end;
demux(Rest, Out, Err, 0) -> #{stdout => <<Out/binary, Rest/binary>>,
                              stderr => Err};
demux(Rest, Out, Err, _Frames) ->
    #{stdout => <<Out/binary, Rest/binary>>, stderr => Err}.

%% ---------- archive (files in/out) ----------

%% Files: [{Name, Binary}] packed with erl_tar, or {tar, TarBinary}
%% to send a prebuilt archive. Path is the directory inside the
%% container the archive is extracted into.
archive_put(Id, Path, Files) -> archive_put(Id, Path, Files, #{}).
archive_put(Id, Path, {tar, Tar}, Opts) when is_binary(Tar) ->
    archive_put_tar(Id, Path, Tar, Opts);
archive_put(Id, Path, Files, Opts) when is_list(Files) ->
    case tar_create(Files) of
        {ok, Tar} -> archive_put_tar(Id, Path, Tar, Opts);
        {error, _} = E -> E
    end.

archive_put_tar(Id, Path, Tar, Opts) ->
    Url = "/containers/" ++ quote(Id) ++ "/archive?path=" ++ quote(Path),
    case request(put, Url, {raw, <<"application/x-tar">>, Tar}, Opts) of
        {ok, Status, _H, _B} when Status =:= 200; Status =:= 204 -> ok;
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

%% {ok, [{Name, Binary}]} via erl_tar extract-to-memory. Note the
%% daemon wraps the requested path: getting /tmp/a.txt yields an
%% entry named "a.txt" (or the dir tree for a directory).
archive_get(Id, Path) -> archive_get(Id, Path, #{}).
archive_get(Id, Path, Opts) ->
    case archive_get_tar(Id, Path, Opts) of
        {ok, Tar} -> tar_extract(Tar);
        {error, _} = E -> E
    end.

archive_get_tar(Id, Path) -> archive_get_tar(Id, Path, #{}).
archive_get_tar(Id, Path, Opts) ->
    Url = "/containers/" ++ quote(Id) ++ "/archive?path=" ++ quote(Path),
    case request(get, Url, none, Opts) of
        {ok, 200, _H, Body} -> {ok, Body};
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

%% erl_tar:create has no in-memory target on OTP 25, so pack via a
%% unique temp file and read it back; extract is true memory mode.
tar_create(Files) ->
    Tmp = filename:join(
            os:getenv("TMPDIR", "/tmp"),
            "nestd-docker-" ++ os:getpid() ++ "-" ++
            integer_to_list(erlang:unique_integer([positive])) ++ ".tar"),
    Entries = [{to_list(Name), Bin} || {Name, Bin} <- Files],
    Result = case erl_tar:create(Tmp, Entries) of
                 ok -> file:read_file(Tmp);
                 {error, R} -> {error, {tar_create, R}}
             end,
    file:delete(Tmp),
    Result.

tar_extract(Tar) when is_binary(Tar) ->
    case erl_tar:extract({binary, Tar}, [memory]) of
        {ok, Files} -> {ok, Files};
        {error, R} -> {error, {tar_extract, R}}
    end.

%% ---------- networks + fence ----------

%% Config: #{name (required), driver => bridge, internal => bool,
%%           attachable, enable_ipv6, subnet, gateway,
%%           labels, options => RawMap}.
network_create(Config) -> network_create(Config, #{}).
network_create(Config, Opts) ->
    case maps:get(name, Config, none) of
        none -> {error, {invalid_config, network_name_required}};
        Name ->
            Body0 = #{<<"Name">> => to_bin(Name),
                      <<"Driver">> => to_bin(maps:get(driver, Config,
                                                      bridge)),
                      <<"Internal">> => maps:get(internal, Config,
                                                 false),
                      <<"Attachable">> => maps:get(attachable, Config,
                                                   false)},
            Body1 = put_opt(Body0, <<"EnableIPv6">>,
                            maps:get(enable_ipv6, Config, none)),
            Body2 = put_opt(Body1, <<"Labels">>,
                            labels(maps:get(labels, Config, none))),
            Body3 = put_opt(Body2, <<"Options">>,
                            maps:get(options, Config, none)),
            Body = case maps:get(subnet, Config, none) of
                       none -> Body3;
                       Subnet ->
                           IpamCfg0 = #{<<"Subnet">> => to_bin(Subnet)},
                           IpamCfg = put_opt(
                                       IpamCfg0, <<"Gateway">>,
                                       opt_bin(Config, gateway)),
                           Body3#{<<"IPAM">> =>
                                      #{<<"Config">> => [IpamCfg]}}
                   end,
            case json_request(post, "/networks/create", Body, Opts) of
                {ok, Resp} -> {ok, maps:get(<<"Id">>, Resp, <<>>)};
                {error, _} = E -> E
            end
    end.

network_list() -> network_list(#{}).
network_list(Opts) -> json_request(get, "/networks", none, Opts).

network_inspect(IdOrName) -> network_inspect(IdOrName, #{}).
network_inspect(IdOrName, Opts) ->
    json_request(get, "/networks/" ++ quote(IdOrName), none, Opts).

network_remove(IdOrName) -> network_remove(IdOrName, #{}).
network_remove(IdOrName, Opts) ->
    case request(delete, "/networks/" ++ quote(IdOrName), none, Opts) of
        {ok, Status, _H, _B} when Status =:= 204; Status =:= 200 -> ok;
        {ok, Status, _H, Body} -> {error, {docker_api, Status, Body}};
        {error, _} = E -> E
    end.

network_connect(Network, Container) ->
    network_connect(Network, Container, #{}).
network_connect(Network, Container, Opts) ->
    Body = #{<<"Container">> => to_bin(Container)},
    simple_post_body("/networks/" ++ quote(Network) ++ "/connect",
                     Body, Opts).

network_disconnect(Network, Container) ->
    network_disconnect(Network, Container, #{}).
network_disconnect(Network, Container, Opts) ->
    Body = #{<<"Container">> => to_bin(Container), <<"Force">> => false},
    simple_post_body("/networks/" ++ quote(Network) ++ "/disconnect",
                     Body, Opts).

simple_post_body(Path, Body, Opts) ->
    case request(post, Path, {json, Body}, Opts) of
        {ok, Status, _H, _B}
          when Status =:= 200; Status =:= 201; Status =:= 204 -> ok;
        {ok, Status, _H, Resp} -> {error, {docker_api, Status, Resp}};
        {error, _} = E -> E
    end.

private_ranges() ->
    [<<"10.0.0.0/8">>, <<"172.16.0.0/12">>, <<"192.168.0.0/16">>,
     <<"127.0.0.0/8">>, <<"169.254.0.0/16">>, <<"100.64.0.0/10">>,
     <<"::1/128">>, <<"fc00::/7">>, <<"fe80::/10">>].

%% Pure network-fence config builder + validation. A bridge network
%% alone cannot enforce a domain allowlist or private-range deny:
%% internal=true cuts external egress entirely, anything finer needs
%% host nftables in front of the bridge (see notes). This builder
%% validates the intent and emits the configs; it does not claim
%% enforcement the daemon cannot provide.
%%
%% Opts: #{name => "nestd-fence", internal => true,
%%         driver => bridge, subnet, gateway, labels,
%%         allow => ["host:port", ...], enable_internet => false}
fence_config(Opts) ->
    Name = to_bin(maps:get(name, Opts, <<"nestd-fence">>)),
    Internal = maps:get(internal, Opts, true),
    Internet = maps:get(enable_internet, Opts, false),
    Driver = to_bin(maps:get(driver, Opts, bridge)),
    Allow = [to_bin(A) || A <- maps:get(allow, Opts, [])],
    Checks = [fun() -> check_fence_combo(Internal, Internet, Driver) end,
              fun() -> check_allow(Allow) end,
              fun() -> check_subnet(maps:get(subnet, Opts, none)) end],
    case first_error(Checks) of
        {error, _} = E -> E;
        ok ->
            NetConfig = maps:merge(
                          #{name => Name, driver => Driver,
                            internal => Internal, attachable => true},
                          maps:with([subnet, gateway, labels], Opts)),
            {ok, #{name => Name,
                   network_create => NetConfig,
                   container_network => #{network_mode => Name,
                                          networks => [Name]},
                   host_config => #{<<"NetworkMode">> => Name},
                   egress_allow => Allow,
                   enable_internet => Internet,
                   private_ranges => private_ranges(),
                   notes =>
                       [<<"internal=true: no external egress at all; "
                          "published ports and same-network peers only">>,
                        <<"bridge alone cannot enforce domain allowlist "
                          "or private-range deny; put host nftables "
                          "forward rules (deny private/metadata first, "
                          "then allowlist) in front of the bridge">>,
                        <<"allowlist entries are validated here "
                          "(private/metadata hosts rejected) but "
                          "enforced by the host firewall, not the "
                          "daemon">>]}}
    end.

check_fence_combo(true, true, _Driver) ->
    {error, {invalid_fence, internal_with_internet}};
check_fence_combo(_Internal, _Internet, <<"host">>) ->
    {error, {invalid_fence, host_network_not_a_fence}};
check_fence_combo(_Internal, _Internet, <<"none">>) ->
    {error, {invalid_fence, none_network_not_a_fence}};
check_fence_combo(_, _, _) -> ok.

%% Reuse the egress gate: an entry allowlisted to itself still fails
%% when the host is private/metadata, which is exactly the check.
check_allow([]) -> ok;
check_allow([Entry | Rest]) ->
    case binary:split(Entry, <<":">>, [global]) of
        [Host, PortBin] ->
            case catch binary_to_integer(PortBin) of
                Port when is_integer(Port), Port > 0, Port =< 65535 ->
                    HostStr = binary_to_list(Host),
                    case nestd_egress:allowed(HostStr, Port,
                                                [{HostStr, Port}]) of
                        ok -> check_allow(Rest);
                        {error, private_range_denied} ->
                            {error, {private_range_denied, Entry}};
                        {error, R} -> {error, {invalid_allow, Entry, R}}
                    end;
                _ -> {error, {invalid_allow, Entry}}
            end;
        _ -> {error, {invalid_allow, Entry}}
    end.

check_subnet(none) -> ok;
check_subnet(Subnet) ->
    Ip = hd(binary:split(to_bin(Subnet), <<"/">>)),
    IpStr = binary_to_list(Ip),
    case nestd_egress:allowed(IpStr, 443, [{IpStr, 443}]) of
        {error, private_range_denied} -> ok;
        _ -> {error, {invalid_fence, subnet_not_private}}
    end.

first_error([]) -> ok;
first_error([F | Rest]) ->
    case F() of ok -> first_error(Rest); {error, _} = E -> E end.

%% Validate + create the fence network. Idempotent: a 409 (name
%% taken) inspects the existing network and returns its id.
create_fence(FenceOpts) -> create_fence(FenceOpts, #{}).
create_fence(FenceOpts, Opts) ->
    case fence_config(FenceOpts) of
        {error, _} = E -> E;
        {ok, Fence} ->
            NetConfig = maps:get(network_create, Fence),
            case network_create(NetConfig, Opts) of
                {ok, Id} -> {ok, Fence#{network_id => Id,
                                        existing => false}};
                {error, {docker_api, 409, _}} ->
                    case network_inspect(maps:get(name, Fence), Opts) of
                        {ok, Info} ->
                            case verify_existing_fence(Fence, Info) of
                                ok ->
                                    {ok, Fence#{network_id =>
                                                    maps:get(<<"Id">>, Info, <<>>),
                                                existing => true}};
                                {error, _} = E -> E
                            end;
                        {error, _} = E -> E
                    end;
                {error, _} = E -> E
            end
    end.

%% ---------- HTTP/1.1 over unix socket ----------

json_request(Method, Path, Body, Opts) ->
    ReqBody = case Body of
                  none -> none;
                  Map -> {json, Map}
              end,
    case request(Method, Path, ReqBody, Opts) of
        {ok, Status, _H, RespBody} when Status >= 200, Status < 300 ->
            case string:trim(RespBody) of
                <<>> -> {ok, #{}};
                Trimmed ->
                    case catch nestd_json:decode(Trimmed) of
                        {'EXIT', _} ->
                            {error, {docker_bad_json, RespBody}};
                        Value -> {ok, Value}
                    end
            end;
        {ok, Status, _H, RespBody} ->
            {error, {docker_api, Status, RespBody}};
        {error, _} = E -> E
    end.

%% -> {ok, Status, HeadersMap, BodyBinary} | {error, Typed}
request(Method, Path, Body, Opts) ->
    SocketPath = socket_path(Opts),
    Timeout = maps:get(timeout, Opts, ?DEFAULT_TIMEOUT),
    ConnectOpts = [binary, {packet, raw}, {active, false}],
    case gen_tcp:connect({local, SocketPath}, 0, ConnectOpts, Timeout) of
        {error, Reason} ->
            {error, {docker_unavailable, {SocketPath, Reason}}};
        {ok, Sock} ->
            Result = case gen_tcp:send(Sock, build_request(Method, Path,
                                                           Body)) of
                         ok -> read_response(Sock, Path, Timeout, <<>>);
                         {error, R} ->
                             {error, {docker_unavailable,
                                      {SocketPath, R}}}
                     end,
            gen_tcp:close(Sock),
            Result
    end.

build_request(Method, Path, Body) ->
    {ContentType, Payload} =
        case Body of
            none -> {none, <<>>};
            {json, Map} -> {<<"application/json">>,
                            nestd_json:encode(Map)};
            {raw, Type, Bin} -> {Type, Bin}
        end,
    MethodBin = string:uppercase(atom_to_binary(Method, utf8)),
    Headers = [<<"Host: docker\r\n">>,
               <<"Connection: close\r\n">>,
               case ContentType of
                   none -> <<>>;
                   _ -> <<"Content-Type: ", ContentType/binary, "\r\n">>
               end,
               <<"Content-Length: ",
                 (integer_to_binary(byte_size(Payload)))/binary,
                 "\r\n">>],
    [MethodBin, <<" ">>, Path, <<" HTTP/1.1\r\n">>, Headers,
     <<"\r\n">>, Payload].

read_response(Sock, Path, Timeout, Acc) ->
    case complete(Acc) of
        {done, Result} -> Result;
        more ->
            case gen_tcp:recv(Sock, 0, Timeout) of
                {ok, Data} ->
                    read_response(Sock, Path, Timeout,
                                  <<Acc/binary, Data/binary>>);
                {error, closed} -> finish_closed(Acc);
                {error, timeout} -> {error, {docker_timeout, Path}};
                {error, Reason} ->
                    {error, {docker_unavailable, {Path, Reason}}}
            end
    end.

%% Is Acc a whole response already? {done, Result} | more.
complete(Acc) ->
    case parse_head(Acc) of
        incomplete -> more;
        {ok, 100, _Headers, Rest} -> complete(Rest);
        {ok, 101, _Headers, _Rest} -> more;  %% hijack: read to close
        {ok, Status, Headers, Rest} ->
            case body_mode(Headers) of
                chunked ->
                    case decode_chunked(Rest) of
                        {ok, Body, _Tail} ->
                            {done, {ok, Status, Headers, Body}};
                        incomplete -> more;
                        {error, R} -> {done, {error, R}}
                    end;
                {length, N} when byte_size(Rest) >= N ->
                    <<Body:N/binary, _/binary>> = Rest,
                    {done, {ok, Status, Headers, Body}};
                {length, _} -> more;
                close -> more
            end
    end.

finish_closed(<<>>) -> {error, {docker_unavailable, closed_no_response}};
finish_closed(Acc) ->
    case parse_head(Acc) of
        incomplete -> {error, {docker_protocol, incomplete_headers}};
        {ok, 100, _H, Rest} -> finish_closed(Rest);
        {ok, Status, Headers, Rest} ->
            case body_mode(Headers) of
                chunked ->
                    case decode_chunked(Rest) of
                        {ok, Body, _} -> {ok, Status, Headers, Body};
                        _ -> {error, {docker_protocol,
                                      incomplete_chunked_body}}
                    end;
                {length, N} when byte_size(Rest) >= N ->
                    <<Body:N/binary, _/binary>> = Rest,
                    {ok, Status, Headers, Body};
                {length, _} ->
                    {error, {docker_protocol, short_body}};
                close -> {ok, Status, Headers, Rest}
            end
    end.

parse_head(Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [_] -> incomplete;
        [Head, Rest] ->
            [StatusLine | HeaderLines] =
                binary:split(Head, <<"\r\n">>, [global]),
            case binary:split(StatusLine, <<" ">>, [global]) of
                [_Version, StatusBin | _] ->
                    Headers = maps:from_list(
                                [header_pair(L) || L <- HeaderLines,
                                                   L =/= <<>>]),
                    {ok, binary_to_integer(StatusBin), Headers, Rest};
                _ -> incomplete
            end
    end.

header_pair(Line) ->
    case binary:split(Line, <<":">>) of
        [K, V] -> {string:lowercase(string:trim(K)), string:trim(V)};
        [K] -> {string:lowercase(string:trim(K)), <<>>}
    end.

body_mode(Headers) ->
    case maps:get(<<"transfer-encoding">>, Headers, <<>>) of
        TE when TE =/= <<>> ->
            case binary:match(string:lowercase(TE), <<"chunked">>) of
                nomatch -> close;
                _ -> chunked
            end;
        _ ->
            case maps:get(<<"content-length">>, Headers, none) of
                none -> close;
                Len -> {length, binary_to_integer(string:trim(Len))}
            end
    end.

decode_chunked(Bin) -> decode_chunked(Bin, <<>>).

decode_chunked(Bin, Acc) ->
    case binary:split(Bin, <<"\r\n">>) of
        [_] -> incomplete;
        [SizeLine, Rest] ->
            SizeStr = hd(binary:split(string:trim(SizeLine), <<";">>)),
            case catch binary_to_integer(string:trim(SizeStr), 16) of
                {'EXIT', _} ->
                    {error, {docker_protocol, {bad_chunk_size, SizeLine}}};
                0 -> {ok, Acc, Rest};
                Size when byte_size(Rest) >= Size + 2 ->
                    <<Chunk:Size/binary, "\r\n", Tail/binary>> = Rest,
                    decode_chunked(Tail, <<Acc/binary, Chunk/binary>>);
                _ -> incomplete
            end
    end.

%% ---------- small helpers ----------

quote(Value) -> uri_string:quote(to_list(Value)).

query(Params) ->
    case [atom_to_list(K) ++ "=" ++ quote(V)
          || {K, V} <- Params, V =/= false, V =/= 0] of
        [] -> "";
        Parts -> "?" ++ string:join(Parts, "&")
    end.

bool(true) -> 1;
bool(_) -> 0.

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> unicode:characters_to_binary(L);
to_bin(A) when is_atom(A) -> atom_to_binary(A, utf8);
to_bin(I) when is_integer(I) -> integer_to_binary(I).

to_list(B) when is_binary(B) -> binary_to_list(B);
to_list(L) when is_list(L) -> L;
to_list(A) when is_atom(A) -> atom_to_list(A);
to_list(I) when is_integer(I) -> integer_to_list(I).

%% A 409 name collision is only adopted when the existing network
%% really is the fence we asked for: Internal, Driver and (when
%% requested) subnet must match, else typed mismatch (an attacker
%% or stale non-internal network must not be silently adopted).
verify_existing_fence(Fence, Info) ->
    NetCfg = maps:get(network_create, Fence),
    WantInternal = maps:get(internal, NetCfg, true),
    WantDriver = to_bin(maps:get(driver, NetCfg, bridge)),
    GotInternal = maps:get(<<"Internal">>, Info, false),
    GotDriver = maps:get(<<"Driver">>, Info, <<>>),
    SubnetOk = case maps:get(subnet, NetCfg, none) of
                   none -> true;
                   Want ->
                       Ipam = maps:get(<<"IPAM">>, Info, #{}),
                       Cfgs = maps:get(<<"Config">>, Ipam, []),
                       lists:any(fun(C) ->
                                     maps:get(<<"Subnet">>, C, <<>>) =:= to_bin(Want)
                                 end, Cfgs)
               end,
    case {GotInternal =:= WantInternal, GotDriver =:= WantDriver, SubnetOk} of
        {true, true, true} -> ok;
        _ -> {error, {fence_conflict_mismatch,
                      #{want_internal => WantInternal,
                        got_internal => GotInternal,
                        want_driver => WantDriver,
                        got_driver => GotDriver,
                        subnet_ok => SubnetOk}}}
    end.
