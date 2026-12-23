%% In-container agent protocol: host <-> agent inside a Docker
%% container over TCP (length-prefixed JSON frames). The agent
%% runs exec/files/ports inside the container; absent agent =
%% typed error {error, {guest_unavailable, Reason}}, never fake
%% success. A loopback fake agent server is included for tests.
%% Errors: {"ok":false,"error":"..."} -> {error, {guest_error, Bin}}.
-module(nestd_guest).
-export([start_server/1, start_server/2, stop_server/1, server_port/1,
         exec/2, file_put/3, file_get/2, file_list/2, ports/1,
         forward/3, stop_forward/1, start_echo/0, request/2]).

%% ---- fake guest server -------------------------------------------
%% Opts: #{port => 0, root => Dir}. Files confined under root;
%% exec runs /bin/sh -c in root (fake agent: host shell, not a container).
start_server(Opts) -> start_server(maps:get(port, Opts, 0), Opts).
start_server(Port, Opts) ->
    Root = maps:get(root, Opts, "/tmp/nestd-guest-root"),
    ok = filelib:ensure_dir(filename:join(Root, "x")),
    case gen_tcp:listen(Port, [binary, {active, false}, {packet, raw},
                               {reuseaddr, true}, {ip, {127, 0, 0, 1}}]) of
        {ok, Listen} ->
            {ok, Actual} = inet:port(Listen),
            Pid = spawn_link(fun() -> accept_loop(Listen, Root) end),
            {ok, Pid, Actual};
        {error, Reason} -> {error, {guest_listen_failed, Reason}}
    end.

stop_server(Pid) -> exit(Pid, shutdown), ok.
server_port({_Pid, Port}) -> Port.

accept_loop(Listen, Root) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Handler = spawn(fun() -> serve(Sock, Root) end),
            ok = gen_tcp:controlling_process(Sock, Handler),
            accept_loop(Listen, Root);
        {error, closed} -> ok;
        {error, _} -> accept_loop(Listen, Root)
    end.

serve(Sock, Root) ->
    case read_frame(Sock) of
        {ok, Req} ->
            case handle(Req, Root, Sock) of
                relay -> ok;  %% forward took over the socket
                Resp ->
                    send_frame(Sock, Resp),
                    gen_tcp:close(Sock)
            end;
        {error, _} -> gen_tcp:close(Sock)
    end.

handle(#{<<"op">> := <<"exec">>, <<"command">> := Cmd}, Root, _Sock) ->
    {Exit, Out} = run_shell(binary_to_list(Cmd), Root),
    #{ok => true, exit => Exit, output => base64:encode(Out)};
handle(#{<<"op">> := <<"file_put">>, <<"path">> := Path,
         <<"data">> := Data}, Root, _Sock) ->
    case safe_path(Root, Path) of
        {ok, Full} ->
            ok = filelib:ensure_dir(Full),
            case file:write_file(Full, base64:decode(Data)) of
                ok -> #{ok => true};
                {error, R} -> err(R)
            end;
        E -> err(E)
    end;
handle(#{<<"op">> := <<"file_get">>, <<"path">> := Path}, Root, _Sock) ->
    case safe_path(Root, Path) of
        {ok, Full} ->
            case file:read_file(Full) of
                {ok, Bin} -> #{ok => true, data => base64:encode(Bin)};
                {error, R} -> err(R)
            end;
        E -> err(E)
    end;
handle(#{<<"op">> := <<"file_list">>, <<"path">> := Path}, Root, _Sock) ->
    case safe_path(Root, Path) of
        {ok, Full} ->
            case file:list_dir(Full) of
                {ok, Entries} ->
                    #{ok => true,
                      entries => [list_to_binary(E) || E <- Entries]};
                {error, R} -> err(R)
            end;
        E -> err(E)
    end;
handle(#{<<"op">> := <<"ports">>}, _Root, _Sock) ->
    %% Ports the guest reports as listening: echo helpers register
    %% in the process dictionary of the server via ets-free trick:
    %% read from application env set by start_echo/0 callers.
    #{ok => true, ports => application:get_env(nestd, guest_ports, [])};
handle(#{<<"op">> := <<"forward">>, <<"port">> := Port}, _Root, Sock) ->
    case gen_tcp:connect("127.0.0.1", Port,
                         [binary, {active, false}, {packet, raw}], 5000) of
        {ok, Target} ->
            send_frame(Sock, #{ok => true}),
            relay(Sock, Target),
            relay;
        {error, R} -> err({forward_target_unavailable, R})
    end;
handle(_Req, _Root, _Sock) -> err(unknown_op).

err(Reason) ->
    #{ok => false,
      error => list_to_binary(io_lib:format("~p", [Reason]))}.

safe_path(Root, Path) ->
    Rel = string:trim(binary_to_list(Path), leading, "/"),
    Parts = string:split(Rel, "/", all),
    case lists:member("..", Parts) of
        true -> {error, path_escape};
        false -> {ok, filename:join([Root | Parts])}
    end.

run_shell(Cmd, Root) ->
    case os:find_executable("sh") of
        false -> {127, <<"no shell in guest">>};
        Sh ->
            Port = open_port({spawn_executable, Sh},
                             [{args, ["-c", Cmd]}, binary, exit_status,
                              stderr_to_stdout, {cd, Root}]),
            Timeout = case application:get_env(
                             nestd, guest_exec_timeout_ms, 10000) of
                          I when is_integer(I), I > 0 -> I;
                          _ -> 10000
                      end,
            Deadline = erlang:monotonic_time(millisecond) + Timeout,
            collect(Port, <<>>, Deadline, max_output_bytes())
    end.

%% Output is capped (guest_max_output_bytes, default 16MiB)
%% and the 10s timeout is a total deadline, not per-chunk
%% inactivity: a command trickling or flooding output cannot
%% hold the handler or grow memory without bound. Over cap:
%% kill the port program, nonzero exit, truncated marker.
max_output_bytes() ->
    case application:get_env(nestd, guest_max_output_bytes,
                             16777216) of
        I when is_integer(I), I > 0 -> I;
        _ -> 16777216
    end.

collect(Port, Acc, Deadline, Cap) ->
    Remaining = Deadline - erlang:monotonic_time(millisecond),
    if Remaining =< 0 ->
           kill_port(Port), {124, Acc};
       true ->
           receive
               {Port, {data, Data}} ->
                   case byte_size(Acc) + byte_size(Data) > Cap of
                       true ->
                           kill_port(Port),
                           Keep = binary:part(
                                    <<Acc/binary, Data/binary>>,
                                    0, Cap),
                           {125, <<Keep/binary,
                                   "\n__nestd_output_truncated__\n">>};
                       false ->
                           collect(Port,
                                   <<Acc/binary, Data/binary>>,
                                   Deadline, Cap)
                   end;
               {Port, {exit_status, Exit}} -> {Exit, Acc}
           after Remaining ->
               kill_port(Port), {124, Acc}
           end
    end.

kill_port(Port) ->
    case erlang:port_info(Port, os_pid) of
        {os_pid, Pid} ->
            _ = os:cmd("kill -9 " ++ integer_to_list(Pid) ++
                       " 2>/dev/null"),
            ok;
        _ -> ok
    end,
    catch port_close(Port),
    ok.

%% Bidirectional raw relay between two sockets (active mode).
relay(A, B) ->
    inet:setopts(A, [{active, true}]),
    inet:setopts(B, [{active, true}]),
    relay_loop(A, B).

relay_loop(A, B) ->
    receive
        {tcp, A, Data} -> gen_tcp:send(B, Data), relay_loop(A, B);
        {tcp, B, Data} -> gen_tcp:send(A, Data), relay_loop(A, B);
        {tcp_closed, _} -> gen_tcp:close(A), gen_tcp:close(B), ok;
        {tcp_error, _, _} -> gen_tcp:close(A), gen_tcp:close(B), ok
    after 30000 -> gen_tcp:close(A), gen_tcp:close(B), ok
    end.

%% ---- client --------------------------------------------------------
%% Addr = {Host, Port}.
request({Host, Port}, Req) ->
    case gen_tcp:connect(Host, Port,
                         [binary, {active, false}, {packet, raw}], 5000) of
        {error, Reason} -> {error, {guest_unavailable, Reason}};
        {ok, Sock} ->
            ok = send_frame(Sock, Req),
            Result = case read_frame(Sock) of
                         {ok, #{<<"ok">> := true} = Resp} -> {ok, Resp};
                         {ok, #{<<"ok">> := false, <<"error">> := E}} ->
                             {error, {guest_error, E}};
                         {ok, Other} -> {error, {guest_bad_response, Other}};
                         {error, R} -> {error, {guest_unavailable, R}}
                     end,
            gen_tcp:close(Sock),
            Result
    end.

exec(Addr, Command) ->
    case request(Addr, #{op => <<"exec">>,
                         command => list_to_binary(Command)}) of
        {ok, Resp} ->
            {ok, #{exit => maps:get(<<"exit">>, Resp),
                   output => base64:decode(maps:get(<<"output">>, Resp))}};
        E -> E
    end.

file_put(Addr, Path, Bin) ->
    case request(Addr, #{op => <<"file_put">>,
                         path => list_to_binary(Path),
                         data => base64:encode(Bin)}) of
        {ok, _} -> ok;
        E -> E
    end.

file_get(Addr, Path) ->
    case request(Addr, #{op => <<"file_get">>,
                         path => list_to_binary(Path)}) of
        {ok, Resp} -> {ok, base64:decode(maps:get(<<"data">>, Resp))};
        E -> E
    end.

file_list(Addr, Path) ->
    case request(Addr, #{op => <<"file_list">>,
                         path => list_to_binary(Path)}) of
        {ok, Resp} -> {ok, maps:get(<<"entries">>, Resp)};
        E -> E
    end.

ports(Addr) ->
    case request(Addr, #{op => <<"ports">>}) of
        {ok, Resp} -> {ok, maps:get(<<"ports">>, Resp)};
        E -> E
    end.

%% forward(GuestAddr, GuestPort, HostPort) -> {ok, ProxyPid, Actual}
%% Host-side TCP listener; each connection tunnels through the
%% guest protocol to 127.0.0.1:GuestPort inside the guest.
forward({Host, Port}, GuestPort, HostPort) ->
    case gen_tcp:listen(HostPort, [binary, {active, false},
                                   {packet, raw}, {reuseaddr, true},
                                   {ip, {127, 0, 0, 1}}]) of
        {ok, Listen} ->
            {ok, Actual} = inet:port(Listen),
            Pid = spawn(fun() ->
                            forward_loop(Listen, Host, Port, GuestPort)
                        end),
            {ok, Pid, Actual};
        {error, Reason} -> {error, {forward_listen_failed, Reason}}
    end.

stop_forward(Pid) -> exit(Pid, shutdown), ok.

forward_loop(Listen, Host, Port, GuestPort) ->
    case gen_tcp:accept(Listen) of
        {ok, Client} ->
            Handler = spawn(fun() ->
                                forward_conn(Client, Host, Port, GuestPort)
                            end),
            ok = gen_tcp:controlling_process(Client, Handler),
            forward_loop(Listen, Host, Port, GuestPort);
        {error, closed} -> ok;
        {error, _} -> forward_loop(Listen, Host, Port, GuestPort)
    end.

forward_conn(Client, Host, Port, GuestPort) ->
    case gen_tcp:connect(Host, Port,
                         [binary, {active, false}, {packet, raw}], 5000) of
        {ok, Guest} ->
            ok = send_frame(Guest, #{op => <<"forward">>,
                                     port => GuestPort}),
            case read_frame(Guest) of
                {ok, #{<<"ok">> := true}} -> relay(Client, Guest);
                _ -> gen_tcp:close(Client), gen_tcp:close(Guest)
            end;
        {error, _} -> gen_tcp:close(Client)
    end.

%% Echo service helper (a fake guest-side listening port).
start_echo() ->
    {ok, Listen} = gen_tcp:listen(0, [binary, {active, false},
                                      {packet, raw}, {reuseaddr, true},
                                      {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(Listen),
    Pid = spawn(fun() -> echo_loop(Listen) end),
    Ports = application:get_env(nestd, guest_ports, []),
    application:set_env(nestd, guest_ports, lists:usort([Port | Ports])),
    {ok, Pid, Port}.

echo_loop(Listen) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Handler = spawn(fun() -> echo_conn(Sock) end),
            ok = gen_tcp:controlling_process(Sock, Handler),
            echo_loop(Listen);
        {error, _} -> ok
    end.

echo_conn(Sock) ->
    case gen_tcp:recv(Sock, 0, 10000) of
        {ok, Data} -> gen_tcp:send(Sock, Data), echo_conn(Sock);
        {error, _} -> gen_tcp:close(Sock)
    end.

%% ---- framing -------------------------------------------------------
send_frame(Sock, Map) ->
    Bin = nestd_json:encode(Map),
    gen_tcp:send(Sock, <<(byte_size(Bin)):32/big, Bin/binary>>).

read_frame(Sock) ->
    case gen_tcp:recv(Sock, 4, 5000) of
        {ok, <<Len:32/big>>} when Len =< 67108864 ->
            case gen_tcp:recv(Sock, Len, 5000) of
                {ok, Bin} ->
                    case catch nestd_json:decode(Bin) of
                        M when is_map(M) -> {ok, M};
                        _ -> {error, bad_frame}
                    end;
                E -> E
            end;
        {ok, _} -> {error, bad_frame};
        E -> E
    end.
