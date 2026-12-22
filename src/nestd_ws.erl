%% WebSocket server RFC6455 over gen_tcp. Park/hibernate: socket
%% held by connection process, cell process shed after connect;
%% incoming text frame wakes cell via router, reply is state JSON.
%% v1.2.1 chaos hardening: strict handshake (GET, Upgrade /
%% Connection tokens, version, 16-byte base64 key), strict
%% frame protocol in decode_frame2/1 (RSV, opcode, control
%% fin/size, minimal length encoding, close payload), total
%% handshake + partial-frame deadlines (trickle bounded),
%% fragmentation state violations close 1002 instead of being
%% silently ignored/overwritten.
-module(nestd_ws).
-behaviour(gen_server).
-export([start_link/0, port/0, accept_key/1, encode_frame/2,
         decode_frame/1, decode_frame2/1, text_frame/1, binary_frame/1,
         ping_frame/1, pong_frame/1, close_frame/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
port() ->
    %% Configured 0 = ephemeral (tests): report the actual
    %% bound port once listening, never a guessed fixed port.
    case persistent_term:get({nestd_actual_port, ws_port}, undefined) of
        P when is_integer(P), P > 0 -> P;
        _ -> configured_port()
    end.
configured_port() ->
    case os:getenv("NESTD_WS_PORT") of
        false -> application:get_env(nestd, ws_port, 8788);
        V -> case (catch list_to_integer(string:trim(V))) of
                 I when is_integer(I), I >= 0, I =< 65535 -> I;
                 _ -> application:get_env(nestd, ws_port, 8788)
             end
    end.

init([]) ->
    {ok, Listen} = gen_tcp:listen(configured_port(), [binary, {active, false},
                                           {ip, nestd_http:bind_ip()},
                                           {reuseaddr, true}, {packet, raw}]),
    {ok, Actual} = inet:port(Listen),
    persistent_term:put({nestd_actual_port, ws_port}, Actual),
    spawn_link(fun() -> accept(Listen) end),
    {ok, Listen}.
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.
terminate(_Reason, _S) ->
    persistent_term:erase({nestd_actual_port, ws_port}), ok.

accept(Listen) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Max = application:get_env(nestd, ws_max_connections,
                                      application:get_env(
                                        nestd, max_connections, 10000)),
            Over = conn_count(1) > Max,
            Limited = case Over of
                          true -> true;
                          false ->
                              case (catch nestd_ratelimit:allow(
                                            ws_conn, 2000, 1000)) of
                                  {error, {rate_limited, _}} -> true;
                                  _ -> false
                              end
                      end,
            case Limited of
                true -> conn_count(-1), gen_tcp:close(Sock);
                false -> WsPid = whereis(?MODULE),
                         spawn(fun() ->
                                   %% Conn processes are unlinked;
                                   %% without a watcher they (and
                                   %% their sockets) survive an app
                                   %% stop / ws restart as orphans
                                   %% still able to wake cells.
                                   spawn(fun() -> watch_conn(WsPid,
                                                             self(),
                                                             Sock) end),
                                   try conn(Sock)
                                   after conn_count(-1) end
                               end)
            end,
            accept(Listen);
        {error, _} -> ok
    end.
watch_conn(WsPid, ConnPid, Sock) when is_pid(WsPid) ->
    erlang:monitor(process, WsPid),
    erlang:monitor(process, ConnPid),
    receive
        {'DOWN', _, process, WsPid, _} ->
            gen_tcp:close(Sock),
            receive {'DOWN', _, process, ConnPid, _} -> ok
                    after 5000 -> ok end;
        {'DOWN', _, process, ConnPid, _} -> ok
    end;
watch_conn(_, _, _) -> ok.

conn_count(Delta) ->
    case ets:info(nestd_ws_conns) of
        undefined -> try ets:new(nestd_ws_conns, [named_table, public])
                     catch _:_ -> ok end;
        _ -> ok
    end,
    ets:update_counter(nestd_ws_conns, count, Delta, {count, 0}).

accept_key(Key) ->
    base64:encode(crypto:hash(sha, <<Key/binary,
        "258EAFA5-E914-47DA-95CA-C5AB0DC85B11">>)).

conn(Sock) ->
    case recv_head(Sock, <<>>) of
        {ok, Head, Rest} ->
            case handshake(Head) of
                {ok, Class, Id, Key} ->
                    Resp = ["HTTP/1.1 101 Switching Protocols\r\n",
                            "Upgrade: websocket\r\nConnection: Upgrade\r\n",
                            "Sec-WebSocket-Accept: ", accept_key(Key), "\r\n\r\n"],
                    %% Park: activate then shed cell; socket stays held.
                    case (catch nestd_router:get_state(Class, Id)) of
                        {ok, _} ->
                            gen_tcp:send(Sock, Resp),
                            catch nestd_router:shed(Class, Id),
                            loop(Sock, Class, Id, Rest, none);
                        _ -> gen_tcp:close(Sock)
                    end;
                error -> gen_tcp:close(Sock)
            end;
        _ -> gen_tcp:close(Sock)
    end.

recv_head(Sock, Acc) ->
    Deadline = erlang:monotonic_time(millisecond) +
               application:get_env(nestd, ws_handshake_deadline_ms, 10000),
    recv_head(Sock, Acc, Deadline).
recv_head(_Sock, Acc, _Deadline) when byte_size(Acc) > 65536 ->
    {error, header_too_large};
recv_head(Sock, Acc, Deadline) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] when byte_size(Head) =< 65536 -> {ok, Head, Rest};
        [_Head, _Rest] -> {error, header_too_large};
        _ ->
            Remaining = Deadline - erlang:monotonic_time(millisecond),
            case Remaining =< 0 of
                true -> {error, timeout};
                false ->
                    case gen_tcp:recv(Sock, 0, min(Remaining, 5000)) of
                        {ok, D} ->
                            recv_head(Sock, <<Acc/binary, D/binary>>,
                                      Deadline);
                        E -> E
                    end
            end
    end.

handshake(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    [Req | Headers] = Lines,
    {Method, Path, Version} =
        case binary:split(Req, <<" ">>, [global]) of
            [M, P, V] -> {M, P, V};
            _ -> {<<>>, <<>>, <<>>}
        end,
    Key = header(<<"sec-websocket-key">>, Headers),
    HeadersOk =
        Method =:= <<"GET">> andalso Version =:= <<"HTTP/1.1">> andalso
        lists:all(fun(H) -> binary:match(H, <<":">>) =/= nomatch end,
                  Headers) andalso
        header_token(<<"upgrade">>, Headers, <<"websocket">>) andalso
        header_token(<<"connection">>, Headers, <<"upgrade">>) andalso
        version_ok(Headers) andalso key_ok(Key, Headers),
    [PathOnly | _] = binary:split(Path, <<"?">>),
    Segs = [S || S <- binary:split(PathOnly, <<"/">>, [global]), S =/= <<>>],
    SegsOk = case Segs of
                 [<<"ws">>, C, I] -> valid_segment(C) andalso valid_segment(I);
                 _ -> false
             end,
    case {Segs, Key, HeadersOk andalso SegsOk andalso
                      ws_authorized(Path, Headers) andalso
                      origin_ok(Headers)} of
        {[<<"ws">>, Class, Id], K, true} when K =/= none ->
            {ok, binary_to_list(Class), binary_to_list(Id), K};
        _ -> error
    end.
valid_segment(S) ->
    S =/= <<>> andalso S =/= <<".">> andalso S =/= <<"..">> andalso
    binary:match(S, [<<"%">>, <<"\\">>, <<"/">>]) =:= nomatch andalso
    lists:all(fun(C) -> C > 32 andalso C < 127 end, binary_to_list(S)).
header_token(Name, Headers, Token) ->
    case header(Name, Headers) of
        none -> false;
        V -> Tokens = [string:lowercase(string:trim(T))
                       || T <- binary:split(V, <<",">>, [global])],
             lists:member(Token, Tokens)
    end.
%% Version header is required by RFC6455; absent is tolerated
%% for existing non-browser clients, wrong is not.
version_ok(Headers) ->
    case header(<<"sec-websocket-version">>, Headers) of
        none -> true;
        <<"13">> -> true;
        _ -> false
    end.
key_ok(none, _Headers) -> false;
key_ok(Key, Headers) ->
    Matches = [1 || H <- Headers,
                    [K, _V] <- [binary:split(H, <<":">>)],
                    string:lowercase(string:trim(K)) =:=
                        <<"sec-websocket-key">>],
    length(Matches) =:= 1 andalso
        case (catch base64:decode(Key)) of
            B when is_binary(B) -> byte_size(B) =:= 16;
            _ -> false
        end.
%% Origin check (bug 5): browser Origin must match Host or
%% NESTD_WS_ORIGINS allowlist (comma list). No Origin = non-browser.
origin_ok(Headers) ->
    case header(<<"origin">>, Headers) of
        none -> true;
        Origin ->
            Host = header(<<"host">>, Headers),
            Allow = case os:getenv("NESTD_WS_ORIGINS") of
                        false -> [];
                        S -> [string:trim(X) || X <- string:split(S, ",", all)]
                    end,
            lists:member(binary_to_list(Origin), Allow) orelse
            (Host =/= none andalso
             (Origin =:= <<"http://", Host/binary>> orelse
              Origin =:= <<"https://", Host/binary>>))
    end.
%% Header Bearer preferred; ?token= kept for browser compat
%% (constant-time compare either way). Credential is the data
%% token when configured, else operator secret fallback.
ws_authorized(Path, Headers) ->
    case nestd_auth:data_auth_required() of
        false -> true;
        true ->
            %% Any RBAC role token (data/operator/admin, or the
            %% operator secret in no-data-token fallback mode).
            Token = case binary:split(Path, <<"token=">>) of
                        [_, T] -> hd(binary:split(T, <<"&">>));
                        _ -> none
                    end,
            BearerOk = case header(<<"authorization">>, Headers) of
                           <<"Bearer ", BT/binary>> ->
                               case nestd_auth:role_of_token(BT) of
                                   {ok, _Role} -> true;
                                   _ -> false
                               end;
                           _ -> false
                       end,
            BearerOk orelse
                (Token =/= none andalso
                 element(1, nestd_auth:role_of_token(Token)) =:= ok)
    end.

header(Name, Headers) ->
    Matches = [V || H <- Headers,
                    [K, V] <- [binary:split(H, <<":">>)],
                    string:lowercase(string:trim(K)) =:= Name],
    case Matches of [V | _] -> string:trim(V); [] -> none end.

%% Frag = none | {Op, AccBin} for fragmented text/binary.
%% PartialSince bounds a trickled partial frame; an idle parked
%% connection (empty buffer) keeps the 60s park recv.
loop(Sock, Class, Id, Buf, Frag) ->
    Since = case Buf of
                <<>> -> none;
                _ -> erlang:monotonic_time(millisecond)
            end,
    loop(Sock, Class, Id, Buf, Frag, Since).
loop(Sock, Class, Id, Buf, Frag, Since) ->
    case decode_frame2(Buf) of
        {ok, #{masked := false}, _Rest} ->
            %% RFC6455: client frames MUST be masked.
            close_with(Sock, 1002);
        {ok, #{fin := Fin, op := Op, payload := Payload}, Rest} ->
            case Op of
                1 -> data_frame(Sock, Class, Id, Rest, 1, Payload,
                                Fin, Frag);
                2 -> data_frame(Sock, Class, Id, Rest, 2, Payload,
                                Fin, Frag);
                0 -> case Frag of
                         {OrigOp, Acc} ->
                             handle_data(Sock, Class, Id, Rest, OrigOp,
                                         <<Acc/binary, Payload/binary>>,
                                         Fin, Frag);
                         none -> close_with(Sock, 1002)
                     end;
                9 -> gen_tcp:send(Sock, pong_frame(Payload)),
                     loop(Sock, Class, Id, Rest, Frag);
                10 -> loop(Sock, Class, Id, Rest, Frag);
                8 -> case close_code_ok(Payload) of
                         true ->
                             gen_tcp:send(Sock, close_frame(Payload)),
                             gen_tcp:close(Sock);
                         false -> close_with(Sock, 1002)
                     end
            end;
        incomplete ->
            Timeout = case {Buf, Since} of
                          {<<>>, _} -> 60000;
                          {_, none} -> 60000;
                          _ ->
                              Deadline = Since + application:get_env(
                                                   nestd,
                                                   ws_frame_deadline_ms,
                                                   30000),
                              Deadline -
                                  erlang:monotonic_time(millisecond)
                      end,
            case Timeout =< 0 of
                true -> gen_tcp:close(Sock);
                false ->
                    case gen_tcp:recv(Sock, 0, min(Timeout, 60000)) of
                        {ok, D} ->
                            Since2 = case Since of
                                         none ->
                                             erlang:monotonic_time(
                                               millisecond);
                                         _ -> Since
                                     end,
                            loop(Sock, Class, Id,
                                 <<Buf/binary, D/binary>>, Frag, Since2);
                        _ -> gen_tcp:close(Sock)
                    end
            end;
        {error, frame_too_large} -> close_with(Sock, 1009);
        {error, {protocol, _}} -> close_with(Sock, 1002);
        {error, _} -> gen_tcp:close(Sock)
    end.

%% A new data frame may not start while a fragmented message
%% is open (control frames may interleave, handled above).
data_frame(Sock, _Class, _Id, _Rest, _Op, _Payload, _Fin, Frag)
  when Frag =/= none ->
    close_with(Sock, 1002);
data_frame(Sock, Class, Id, Rest, Op, Payload, Fin, Frag) ->
    handle_data(Sock, Class, Id, Rest, Op, Payload, Fin, Frag).

close_with(Sock, Code) ->
    gen_tcp:send(Sock, close_frame(<<Code:16>>)),
    gen_tcp:close(Sock).

close_code_ok(<<>>) -> true;
close_code_ok(<<Code:16, _/binary>>) ->
    (Code >= 1000 andalso Code =< 1014 andalso
     Code =/= 1005 andalso Code =/= 1006) orelse
    (Code >= 3000 andalso Code =< 4999);
close_code_ok(_) -> false.

handle_data(Sock, _Class, _Id, _Rest, _Op, Payload, _Fin, _Frag)
  when byte_size(Payload) > 1048576 ->
    %% Fragmented message total cap 1 MiB.
    gen_tcp:send(Sock, close_frame(<<1009:16>>)),
    gen_tcp:close(Sock);
handle_data(Sock, Class, Id, Rest, Op, Payload, false, _Frag) ->
    loop(Sock, Class, Id, Rest, {Op, Payload});
handle_data(Sock, Class, Id, Rest, Op, Payload, true, _Frag) ->
    case (catch nestd_router:send(Class, Id, Payload)) of
        {ok, State} -> handle_data_reply(Sock, Class, Id, Rest, Op, State);
        _ -> close_with(Sock, 1011)
    end.
handle_data_reply(Sock, Class, Id, Rest, Op, State) ->
    %% v1.1.0 fast path: reply carries count + last 50 messages
    %% only (full history via HTTP /cell/:c/:i/state). Encoding the
    %% whole growing history per frame was O(n^2) on echo.
    Msgs = maps:get(messages, State),
    Recent = case length(Msgs) > 50 of
                 true -> lists:nthtail(length(Msgs) - 50, Msgs);
                 false -> Msgs
             end,
    Reply = nestd_json:encode(
        #{count => maps:get(count, State), messages => Recent}),
    gen_tcp:send(Sock, encode_frame(Op, Reply)),
    loop(Sock, Class, Id, Rest, none).

text_frame(Payload) -> encode_frame(1, Payload).
binary_frame(Payload) -> encode_frame(2, Payload).
ping_frame(Payload) -> encode_frame(9, Payload).
pong_frame(Payload) -> encode_frame(10, Payload).
close_frame(Payload) -> encode_frame(8, Payload).

%% Server frame: FIN + opcode, unmasked.
encode_frame(Op, Payload) ->
    Len = byte_size(Payload),
    Head = if Len < 126 -> <<(16#80 bor Op), Len>>;
              Len < 65536 -> <<(16#80 bor Op), 126, Len:16>>;
              true -> <<(16#80 bor Op), 127, Len:64>>
           end,
    <<Head/binary, Payload/binary>>.

%% Client frame: masked per RFC. Returns {ok,Op,Payload,Rest}|incomplete.
decode_frame(<<_FinOp, _MaskLen, _/binary>> = Bin) when byte_size(Bin) < 2 ->
    incomplete;
decode_frame(<<FinOp, MaskLen, Rest/binary>>) ->
    Op = FinOp band 16#0f,
    Masked = MaskLen band 16#80,
    Len0 = MaskLen band 16#7f,
    case frame_len(Len0, Rest) of
        incomplete -> incomplete;
        {error, _} = E -> E;
        {Len, Rest1} ->
            MaskBytes = case Masked of 0 -> 0; _ -> 4 end,
            case Rest1 of
                <<Mask:MaskBytes/binary, Payload:Len/binary, Tail/binary>> ->
                    {ok, Op, unmask(Payload, Mask), Tail};
                _ -> incomplete
            end
    end;
decode_frame(_) -> incomplete.

%% decode_frame2: like decode_frame/1 plus fin/masked bits and
%% strict RFC6455 protocol validation for client frames.
%% {ok, #{fin,op,masked,payload}, Rest} | incomplete
%% | {error, frame_too_large} | {error, {protocol, Reason}}
%% decode_frame/1 stays lenient: it also parses server frames
%% in clients/tests.
decode_frame2(<<FinOp, MaskLen, _/binary>> = Bin) ->
    case decode_frame(Bin) of
        {ok, Op, Payload, Rest} ->
            Fin = (FinOp band 16#80) =/= 0,
            Len0 = MaskLen band 16#7f,
            Checks = [{rsv_set, (FinOp band 16#70) =:= 0},
                      {bad_opcode, lists:member(Op, [0, 1, 2, 8, 9, 10])},
                      {fragmented_control, Op < 8 orelse Fin},
                      {control_too_large,
                       Op < 8 orelse byte_size(Payload) =< 125},
                      {nonminimal_length,
                       (Len0 < 126) orelse
                       (Len0 =:= 126 andalso byte_size(Payload) >= 126) orelse
                       (Len0 =:= 127 andalso byte_size(Payload) > 65535)},
                      {bad_close_payload,
                       Op =/= 8 orelse byte_size(Payload) =/= 1}],
            case [R || {R, false} <- Checks] of
                [] ->
                    {ok, #{fin => Fin, op => Op,
                           masked => (MaskLen band 16#80) =/= 0,
                           payload => Payload}, Rest};
                [Reason | _] -> {error, {protocol, Reason}}
            end;
        Other -> Other
    end;
decode_frame2(_) -> incomplete.

frame_len(Len, Rest) when Len < 126 -> {Len, Rest};
frame_len(127, <<Len:64, _/binary>>) when Len > 1048576 -> {error, frame_too_large};
frame_len(126, <<Len:16, Rest/binary>>) -> {Len, Rest};
frame_len(127, <<Len:64, Rest/binary>>) -> {Len, Rest};
frame_len(_, _) -> incomplete.

%% v1.1.0: 4-byte chunk XOR, no list conversion per byte.
unmask(Payload, <<>>) -> Payload;
unmask(Payload, <<M0, M1, M2, M3>>) -> unmask(Payload, M0, M1, M2, M3, <<>>).
unmask(<<A, B, C, D, Rest/binary>>, M0, M1, M2, M3, Acc) ->
    unmask(Rest, M0, M1, M2, M3,
           <<Acc/binary, (A bxor M0), (B bxor M1), (C bxor M2), (D bxor M3)>>);
unmask(<<A, B, C>>, M0, M1, M2, _M3, Acc) ->
    <<Acc/binary, (A bxor M0), (B bxor M1), (C bxor M2)>>;
unmask(<<A, B>>, M0, M1, _M2, _M3, Acc) ->
    <<Acc/binary, (A bxor M0), (B bxor M1)>>;
unmask(<<A>>, M0, _M1, _M2, _M3, Acc) -> <<Acc/binary, (A bxor M0)>>;
unmask(<<>>, _M0, _M1, _M2, _M3, Acc) -> Acc.
