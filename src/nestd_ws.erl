%% WebSocket server RFC6455 over gen_tcp. Park/hibernate: socket
%% held by connection process, cell process shed after connect;
%% incoming text frame wakes cell via router, reply is state JSON.
-module(nestd_ws).
-behaviour(gen_server).
-export([start_link/0, port/0, accept_key/1, encode_frame/2,
         decode_frame/1, decode_frame2/1, text_frame/1, binary_frame/1,
         ping_frame/1, pong_frame/1, close_frame/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
port() ->
    case os:getenv("NESTD_WS_PORT") of
        false -> application:get_env(nestd, ws_port, 8788);
        V -> list_to_integer(V)
    end.

init([]) ->
    {ok, Listen} = gen_tcp:listen(port(), [binary, {active, false},
                                           {ip, nestd_http:bind_ip()},
                                           {reuseaddr, true}, {packet, raw}]),
    spawn_link(fun() -> accept(Listen) end),
    {ok, Listen}.
handle_call(_, _From, S) -> {reply, ok, S}.
handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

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
                false -> spawn(fun() ->
                                   try conn(Sock)
                                   after conn_count(-1) end
                               end)
            end,
            accept(Listen);
        {error, _} -> ok
    end.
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
                    case nestd_router:get_state(Class, Id) of
                        {ok, _} ->
                            gen_tcp:send(Sock, Resp),
                            nestd_router:shed(Class, Id),
                            loop(Sock, Class, Id, Rest, none);
                        {error, _} -> gen_tcp:close(Sock)
                    end;
                error -> gen_tcp:close(Sock)
            end;
        _ -> gen_tcp:close(Sock)
    end.

recv_head(_Sock, Acc) when byte_size(Acc) > 65536 -> {error, header_too_large};
recv_head(Sock, Acc) ->
    case binary:split(Acc, <<"\r\n\r\n">>) of
        [Head, Rest] -> {ok, Head, Rest};
        _ -> case gen_tcp:recv(Sock, 0, 5000) of
                 {ok, D} -> recv_head(Sock, <<Acc/binary, D/binary>>);
                 E -> E
             end
    end.

handshake(Head) ->
    Lines = binary:split(Head, <<"\r\n">>, [global]),
    [Req | Headers] = Lines,
    Path = case binary:split(Req, <<" ">>, [global]) of
               [_, P, _] -> P; _ -> <<>> end,
    Key = header(<<"sec-websocket-key">>, Headers),
    [PathOnly | _] = binary:split(Path, <<"?">>),
    Segs = [S || S <- binary:split(PathOnly, <<"/">>, [global]), S =/= <<>>],
    SegsOk = case Segs of
                 [<<"ws">>, C, I] -> valid_segment(C) andalso valid_segment(I);
                 _ -> false
             end,
    case {Segs, Key, SegsOk andalso ws_authorized(Path, Headers) andalso
                      origin_ok(Headers)} of
        {[<<"ws">>, Class, Id], K, true} when K =/= none ->
            {ok, binary_to_list(Class), binary_to_list(Id), K};
        _ -> error
    end.
valid_segment(S) ->
    S =/= <<>> andalso S =/= <<".">> andalso S =/= <<"..">> andalso
    binary:match(S, [<<"%">>, <<"\\">>, <<"/">>]) =:= nomatch andalso
    lists:all(fun(C) -> C > 32 andalso C < 127 end, binary_to_list(S)).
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
            Cred = nestd_auth:data_credential(),
            Token = case binary:split(Path, <<"?token=">>) of
                        [_, T] -> hd(binary:split(T, <<"&">>));
                        _ -> none
                    end,
            BearerOk = case header(<<"authorization">>, Headers) of
                           <<"Bearer ", BT/binary>> ->
                               nestd_auth:token_equals(
                                 string:trim(BT), Cred);
                           _ -> false
                       end,
            BearerOk orelse
                (Token =/= none andalso
                 nestd_auth:token_equals(Token, Cred))
    end.

header(Name, Headers) ->
    Matches = [V || H <- Headers,
                    [K, V] <- [binary:split(H, <<":">>)],
                    string:lowercase(string:trim(K)) =:= Name],
    case Matches of [V | _] -> string:trim(V); [] -> none end.

%% Frag = none | {Op, AccBin} for fragmented text/binary.
loop(Sock, Class, Id, Buf, Frag) ->
    case decode_frame2(Buf) of
        {ok, #{masked := false}, _Rest} ->
            %% RFC6455: client frames MUST be masked.
            gen_tcp:send(Sock, close_frame(<<1002:16>>)),
            gen_tcp:close(Sock);
        {ok, #{fin := Fin, op := Op, payload := Payload}, Rest} ->
            case Op of
                1 -> handle_data(Sock, Class, Id, Rest, 1, Payload, Fin, Frag);
                2 -> handle_data(Sock, Class, Id, Rest, 2, Payload, Fin, Frag);
                0 -> case Frag of
                         {OrigOp, Acc} ->
                             handle_data(Sock, Class, Id, Rest, OrigOp,
                                         <<Acc/binary, Payload/binary>>,
                                         Fin, Frag);
                         none -> loop(Sock, Class, Id, Rest, Frag)
                     end;
                9 -> gen_tcp:send(Sock, pong_frame(Payload)),
                     loop(Sock, Class, Id, Rest, Frag);
                10 -> loop(Sock, Class, Id, Rest, Frag);
                8 -> gen_tcp:send(Sock, close_frame(Payload)),
                     gen_tcp:close(Sock);
                _ -> loop(Sock, Class, Id, Rest, Frag)
            end;
        incomplete ->
            case gen_tcp:recv(Sock, 0, 60000) of
                {ok, D} -> loop(Sock, Class, Id, <<Buf/binary, D/binary>>, Frag);
                _ -> gen_tcp:close(Sock)
            end;
        {error, _} -> gen_tcp:close(Sock)
    end.

handle_data(Sock, _Class, _Id, _Rest, _Op, Payload, _Fin, _Frag)
  when byte_size(Payload) > 1048576 ->
    %% Fragmented message total cap 1 MiB.
    gen_tcp:send(Sock, close_frame(<<1009:16>>)),
    gen_tcp:close(Sock);
handle_data(Sock, Class, Id, Rest, Op, Payload, false, _Frag) ->
    loop(Sock, Class, Id, Rest, {Op, Payload});
handle_data(Sock, Class, Id, Rest, Op, Payload, true, _Frag) ->
    case nestd_router:send(Class, Id, Payload) of
        {ok, State} -> handle_data_reply(Sock, Class, Id, Rest, Op, State);
        {error, _} ->
            gen_tcp:send(Sock, close_frame(<<1011:16>>)),
            gen_tcp:close(Sock)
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

%% decode_frame2: like decode_frame/1 plus fin bit, for
%% fragmented messages. {ok, #{fin,op,payload}, Rest} | incomplete
decode_frame2(<<FinOp, MaskLen, _/binary>> = Bin) ->
    case decode_frame(Bin) of
        {ok, Op, Payload, Rest} ->
            {ok, #{fin => (FinOp band 16#80) =/= 0, op => Op,
                   masked => (MaskLen band 16#80) =/= 0,
                   payload => Payload}, Rest};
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
