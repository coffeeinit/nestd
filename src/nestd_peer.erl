%% Cross-node peer transport: gen_tcp server/client, HMAC-signed
%% frames (nestd_auth sign/verify, 30s window + nonce replay).
%% Frame: <<Len:32, Ts:64/signed, NonceLen:16, Nonce, Sig:64,
%% Body>> where Body = term_to_binary(Payload), Sig =
%% nestd_auth:sign(Secret, POST, /peer, Body, Ts, Nonce) (hex).
%% The header is raw bytes: HMAC is verified BEFORE any
%% binary_to_term, so an unauthenticated compressed-ETF frame
%% cannot expand in memory. Compressed Body is rejected too.
%% Reply frame is signed the same way. Wire format changed in
%% the security fix: both ends are nestd, upgrade together.
%% Default handler routes {cell_message, App, Class, Id, Msg} to
%% the local nestd_router; a custom handler fun may be given.
-module(nestd_peer).
-export([start_link/1, stop/1, port/1, forward/3, forward/4,
         forward_cell/6, route/6]).

%% Opts: #{port => 0, secret => binary(), handler => fun/1}
start_link(Opts) ->
    Secret = maps:get(secret, Opts),
    Handler = maps:get(handler, Opts, fun default_handler/1),
    Parent = self(),
    Pid = spawn_link(fun() -> server_init(Parent, Opts, Secret, Handler) end),
    receive {peer_listening, Pid, Port} -> {ok, Pid, Port}
    after 5000 -> {error, listen_timeout} end.

stop(Pid) -> Pid ! stop, ok.
port(Pid) ->
    Pid ! {port, self()},
    receive {peer_port, Pid, Port} -> Port after 5000 -> {error, timeout} end.

server_init(Parent, Opts, Secret, Handler) ->
    {ok, Listen} = gen_tcp:listen(maps:get(port, Opts, 0),
                                  [binary, {active, false},
                                   {reuseaddr, true}, {packet, raw}]),
    {ok, Port} = inet:port(Listen),
    Parent ! {peer_listening, self(), Port},
    accept_loop(Listen, Port, Secret, Handler).

accept_loop(Listen, Port, Secret, Handler) ->
    receive
        stop -> gen_tcp:close(Listen), ok;
        {port, From} -> From ! {peer_port, self(), Port},
                        accept_loop(Listen, Port, Secret, Handler)
    after 0 ->
        case gen_tcp:accept(Listen, 200) of
            {ok, Sock} ->
                spawn(fun() -> conn(Sock, Secret, Handler) end),
                accept_loop(Listen, Port, Secret, Handler);
            {error, timeout} -> accept_loop(Listen, Port, Secret, Handler);
            {error, _} -> ok
        end
    end.

conn(Sock, Secret, Handler) ->
    case recv_frame(Sock) of
        {ok, Frame} ->
            Reply = case verify_frame(Secret, Frame) of
                        {ok, Payload} ->
                            case (catch Handler(Payload)) of
                                {'EXIT', Reason} -> {error, {handler_crashed, Reason}};
                                R -> {ok, R}
                            end;
                        {error, Reason} -> {error, Reason}
                    end,
            gen_tcp:send(Sock, encode_frame(Secret, Reply)),
            gen_tcp:close(Sock);
        _ -> gen_tcp:close(Sock)
    end.

default_handler({cell_message, App, Class, Id, Msg}) ->
    case nestd_router:send(App, Class, Id, Msg) of
        {ok, State} -> State;
        Other -> Other
    end;
default_handler({ping, X}) -> {pong, X};
default_handler(Other) -> {error, {unknown_payload, Other}}.

%% forward({Host, Port}, Secret, Payload) -> {ok, Reply} | {error,_}
forward(Addr, Secret, Payload) -> forward(Addr, Secret, Payload, 5000).
forward({Host, Port}, Secret, Payload, Timeout) ->
    case gen_tcp:connect(Host, Port, [binary, {active, false},
                                       {packet, raw}], Timeout) of
        {error, Reason} -> {error, {connect_failed, Reason}};
        {ok, Sock} ->
            ok = gen_tcp:send(Sock, encode_frame(Secret, Payload)),
            Result = case recv_frame(Sock, Timeout) of
                         {ok, Frame} ->
                             case verify_frame(Secret, Frame) of
                                 {ok, {ok, Reply}} -> {ok, Reply};
                                 {ok, {error, Reason}} -> {error, Reason};
                                 {ok, Other} -> {ok, Other};
                                 E -> E
                             end;
                         E -> E
                     end,
            gen_tcp:close(Sock),
            Result
    end.

%% Cross-node routing: deliver a cell message to the peer that
%% owns it; the peer's default handler routes to its local cell.
forward_cell(Addr, Secret, App, Class, Id, Msg) ->
    forward(Addr, Secret, {cell_message, App, Class, Id, Msg}).
route(Addr, Secret, App, Class, Id, Msg) ->
    forward_cell(Addr, Secret, App, Class, Id, Msg).

encode_frame(Secret, Payload) ->
    Body = term_to_binary(Payload),
    Ts = erlang:system_time(second),
    Nonce = <<(integer_to_binary(erlang:unique_integer([positive])))/binary,
              "-", (integer_to_binary(erlang:system_time(microsecond)))/binary>>,
    Sig = nestd_auth:sign(Secret, <<"POST">>, <<"/peer">>, Body, Ts, Nonce),
    Frame = <<Ts:64/signed, (byte_size(Nonce)):16, Nonce/binary,
              Sig/binary, Body/binary>>,
    <<(byte_size(Frame)):32, Frame/binary>>.

%% Parse the raw header only; verify HMAC (30s window + nonce
%% replay inside nestd_auth:verify, nonce consumed only on a
%% valid signature) before decoding Body. Nonce is bounded and
%% Sig must be exactly the 64-byte hex HMAC.
verify_frame(Secret, <<Ts:64/signed, NonceLen:16, Rest/binary>>)
  when NonceLen >= 1, NonceLen =< 128,
       byte_size(Rest) >= NonceLen + 64 ->
    <<Nonce:NonceLen/binary, Sig:64/binary, Body/binary>> = Rest,
    Headers = #{<<"x-nestd-ts">> => integer_to_binary(Ts),
                <<"x-nestd-nonce">> => Nonce,
                <<"x-nestd-signature">> => Sig},
    case nestd_auth:verify(Secret, <<"POST">>, <<"/peer">>, Body,
                             Headers, erlang:system_time(second)) of
        ok -> decode_body(Body);
        E -> E
    end;
verify_frame(_Secret, _Frame) -> {error, bad_frame}.

decode_body(<<131, 80, _/binary>>) -> {error, bad_payload};
decode_body(Body) ->
    case (catch binary_to_term(Body, [safe])) of
        {'EXIT', _} -> {error, bad_payload};
        Payload -> {ok, Payload}
    end.

recv_frame(Sock) -> recv_frame(Sock, 5000).
recv_frame(Sock, Timeout) ->
    case gen_tcp:recv(Sock, 4, Timeout) of
        {ok, <<Len:32>>} when Len =< 16 * 1024 * 1024 ->
            case gen_tcp:recv(Sock, Len, Timeout) of
                {ok, Frame} -> {ok, Frame};
                E -> E
            end;
        {ok, _} -> {error, frame_too_large};
        E -> E
    end.
