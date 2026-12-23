%% Follower-ack proof for fleet writes: the leader appends an
%% entry to its store, replicates it to a follower, and only
%% acks the caller after the follower has written its own store
%% and acked back. No follower ack = no success reply (the entry
%% stays leader-only and unacked; its seq is consumed).
%% append_batch/2 is group commit: one replicate message, one
%% follower write pass, one ack for the whole batch.
%%
%% Transports: simulated peer process ({pid, Pid}) and a real
%% TCP peer server (gen_tcp, one base64 term per line). Both are
%% HMAC-SHA256 signed with nestd_auth:sign/6 over the payload;
%% the follower verifies signature + 30s timestamp window before
%% writing. Entries must be plain data (no pids/funs/refs):
%% the TCP path decodes with binary_to_term(..., [safe]).
%%
%% Store spec: {store, Prefix} = nestd_store keys under Prefix
%% (single-host / bucket layout), or {dir, Path} = term files
%% under Path (separate on-disk store per node).
-module(nestd_fleet_proof).
-behaviour(gen_server).
-export([start_leader/1, start_follower/1, start_tcp_follower/1,
         append/2, append_batch/2, read_log/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(WINDOW_SEC, 30).
%% Stored/network terms: compressed ETF rejected before any
%% decode (expands far beyond its wire/stored size).
-define(MAX_STORED_BYTES, 67108864).
-define(MAX_LINE_BYTES, 16777216).

%% Opts: #{id => "node1", store => {store,Prefix}|{dir,Path},
%%         secret => binary(), follower => {pid,Pid}|{tcp,Host,Port},
%%         ack_timeout_ms => 5000}
start_leader(Opts) -> gen_server:start_link(?MODULE, {leader, Opts}, []).
%% Opts: #{id, store, secret, delay_ms => 0} (delay simulates a
%% slow follower so ack ordering is observable in tests).
start_follower(Opts) -> gen_server:start_link(?MODULE, {follower, Opts}, []).
%% Opts as follower plus port => 0 (ephemeral). {ok, Pid, Port}.
start_tcp_follower(Opts) ->
    case gen_server:start_link(?MODULE, {tcp_follower, Opts}, []) of
        {ok, Pid} -> {ok, Pid, gen_server:call(Pid, port)};
        E -> E
    end.

append(Leader, Entry) ->
    case append_batch(Leader, [Entry]) of
        {ok, [Seq]} -> {ok, Seq};
        {error, _} = E -> E
    end.
append_batch(Leader, Entries) when is_list(Entries), Entries =/= [] ->
    gen_server:call(Leader, {append_batch, Entries}, 30000);
append_batch(_, _) -> {error, empty_batch}.

stop(Pid) -> gen_server:stop(Pid).

%% [{Seq, Entry}] in seq order, from either store spec.
read_log(Store) ->
    Recs = read_recs(Store),
    [{maps:get(seq, R), maps:get(entry, R)} ||
     R <- lists:sort(fun(A, B) ->
                         maps:get(seq, A) =< maps:get(seq, B) end, Recs)].

init({leader, Opts}) ->
    Store = maps:get(store, Opts),
    Next = case read_log(Store) of
               [] -> 1;
               Log -> element(1, lists:last(Log)) + 1
           end,
    {ok, #{role => leader, store => Store, next => Next,
           secret => maps:get(secret, Opts, <<>>),
           follower => maps:get(follower, Opts, none),
           ack_timeout_ms => maps:get(ack_timeout_ms, Opts, 5000)}};
init({follower, Opts}) ->
    {ok, follower_state(Opts)};
init({tcp_follower, Opts}) ->
    Port = maps:get(port, Opts, 0),
    {ok, Listen} = gen_tcp:listen(Port, [binary, {active, false},
                                         {packet, line},
                                         {reuseaddr, true}]),
    {ok, ActualPort} = inet:port(Listen),
    Self = self(),
    spawn_link(fun() -> accept_loop(Listen, Self) end),
    {ok, (follower_state(Opts))#{listen => Listen, port => ActualPort}}.

follower_state(Opts) ->
    #{role => follower, store => maps:get(store, Opts),
      secret => maps:get(secret, Opts, <<>>),
      delay_ms => maps:get(delay_ms, Opts, 0)}.

handle_call({append_batch, Entries}, _From, S = #{role := leader}) ->
    Next = maps:get(next, S),
    Seqs = lists:seq(Next, Next + length(Entries) - 1),
    Recs = [#{seq => Seq, entry => E,
              at_ms => erlang:system_time(millisecond)}
            || {Seq, E} <- lists:zip(Seqs, Entries)],
    %% 1. Leader store first.
    [write_rec(maps:get(store, S), R) || R <- Recs],
    %% 2. Replicate; reply only after follower ack.
    Msg = signed(maps:get(secret, S), Recs),
    Result = replicate(maps:get(follower, S), Msg,
                       maps:get(ack_timeout_ms, S)),
    S2 = S#{next := Next + length(Entries)},
    case Result of
        {ok, Seqs} -> {reply, {ok, Seqs}, S2};
        {error, Reason} ->
            {reply, {error, {follower_ack_failed, Reason}}, S2}
    end;
handle_call({replicate, Msg}, _From, S = #{role := follower}) ->
    {reply, apply_replicate(S, Msg), S};
handle_call(port, _From, S) -> {reply, maps:get(port, S), S};
handle_call(_, _From, S) -> {reply, {error, unknown_call}, S}.

handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

%% --- replication transports -------------------------------------
replicate(none, _Msg, _Timeout) -> {error, no_follower};
replicate({pid, Pid}, Msg, Timeout) ->
    try gen_server:call(Pid, {replicate, Msg}, Timeout) of
        {ok, Seqs} -> {ok, Seqs};
        {error, _} = E -> E
    catch exit:Reason -> {error, {follower_unreachable, Reason}}
    end;
replicate({tcp, Host, Port}, Msg, Timeout) ->
    case gen_tcp:connect(Host, Port,
                         [binary, {active, false}, {packet, line}],
                         Timeout) of
        {error, Reason} -> {error, {follower_unreachable, Reason}};
        {ok, Sock} ->
            Line = [base64:encode(term_to_binary(Msg)), "\n"],
            Result = case gen_tcp:send(Sock, Line) of
                ok ->
                    case gen_tcp:recv(Sock, 0, Timeout) of
                        {ok, Resp} -> decode_ack(Resp);
                        {error, R} -> {error, {ack_recv_failed, R}}
                    end;
                {error, R} -> {error, {send_failed, R}}
            end,
            gen_tcp:close(Sock),
            Result
    end.

decode_ack(Line) ->
    case decode_line(Line) of
        {ok, {ack, Seqs}} -> {ok, Seqs};
        {ok, {error, Reason}} -> {error, Reason};
        _ -> {error, bad_ack}
    end.

%% Base64 line -> term, refusing oversized lines and
%% compressed ETF before binary_to_term. The replicate path
%% authenticates only after decode, so this is the bound that
%% keeps a pre-auth frame from expanding in memory.
decode_line(Line) when byte_size(Line) > ?MAX_LINE_BYTES ->
    {error, line_too_large};
decode_line(Line) ->
    try base64:decode(string:trim(Line)) of
        <<131, 80, _/binary>> -> {error, compressed_term};
        Bin when byte_size(Bin) > ?MAX_LINE_BYTES ->
            {error, line_too_large};
        Bin ->
            try {ok, binary_to_term(Bin, [safe])}
            catch _:_ -> {error, bad_term}
            end
    catch _:_ -> {error, bad_term}
    end.

accept_loop(Listen, Owner) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            spawn(fun() -> conn_loop(Sock, Owner) end),
            accept_loop(Listen, Owner);
        {error, _} -> ok
    end.

conn_loop(Sock, Owner) ->
    case gen_tcp:recv(Sock, 0, 60000) of
        {ok, Line} ->
            Reply = case decode_msg(Line) of
                        {ok, Msg} ->
                            case gen_server:call(Owner, {replicate, Msg},
                                                 30000) of
                                {ok, Seqs} -> {ack, Seqs};
                                {error, R} -> {error, R}
                            end;
                        {error, R} -> {error, R}
                    end,
            gen_tcp:send(Sock, [base64:encode(term_to_binary(Reply)), "\n"]),
            conn_loop(Sock, Owner);
        {error, _} -> gen_tcp:close(Sock)
    end.

decode_msg(Line) ->
    case decode_line(Line) of
        {ok, Msg} -> {ok, Msg};
        {error, _} -> {error, bad_message}
    end.

%% --- signing / follower apply -----------------------------------
signed(Secret, Recs) ->
    Ts = erlang:system_time(second),
    Nonce = base64:encode(crypto:strong_rand_bytes(12)),
    Body = term_to_binary(Recs),
    Sig = nestd_auth:sign(Secret, <<"POST">>, <<"/fleet/replicate">>,
                            Body, Ts, Nonce),
    {replicate, Recs, Ts, Nonce, Sig}.

apply_replicate(S, {replicate, Recs, Ts, Nonce, Sig}) ->
    Secret = maps:get(secret, S),
    Expected = nestd_auth:sign(Secret, <<"POST">>,
                                 <<"/fleet/replicate">>,
                                 term_to_binary(Recs), Ts, Nonce),
    Now = erlang:system_time(second),
    if abs(Now - Ts) > ?WINDOW_SEC -> {error, stale_timestamp};
       Expected =/= Sig -> {error, bad_signature};
       true ->
           case maps:get(delay_ms, S, 0) of
               0 -> ok;
               D -> timer:sleep(D)
           end,
           [write_rec(maps:get(store, S), R) || R <- Recs],
           {ok, [maps:get(seq, R) || R <- Recs]}
    end;
apply_replicate(_, _) -> {error, bad_message}.

%% --- store specs -------------------------------------------------
pad(Seq) -> lists:flatten(io_lib:format("~12..0B", [Seq])).

write_rec({store, Prefix}, Rec) ->
    {ok, _} = nestd_store:put(Prefix ++ "/log/" ++ pad(maps:get(seq, Rec)),
                                Rec),
    ok;
write_rec({dir, Path}, Rec) ->
    File = filename:join([Path, "log", pad(maps:get(seq, Rec))]),
    ok = filelib:ensure_dir(File),
    Tmp = File ++ ".tmp." ++
          integer_to_list(erlang:unique_integer([positive])),
    ok = file:write_file(Tmp, term_to_binary({1, Rec})),
    ok = file:rename(Tmp, File).

read_recs({store, Prefix}) ->
    Keys = nestd_store:list(Prefix ++ "/log"),
    [Rec || K <- Keys,
            {ok, _V, Rec} <- [nestd_store:get(K)], is_map(Rec)];
read_recs({dir, Path}) ->
    Files = filelib:wildcard(filename:join([Path, "log", "*"])),
    [Rec || F <- Files, filelib:is_regular(F),
            {ok, Bin} <- [file:read_file(F)],
            {_V, Rec} <- [decode_stored(Bin)], is_map(Rec)].

decode_stored(Bin) when byte_size(Bin) > ?MAX_STORED_BYTES ->
    error;
decode_stored(<<131, 80, _/binary>>) -> error;
decode_stored(Bin) ->
    try binary_to_term(Bin, [safe])
    catch _:_ -> error
    end.
