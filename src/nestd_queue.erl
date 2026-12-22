%% Durable queue: push/pull/ack/nack with retry + dead-letter.
%% Every pull mints a random delivery token; ack/nack must
%% present the matching token (ack/3, nack/3, ack_batch/2 with
%% [{Id, Token}]). A token from an earlier delivery (stale,
%% after nack/expiry-redelivery) or another item/queue
%% (foreign) is rejected {error, invalid_delivery_token} and
%% changes nothing. Legacy ack/2, nack/2 and id-only
%% ack_batch/2 return {error, delivery_token_required}.
%% Ack with the last token still wins after visibility expiry
%% or restart recovery (item back in ready) until redelivery
%% rotates the token; nack spends its token.
%% Batch pull/push/ack and visibility timeout: an item pulled
%% with a visibility deadline returns to the queue (or DLQ once
%% attempts are exhausted) if not acked/nacked in time. Reaping
%% is lazy, on the next operation on that queue.
%%
%% Persistence (v0.4 optimisation): append-only event log at
%% <store_dir>/queues.log instead of rewriting the whole queue
%% state through nestd_store on every operation. Each mutation
%% is one framed record <<Len:32, Crc32:32, term_to_binary(Event)>>
%% written with a single file:write/2 BEFORE the reply, so an
%% acked operation survives a process/VM crash. That is the same
%% durability level as the old tmp-write+rename store put: neither
%% fsyncs, so neither survives OS/power loss. For power-loss
%% durability set application env {nestd, queue_sync, true}
%% (file:sync/1 before every reply, slower) or call sync/0 to
%% fsync everything written so far. A torn tail frame (crash
%% mid-write) is detected by length/CRC on replay and truncated;
%% only that un-acked operation is lost.
%%
%% Restart recovery: replaying the log ends with a {recover}
%% event; all inflight (pulled, unacked) items become visible
%% again immediately (or DLQ if attempts exhausted) instead of
%% waiting out their visibility deadline. At-least-once: a
%% consumer that was mid-processing at restart may see a
%% duplicate. Attempts were already counted at pull time.
%%
%% Legacy migration: if queues.log does not exist but the old
%% nestd_store key "queues/state" does, it is loaded and
%% written as the log's first snapshot frame. The log is
%% compacted to a single snapshot frame when it passes 16 MiB.
%% If store_dir changes while running, the log is reopened in
%% the new directory seeded with a snapshot of current state
%% (matching the old save-follows-env behaviour).
-module(nestd_queue).
-behaviour(gen_server).
-export([start_link/0, push/2, push_batch/2, pull/1, pull/2,
         pull_batch/2, pull_batch/3, ack/2, ack/3, ack_batch/2,
         nack/2, nack/3, dlq/1, depth/1, sync/0]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2,
         terminate/2]).

-define(MAX_ATTEMPTS, 3).
-define(DEFAULT_VISIBILITY_MS, 30000).
-define(COMPACT_BYTES, 16777216).

start_link() -> gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).
push(Q, Body) -> gen_server:call(?MODULE, {push, Q, Body}).
%% push_batch(Q, [Body]) -> {ok, [Id]}: one log write for all.
push_batch(Q, Bodies) -> gen_server:call(?MODULE, {push_batch, Q, Bodies}).
pull(Q) -> pull(Q, ?DEFAULT_VISIBILITY_MS).
pull(_Q, VisibilityMs)
  when VisibilityMs =/= infinity,
       (not is_integer(VisibilityMs) orelse VisibilityMs < 0) ->
    {error, {invalid_visibility_ms, VisibilityMs}};
pull(Q, VisibilityMs) -> gen_server:call(?MODULE, {pull, Q, VisibilityMs}).
pull_batch(Q, N) -> pull_batch(Q, N, ?DEFAULT_VISIBILITY_MS).
pull_batch(_Q, N, _VisibilityMs) when not is_integer(N); N =< 0 ->
    {error, {invalid_pull_batch_n, N}};
pull_batch(_Q, _N, VisibilityMs)
  when VisibilityMs =/= infinity,
       (not is_integer(VisibilityMs) orelse VisibilityMs < 0) ->
    {error, {invalid_visibility_ms, VisibilityMs}};
pull_batch(Q, N, VisibilityMs) ->
    gen_server:call(?MODULE, {pull_batch, Q, N, VisibilityMs}).
%% Legacy tokenless forms: typed error, never a silent ack.
ack(_Q, _Id) -> {error, delivery_token_required}.
ack(Q, Id, Token) -> gen_server:call(?MODULE, {ack, Q, Id, Token}).
%% ack_batch(Q, [{Id, Token}]) -> ok: one log write for all,
%% all-or-nothing token validation before any ack lands.
ack_batch(Q, Items) -> gen_server:call(?MODULE, {ack_batch, Q, Items}).
nack(_Q, _Id) -> {error, delivery_token_required}.
nack(Q, Id, Token) -> gen_server:call(?MODULE, {nack, Q, Id, Token}).
dlq(Q) -> gen_server:call(?MODULE, {dlq, Q}).
depth(Q) -> gen_server:call(?MODULE, {depth, Q}).
%% sync() -> ok: fsync the log (power-loss durability barrier
%% for everything acked so far).
sync() -> gen_server:call(?MODULE, sync).

%% Queue state QS: #{ready => {Front, BackRev}, ready_n,
%%   inflight => #{Id => {Body, Att, Deadline, Token}}, dlq_rev,
%%   dlq_n, next, min_dl}. Server state: #{queues, fd, dir, bytes}.
init([]) ->
    Dir = nestd_store:dir(),
    case acquire_file_lock(Dir) of
        ok -> init_locked(Dir);
        {error, {queue_locked, Pid}} ->
            %% Second opener refused for queue ops, but the rest
            %% of the app still boots (standalone CLI sharing a
            %% daemon's store): ops return typed queue_locked.
            {ok, #{queues => #{}, fd => none, dir => Dir,
                   bytes => 0, locked => Pid}};
        {error, _} = E -> {stop, E}
    end.
%% Second opener (another VM/process on same store) is refused:
%% queues.lock holds the owner OS pid; a dead owner's lock is
%% stolen, a live owner's is not.
acquire_file_lock(Dir) ->
    Lock = filename:join(Dir, "queues.lock"),
    ok = filelib:ensure_dir(Lock),
    case file:open(Lock, [write, exclusive, raw]) of
        {ok, Fd} ->
            ok = file:write(Fd, os:getpid()),
            ok = file:sync(Fd), ok = file:close(Fd), ok;
        {error, eexist} ->
            case file:read_file(Lock) of
                {ok, Bin} ->
                    Pid = string:trim(binary_to_list(Bin)),
                    case Pid =/= os:getpid() andalso
                         filelib:is_dir("/proc/" ++ Pid) of
                        true -> {error, {queue_locked, Pid}};
                        false ->
                            file:delete(Lock),
                            acquire_file_lock(Dir)
                    end;
                _ -> {error, queue_locked}
            end
    end.
release_file_lock(Dir) ->
    Lock = filename:join(Dir, "queues.lock"),
    case file:read_file(Lock) of
        {ok, Bin} ->
            case string:trim(binary_to_list(Bin)) =:= os:getpid() of
                true -> file:delete(Lock), ok;
                false -> ok
            end;
        _ -> ok
    end.
init_locked(Dir) ->
    Path = log_path(Dir),
    ok = filelib:ensure_dir(Path),
    {Queues0, Fd, Bytes} =
        case file:read_file(Path) of
            {ok, Bin} ->
                {Events, Good} = parse_frames(Bin),
                {ok, F} = file:open(Path, [read, write, raw, binary]),
                {ok, Good} = file:position(F, Good),
                ok = file:truncate(F),
                {replay(Events), F, Good};
            {error, enoent} ->
                {ok, F} = file:open(Path, [read, write, raw, binary]),
                case nestd_store:get("queues/state") of
                    {ok, _V, Legacy} ->
                        Qs = from_legacy(Legacy),
                        B = append_frame(F, {snapshot, Legacy}),
                        {Qs, F, B};
                    not_found -> {#{}, F, 0}
                end
        end,
    %% Restart recovery, logged so later replays reproduce it.
    Queues = maps:map(fun(_Q, QS) -> reap_all_inflight(QS) end, Queues0),
    Bytes2 = case Queues =:= Queues0 of
                 true -> Bytes;
                 false -> Bytes + append_frame(Fd, {recover})
             end,
    {ok, #{queues => Queues, fd => Fd, dir => Dir, bytes => Bytes2}}.

log_path(Dir) -> filename:join(Dir, "queues.log").

terminate(_Reason, #{locked := _}) -> ok;
terminate(_Reason, S = #{fd := Fd}) ->
    file:close(Fd), release_file_lock(maps:get(dir, S, nestd_store:dir())), ok;
terminate(_Reason, _S) -> ok.

handle_call(_Req, _From, S = #{locked := Pid}) ->
    {reply, {error, {queue_locked, Pid}}, S};
handle_call(sync, _From, S = #{fd := Fd}) ->
    ok = file:sync(Fd), {reply, ok, S};
handle_call({dlq, Q}, _From, S) ->
    {QS, S2} = reaped(Q, S),
    {reply, lists:reverse(maps:get(dlq_rev, QS)), S2};
handle_call({depth, Q}, _From, S) ->
    {QS, S2} = reaped(Q, S),
    {reply, #{ready => maps:get(ready_n, QS),
              inflight => maps:size(maps:get(inflight, QS)),
              dlq => maps:get(dlq_n, QS)}, S2};
handle_call({push, Q, Body}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    Id = maps:get(next, QS),
    S2 = commit({push, Q, Id, Body}, S),
    {reply, {ok, Id}, S2};
handle_call({push_batch, Q, Bodies}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    Next = maps:get(next, QS),
    Items = lists:zip(lists:seq(Next, Next + length(Bodies) - 1), Bodies),
    case Items of
        [] -> {reply, {ok, []}, S};
        _ ->
            S2 = commit({push_batch, Q, Items}, S),
            {reply, {ok, [Id || {Id, _} <- Items]}, S2}
    end;
handle_call({pull, Q, VisibilityMs}, _From, S0) ->
    case pull_n(Q, 1, VisibilityMs, S0) of
        {[], S} -> {reply, empty, S};
        {[{Id, Body, Token}], S} -> {reply, {ok, Id, Body, Token}, S}
    end;
handle_call({pull_batch, Q, N, VisibilityMs}, _From, S0) ->
    {Batch, S} = pull_n(Q, N, VisibilityMs, S0),
    {reply, {ok, Batch}, S};
handle_call({ack, Q, Id, Token}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    case check_token(QS, Id, Token) of
        ok -> {reply, ok, commit({ack, Q, Id}, S)};
        {error, _} = E -> {reply, E, S}
    end;
handle_call({ack_batch, Q, Items}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    case validate_batch(QS, Items) of
        ok when Items =:= [] -> {reply, ok, S};
        ok -> Ids = [Id || {Id, _Token} <- Items],
              {reply, ok, commit({ack_batch, Q, Ids}, S)};
        {error, _} = E -> {reply, E, S}
    end;
handle_call({nack, Q, Id, Token}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    %% After a restart, recover already requeued inflight items,
    %% so a nack for a ready item with its last (unspent) token
    %% is a satisfied no-op (CLI pull/nack separate processes);
    %% the event spends the token so it cannot ack afterwards.
    case check_token(QS, Id, Token) of
        ok -> {reply, ok, commit({nack, Q, Id}, S)};
        {error, _} = E -> {reply, E, S}
    end.

%% check_token: ok only for the item's current delivery token
%% (inflight, or last token while ready after expiry/recover).
%% Unknown id and bad token stay distinct typed errors.
check_token(QS, Id, Token) ->
    case current_token(QS, Id) of
        unknown -> {error, unknown};
        {ok, Current} ->
            case is_binary(Token) andalso Current =/= none andalso
                 byte_size(Token) =:= byte_size(Current) andalso
                 crypto:hash_equals(Token, Current) of
                true -> ok;
                false -> {error, invalid_delivery_token}
            end
    end.
current_token(QS, Id) ->
    case maps:get(Id, maps:get(inflight, QS), none) of
        {_Body, _Att, _Dl, Token} -> {ok, Token};
        none ->
            {Front, Back} = maps:get(ready, QS),
            case [T || {IId, _B, _A, T} <- Front ++ Back, IId =:= Id] of
                [{valid, Token}] -> {ok, Token};
                [_SpentOrNone] -> {ok, none};
                [] -> unknown
            end
    end.
validate_batch(_QS, []) -> ok;
validate_batch(QS, Items) when is_list(Items) ->
    case [I || I <- Items,
               not (is_tuple(I) andalso tuple_size(I) =:= 2)] of
        [_ | _] -> {error, delivery_token_required};
        [] ->
            Unknown = [Id || {Id, _T} <- Items,
                             current_token(QS, Id) =:= unknown],
            Bad = [Id || {Id, T} <- Items,
                         check_token(QS, Id, T) =:=
                             {error, invalid_delivery_token}],
            case {Unknown, Bad} of
                {[], []} -> ok;
                {[_ | _], _} -> {error, {unknown, Unknown}};
                {_, _} -> {error, {invalid_delivery_token, Bad}}
            end
    end;
validate_batch(_QS, _Items) -> {error, delivery_token_required}.

handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

new_token() ->
    << <<(hex_c(H)), (hex_c(L))>> ||
        <<H:4, L:4>> <= crypto:strong_rand_bytes(16) >>.
hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.

pull_n(Q, N, VisibilityMs, S0) ->
    {QS, S} = reaped(Q, S0),
    {Taken, _QS2} = take_ready(QS, N),
    case Taken of
        [] -> {[], S};
        _ ->
            Now = erlang:monotonic_time(millisecond),
            Deadline = case VisibilityMs of
                           infinity -> infinity;
                           Ms -> Now + Ms
                       end,
            Deliveries = [{Id, new_token()} ||
                              {Id, _Body, _Att, _Old} <- Taken],
            S2 = commit({pull, Q, Deliveries, Deadline, Now}, S),
            Tokens = maps:from_list(Deliveries),
            {[{Id, Body, maps:get(Id, Tokens)} ||
                 {Id, Body, _Att, _Old} <- Taken], S2}
    end.

%% Append event to log (fsync if queue_sync), then apply it.
%% Log-first: a crash after the write replays the operation;
%% the caller may not have seen the reply (at-least-once).
commit(Event, S0) ->
    S = ensure_dir(S0),
    Bytes = maps:get(bytes, S) + append_frame(maps:get(fd, S), Event),
    %% fsync before reply by default (queue_sync=false opts out).
    case application:get_env(nestd, queue_sync, true) of
        false -> ok;
        _ -> ok = file:sync(maps:get(fd, S))
    end,
    S2 = S#{queues := apply_event(Event, maps:get(queues, S)),
            bytes := Bytes},
    case Bytes > ?COMPACT_BYTES of
        true -> compact(S2);
        false -> S2
    end.

ensure_dir(S = #{dir := Dir}) ->
    case nestd_store:dir() of
        Dir -> S;
        NewDir ->
            file:close(maps:get(fd, S)),
            Path = log_path(NewDir),
            ok = filelib:ensure_dir(Path),
            {ok, Fd} = file:open(Path, [read, write, raw, binary]),
            {ok, Size} = file:position(Fd, eof),
            %% Seed a self-contained snapshot if log is empty;
            %% if a log already exists there, appending a
            %% snapshot frame still wins on replay (last
            %% snapshot resets state), so always write one.
            B = append_frame(Fd, {snapshot, to_legacy(maps:get(queues, S))}),
            S#{fd := Fd, dir := NewDir, bytes := Size + B}
    end.

compact(S = #{dir := Dir}) ->
    Path = log_path(Dir),
    Tmp = Path ++ ".tmp." ++
          integer_to_list(erlang:unique_integer([positive])),
    {ok, TF} = file:open(Tmp, [write, raw, binary]),
    B = append_frame(TF, {snapshot, to_legacy(maps:get(queues, S))}),
    ok = file:sync(TF), ok = file:close(TF),
    file:close(maps:get(fd, S)),
    ok = file:rename(Tmp, Path),
    {ok, Fd} = file:open(Path, [read, write, raw, binary]),
    {ok, B} = file:position(Fd, eof),
    S#{fd := Fd, bytes := B}.

append_frame(Fd, Event) ->
    Bin = term_to_binary(Event),
    Frame = <<(byte_size(Bin)):32, (erlang:crc32(Bin)):32, Bin/binary>>,
    ok = file:write(Fd, Frame),
    byte_size(Frame).

parse_frames(Bin) -> parse_frames(Bin, 0, []).
parse_frames(<<Len:32, Crc:32, Rest/binary>>, Off, Acc)
  when byte_size(Rest) >= Len ->
    <<Bin:Len/binary, Tail/binary>> = Rest,
    case erlang:crc32(Bin) =:= Crc of
        true ->
            case (catch binary_to_term(Bin, [safe])) of
                {'EXIT', _} -> {lists:reverse(Acc), Off};
                Event ->
                    case valid_event(Event) of
                        true ->
                            parse_frames(Tail, Off + 8 + Len,
                                         [Event | Acc]);
                        %% Valid CRC, unknown/wrong-typed
                        %% event: corrupt tail, truncate here
                        %% like a torn frame. Replaying it
                        %% crashed init and boot-looped the
                        %% app (SEP-A run_queue).
                        false -> {lists:reverse(Acc), Off}
                    end
            end;
        false -> {lists:reverse(Acc), Off}
    end;
parse_frames(_Tail, Off, Acc) -> {lists:reverse(Acc), Off}.

replay(Events) ->
    lists:foldl(fun apply_event/2, #{}, Events).

%% Replayable event shapes (see commit/2 callers). Anything
%% else in the log is corruption, not an instruction.
valid_q(Q) -> is_list(Q) orelse is_binary(Q) orelse is_atom(Q).
valid_id(Id) -> is_integer(Id) andalso Id > 0.
valid_event({snapshot, Legacy}) -> valid_snapshot(Legacy);
valid_event({recover}) -> true;
valid_event({push, Q, Id, _Body}) ->
    valid_q(Q) andalso valid_id(Id);
valid_event({push_batch, Q, Items}) when is_list(Items) ->
    valid_q(Q) andalso
    lists:all(fun({Id, _Body}) -> valid_id(Id);
                 (_) -> false
              end, Items);
valid_event({pull, Q, Deliveries, Deadline, Now})
  when is_list(Deliveries), is_integer(Now) ->
    valid_q(Q) andalso
    (Deadline =:= infinity orelse is_integer(Deadline)) andalso
    lists:all(fun({Id, Token}) ->
                      valid_id(Id) andalso
                      (is_binary(Token) orelse Token =:= none);
                 (Id) when is_integer(Id) -> valid_id(Id);
                 (_) -> false
              end, Deliveries);
valid_event({ack, Q, Id}) -> valid_q(Q) andalso valid_id(Id);
valid_event({ack_batch, Q, Ids}) when is_list(Ids) ->
    valid_q(Q) andalso lists:all(fun valid_id/1, Ids);
valid_event({nack, Q, Id}) -> valid_q(Q) andalso valid_id(Id);
valid_event(_) -> false.

valid_snapshot(Legacy) when is_map(Legacy) ->
    lists:all(
      fun({Q, S}) when is_map(S) ->
              Items = maps:get(items, S, []),
              Inflight = maps:get(inflight, S, #{}),
              Dlq = maps:get(dlq, S, []),
              Next = maps:get(next, S, 1),
              valid_q(Q) andalso is_list(Items) andalso
              is_map(Inflight) andalso is_list(Dlq) andalso
              is_integer(Next) andalso
              lists:all(fun({Id, _B, Att}) ->
                                valid_id(Id) andalso
                                is_integer(Att) andalso Att >= 0;
                           ({Id, _B, Att, _Tok}) ->
                                valid_id(Id) andalso
                                is_integer(Att) andalso Att >= 0;
                           (_) -> false
                        end, Items) andalso
              lists:all(fun({Id, V}) ->
                                valid_id(Id) andalso
                                valid_inflight(V)
                        end, maps:to_list(Inflight)) andalso
              lists:all(fun({Id, _B}) -> valid_id(Id);
                           (_) -> false
                        end, Dlq);
         (_) -> false
      end, maps:to_list(Legacy));
valid_snapshot(_) -> false.

valid_inflight({_B, Att}) ->
    is_integer(Att) andalso Att >= 0;
valid_inflight({_B, Att, Dl}) ->
    is_integer(Att) andalso Att >= 0 andalso
    (Dl =:= infinity orelse is_integer(Dl));
valid_inflight({_B, Att, Dl, Token}) ->
    is_integer(Att) andalso Att >= 0 andalso
    (Dl =:= infinity orelse is_integer(Dl)) andalso
    (is_binary(Token) orelse Token =:= none);
valid_inflight(_) -> false.

apply_event({snapshot, Legacy}, _Queues) -> from_legacy(Legacy);
apply_event({recover}, Queues) ->
    maps:map(fun(_Q, QS) -> reap_all_inflight(QS) end, Queues);
apply_event({push, Q, Id, Body}, Queues) ->
    update_q(Q, fun(QS) -> enqueue(QS, Id, Body, 0) end, Queues);
apply_event({push_batch, Q, Items}, Queues) ->
    update_q(Q, fun(QS) ->
        lists:foldl(fun({Id, Body}, A) -> enqueue(A, Id, Body, 0) end,
                    QS, Items)
    end, Queues);
apply_event({pull, Q, Deliveries, Deadline, Now}, Queues) ->
    %% New log: [{Id, Token}]. Legacy log: [Id] (token none;
    %% restart recovery requeues it before any ack can land).
    Pairs = [{Id, Token} || {Id, Token} <- Deliveries] ++
            [{Id, none} || Id <- Deliveries, is_integer(Id)],
    Tokens = maps:from_list(Pairs),
    update_q(Q, fun(QS0) ->
        %% Reproduce the live reap that preceded this pull.
        QS = reap(QS0, Now),
        {Taken, QS2} = take_ready(QS, length(Pairs)),
        Inflight = lists:foldl(
            fun({Id, Body, Att, _Old}, Acc) ->
                Acc#{Id => {Body, Att + 1, Deadline,
                             maps:get(Id, Tokens, none)}}
            end, maps:get(inflight, QS2), Taken),
        QS2#{inflight := Inflight,
             min_dl := min_dl(maps:get(min_dl, QS2), Deadline)}
    end, Queues);
%% Ack deletes wherever the item sits: restart recover may have
%% moved an inflight item back to ready before the ack arrives
%% (CLI pull/ack are separate processes), and the ack must still
%% win or the item is redelivered after being acked.
apply_event({ack, Q, Id}, Queues) ->
    update_q(Q, fun(QS) -> ack_one(QS, Id) end, Queues);
apply_event({ack_batch, Q, Ids}, Queues) ->
    update_q(Q, fun(QS) ->
        lists:foldl(fun(Id, A) -> ack_one(A, Id) end, QS, Ids)
    end, Queues);
apply_event({nack, Q, Id}, Queues) ->
    update_q(Q, fun(QS) ->
        case maps:take(Id, maps:get(inflight, QS)) of
            error -> spend_token(QS, Id);
            {{Body, Att, _Dl, _Token}, Inflight2} ->
                requeue(QS#{inflight := Inflight2}, Id, Body, Att,
                        spent)
        end
    end, Queues).

%% Nack of a ready (recovered/expired) item: keep it ready,
%% spend its token so neither ack nor nack can reuse it.
spend_token(QS, Id) ->
    {Front, Back} = maps:get(ready, QS),
    Spend = fun({IId, B, A, _T}) when IId =:= Id -> {IId, B, A, spent};
               (I) -> I end,
    QS#{ready := {[Spend(I) || I <- Front],
                  [Spend(I) || I <- Back]}}.

ack_one(QS, Id) ->
    {Front, Back} = maps:get(ready, QS),
    Front2 = [I || I = {IId, _B, _A, _T} <- Front, IId =/= Id],
    Back2 = [I || I = {IId, _B, _A, _T} <- Back, IId =/= Id],
    Removed = (length(Front) - length(Front2)) +
              (length(Back) - length(Back2)),
    QS#{inflight := maps:remove(Id, maps:get(inflight, QS)),
        ready := {Front2, Back2},
        ready_n := maps:get(ready_n, QS) - Removed}.


update_q(Q, Fun, Queues) ->
    Queues#{Q => Fun(maps:get(Q, Queues, new_qs()))}.

new_qs() -> #{ready => {[], []}, ready_n => 0, inflight => #{},
              dlq_rev => [], dlq_n => 0, next => 1, min_dl => none}.

enqueue(QS, Id, Body, Att) ->
    {Front, Back} = maps:get(ready, QS),
    QS#{ready := {Front, [{Id, Body, Att, none} | Back]},
        ready_n := maps:get(ready_n, QS) + 1,
        next := max(maps:get(next, QS), Id + 1)}.

take_ready(QS, N) ->
    {Front, Back} = maps:get(ready, QS),
    {Taken, Ready} = take_n(N, Front, Back, []),
    {Taken, QS#{ready := Ready,
                ready_n := maps:get(ready_n, QS) - length(Taken)}}.

take_n(0, Front, Back, Acc) -> {lists:reverse(Acc), {Front, Back}};
take_n(N, [H | T], Back, Acc) -> take_n(N - 1, T, Back, [H | Acc]);
take_n(_N, [], [], Acc) -> {lists:reverse(Acc), {[], []}};
take_n(N, [], Back, Acc) -> take_n(N, lists:reverse(Back), [], Acc).

%% requeue/5 token state in ready: {valid, Token} after expiry
%% or restart recovery (last holder may still ack), spent
%% after nack, none for a never-delivered/legacy item.
requeue(QS, Id, Body, Att, _TokState) when Att >= ?MAX_ATTEMPTS ->
    QS#{dlq_rev := [{Id, Body} | maps:get(dlq_rev, QS)],
        dlq_n := maps:get(dlq_n, QS) + 1};
requeue(QS, Id, Body, Att, TokState) ->
    {Front, Back} = maps:get(ready, QS),
    QS#{ready := {Front, [{Id, Body, Att, TokState} | Back]},
        ready_n := maps:get(ready_n, QS) + 1}.

%% Reap expired inflight of one queue. In-memory only: after a
%% crash, replay + {recover} re-derives the same visible state
%% (attempts were counted, and logged, at pull time).
reaped(Q, S) ->
    Queues = maps:get(queues, S),
    QS0 = maps:get(Q, Queues, new_qs()),
    QS = reap(QS0, erlang:monotonic_time(millisecond)),
    {QS, S#{queues := Queues#{Q => QS}}}.

reap(QS, Now) ->
    case maps:get(min_dl, QS) of
        none -> QS;
        infinity -> QS;
        Min when Min > Now -> QS;
        _ ->
            {Expired, Kept} = lists:partition(
                fun({_Id, {_B, _A, Dl, _T}}) ->
                    is_integer(Dl) andalso Dl =< Now
                end, maps:to_list(maps:get(inflight, QS))),
            QS1 = QS#{inflight := maps:from_list(Kept),
                      min_dl := min_deadline(Kept)},
            lists:foldl(
                fun({Id, {Body, Att, _Dl, Token}}, Acc) ->
                    requeue(Acc, Id, Body, Att, {valid, Token})
                end, QS1, lists:sort(Expired))
    end.

reap_all_inflight(QS) ->
    Inflight = maps:get(inflight, QS),
    QS1 = QS#{inflight := #{}, min_dl := none},
    lists:foldl(
        fun({Id, {Body, Att, _Dl, Token}}, Acc) ->
            requeue(Acc, Id, Body, Att, {valid, Token})
        end, QS1, lists:sort(maps:to_list(Inflight))).

min_dl(none, Dl) -> Dl;
min_dl(Min, infinity) -> Min;
min_dl(infinity, Dl) -> Dl;
min_dl(Min, Dl) -> min(Min, Dl).

min_deadline([]) -> none;
min_deadline(Kept) ->
    lists:foldl(fun({_Id, {_B, _A, Dl, _T}}, Acc) -> min_dl(Acc, Dl) end,
                none, Kept).

%% Snapshot shape: #{Q => #{items, inflight, dlq, next}}.
%% Current items {Id, Body, Att, TokState}, inflight
%% {Body, Att, Deadline, Token}; legacy items {Id, Body, Att}
%% and inflight {Body, Att} | {Body, Att, Deadline} load with
%% token none (recovery requeues before any ack can land).
from_legacy(Legacy) ->
    maps:map(fun(_Q, S) ->
        Items = [case I of
                     {Id, Body, Att} -> {Id, Body, Att, none};
                     {_, _, _, _} -> I
                 end || I <- maps:get(items, S, [])],
        Dlq = maps:get(dlq, S, []),
        Inflight = maps:map(
            fun(_Id, {Body, Att}) -> {Body, Att, infinity, none};
               (_Id, {Body, Att, Dl}) -> {Body, Att, Dl, none};
               (_Id, {Body, Att, Dl, Token}) -> {Body, Att, Dl, Token}
            end, maps:get(inflight, S, #{})),
        #{ready => {Items, []}, ready_n => length(Items),
          inflight => Inflight,
          dlq_rev => lists:reverse(Dlq), dlq_n => length(Dlq),
          next => maps:get(next, S, 1),
          min_dl => min_deadline(maps:to_list(Inflight))}
    end, Legacy).

to_legacy(Queues) ->
    maps:map(fun(_Q, QS) ->
        {Front, Back} = maps:get(ready, QS),
        #{items => Front ++ lists:reverse(Back),
          inflight => maps:get(inflight, QS),
          dlq => lists:reverse(maps:get(dlq_rev, QS)),
          next => maps:get(next, QS)}
    end, Queues).
