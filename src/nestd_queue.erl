%% Durable queue: push/pull/ack/nack with retry + dead-letter.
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
         pull_batch/2, pull_batch/3, ack/2, ack_batch/2, nack/2,
         dlq/1, depth/1, sync/0]).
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
ack(Q, Id) -> gen_server:call(?MODULE, {ack, Q, Id}).
%% ack_batch(Q, [Id]) -> ok: one log write for all.
ack_batch(Q, Ids) -> gen_server:call(?MODULE, {ack_batch, Q, Ids}).
nack(Q, Id) -> gen_server:call(?MODULE, {nack, Q, Id}).
dlq(Q) -> gen_server:call(?MODULE, {dlq, Q}).
depth(Q) -> gen_server:call(?MODULE, {depth, Q}).
%% sync() -> ok: fsync the log (power-loss durability barrier
%% for everything acked so far).
sync() -> gen_server:call(?MODULE, sync).

%% Queue state QS: #{ready => {Front, BackRev}, ready_n,
%%   inflight => #{Id => {Body, Att, Deadline}}, dlq_rev,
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
        {[{Id, Body}], S} -> {reply, {ok, Id, Body}, S}
    end;
handle_call({pull_batch, Q, N, VisibilityMs}, _From, S0) ->
    {Batch, S} = pull_n(Q, N, VisibilityMs, S0),
    {reply, {ok, Batch}, S};
handle_call({ack, Q, Id}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    case known_id(QS, Id) of
        false -> {reply, {error, unknown}, S};
        true -> {reply, ok, commit({ack, Q, Id}, S)}
    end;
handle_call({ack_batch, Q, Ids}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    Unknown = [Id || Id <- Ids, not known_id(QS, Id)],
    case {Ids, Unknown} of
        {[], _} -> {reply, ok, S};
        {_, []} -> {reply, ok, commit({ack_batch, Q, Ids}, S)};
        {_, _} -> {reply, {error, {unknown, Unknown}}, S}
    end;
handle_call({nack, Q, Id}, _From, S0) ->
    {QS, S} = reaped(Q, S0),
    %% After a restart, recover already requeued inflight items,
    %% so a nack for a ready item is a satisfied no-op (CLI
    %% pull/nack run in separate processes).
    case maps:is_key(Id, maps:get(inflight, QS)) orelse
         in_ready(QS, Id) of
        false -> {reply, {error, unknown}, S};
        true -> {reply, ok, commit({nack, Q, Id}, S)}
    end.

handle_cast(_, S) -> {noreply, S}.
handle_info(_, S) -> {noreply, S}.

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
            Ids = [Id || {Id, _Body, _Att} <- Taken],
            S2 = commit({pull, Q, Ids, Deadline, Now}, S),
            {[{Id, Body} || {Id, Body, _Att} <- Taken], S2}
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
                Event -> parse_frames(Tail, Off + 8 + Len, [Event | Acc])
            end;
        false -> {lists:reverse(Acc), Off}
    end;
parse_frames(_Tail, Off, Acc) -> {lists:reverse(Acc), Off}.

replay(Events) ->
    lists:foldl(fun apply_event/2, #{}, Events).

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
apply_event({pull, Q, Ids, Deadline, Now}, Queues) ->
    update_q(Q, fun(QS0) ->
        %% Reproduce the live reap that preceded this pull.
        QS = reap(QS0, Now),
        {Taken, QS2} = take_ready(QS, length(Ids)),
        Inflight = lists:foldl(
            fun({Id, Body, Att}, Acc) ->
                Acc#{Id => {Body, Att + 1, Deadline}}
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
            error -> QS;
            {{Body, Att, _Dl}, Inflight2} ->
                requeue(QS#{inflight := Inflight2}, Id, Body, Att)
        end
    end, Queues).

ack_one(QS, Id) ->
    {Front, Back} = maps:get(ready, QS),
    Front2 = [I || I = {IId, _B, _A} <- Front, IId =/= Id],
    Back2 = [I || I = {IId, _B, _A} <- Back, IId =/= Id],
    Removed = (length(Front) - length(Front2)) +
              (length(Back) - length(Back2)),
    QS#{inflight := maps:remove(Id, maps:get(inflight, QS)),
        ready := {Front2, Back2},
        ready_n := maps:get(ready_n, QS) - Removed}.

known_id(QS, Id) ->
    maps:is_key(Id, maps:get(inflight, QS)) orelse in_ready(QS, Id).
in_ready(QS, Id) ->
    {Front, Back} = maps:get(ready, QS),
    lists:any(fun({IId, _B, _A}) -> IId =:= Id end, Front ++ Back).

update_q(Q, Fun, Queues) ->
    Queues#{Q => Fun(maps:get(Q, Queues, new_qs()))}.

new_qs() -> #{ready => {[], []}, ready_n => 0, inflight => #{},
              dlq_rev => [], dlq_n => 0, next => 1, min_dl => none}.

enqueue(QS, Id, Body, Att) ->
    {Front, Back} = maps:get(ready, QS),
    QS#{ready := {Front, [{Id, Body, Att} | Back]},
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

requeue(QS, Id, Body, Att) when Att >= ?MAX_ATTEMPTS ->
    QS#{dlq_rev := [{Id, Body} | maps:get(dlq_rev, QS)],
        dlq_n := maps:get(dlq_n, QS) + 1};
requeue(QS, Id, Body, Att) ->
    {Front, Back} = maps:get(ready, QS),
    QS#{ready := {Front, [{Id, Body, Att} | Back]},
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
                fun({_Id, {_B, _A, Dl}}) ->
                    is_integer(Dl) andalso Dl =< Now
                end, maps:to_list(maps:get(inflight, QS))),
            QS1 = QS#{inflight := maps:from_list(Kept),
                      min_dl := min_deadline(Kept)},
            lists:foldl(
                fun({Id, {Body, Att, _Dl}}, Acc) ->
                    requeue(Acc, Id, Body, Att)
                end, QS1, lists:sort(Expired))
    end.

reap_all_inflight(QS) ->
    Inflight = maps:get(inflight, QS),
    QS1 = QS#{inflight := #{}, min_dl := none},
    lists:foldl(
        fun({Id, {Body, Att, _Dl}}, Acc) -> requeue(Acc, Id, Body, Att) end,
        QS1, lists:sort(maps:to_list(Inflight))).

min_dl(none, Dl) -> Dl;
min_dl(Min, infinity) -> Min;
min_dl(infinity, Dl) -> Dl;
min_dl(Min, Dl) -> min(Min, Dl).

min_deadline([]) -> none;
min_deadline(Kept) ->
    lists:foldl(fun({_Id, {_B, _A, Dl}}, Acc) -> min_dl(Acc, Dl) end,
                none, Kept).

%% Legacy shape: #{Q => #{items, inflight, dlq, next}} with
%% inflight entries {Body, Att} | {Body, Att, Deadline}.
from_legacy(Legacy) ->
    maps:map(fun(_Q, S) ->
        Items = maps:get(items, S, []),
        Dlq = maps:get(dlq, S, []),
        Inflight = maps:map(
            fun(_Id, {Body, Att}) -> {Body, Att, infinity};
               (_Id, {Body, Att, Dl}) -> {Body, Att, Dl}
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
