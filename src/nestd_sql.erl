%% SQL-ish table API over persisted tables (generic).
%% v1.1.0 fast path (benchmark-driven, was ~700 insert+select/s):
%%  - ETS cache of tables+indexes per Db, validated by on-disk
%%    base/log file sizes (cross-process writes invalidate).
%%  - insert appends one framed term to sql/<db>/log.bin instead
%%    of rewriting whole tables+indexes under a lock per row;
%%    rows kept reversed internally (O(1) prepend), indexes
%%    updated incrementally. Log compacts into the base snapshot
%%    every 2000 frames. Rare ops (create/drop/delete/index/tx
%%    commit) rewrite the base snapshot and truncate the log.
%%  - select/tables serve from cache, zero file IO on hit.
%% Transactions stage in the process dictionary as before.
%% nestd_sqlite provides the real SQLite engine (persistent
%% pooled port process) behind the same table concepts.
-module(nestd_sql).
-export([create_table/2, insert/3, insert_batch/3, select/2, select/3, delete/3,
         drop_table/2, tables/1, create_index/3, create_index/4,
         drop_index/3, indexes/1, transaction/2, transaction_ops/2,
         begin_tx/1, commit_tx/1, rollback_tx/1]).

-define(CACHE, nestd_sql_cache).
-define(COMPACT_FRAMES, 2000).

key(Db) -> "sql/" ++ Db ++ "/tables".
base_key(Db) -> "sql/" ++ Db ++ "/base".
idx_key(Db) -> "sql/" ++ Db ++ "/indexes".
log_path(Db) -> filename:join([nestd_store:dir(), "sql", Db, "log.bin"]).
base_path(Db) -> filename:join([nestd_store:dir(), "sql", Db, "base"]).

%% ---- cache state: {Db, TablesRev, Idx, LogSize, BaseSize, Frames}
%% TablesRev: #{Table => {Count, RevRows}} (newest first).
cache_table() ->
    case ets:info(?CACHE) of
        undefined ->
            try ets:new(?CACHE, [named_table, public, set,
                                 {read_concurrency, true}])
            catch error:badarg -> ?CACHE end;
        _ -> ?CACHE
    end.

fsize(Path) ->
    case file:read_file_info(Path) of
        {ok, Info} -> element(2, Info);
        _ -> 0
    end.

%% Cache: {Db,TablesRev,Idx,LogSize,BaseSize,Frames,Gen,Wm,NextSeq}
%% Gen = base generation, Wm = log watermark included in base
%% (frames with Seq =< Wm are skipped on replay), NextSeq = next
%% log sequence. Base is ONE atomic store value
%% {nestd_sql_base,Gen,Wm,Chron,Idx}: crash between base write
%% and log truncate replays nothing twice.
load_state(Db) ->
    {Tables, Idx, Frames, _Gen, _Wm, _Next} = load_state_full(Db),
    {Tables, Idx, Frames}.
load_state_full(Db) ->
    cache_table(),
    LogSize = fsize(log_path(Db)), BaseSize = fsize(base_path(Db)),
    case ets:lookup(?CACHE, Db) of
        [{Db, Tables, Idx, LogSize, BaseSize, Frames, Gen, Wm, Next}] ->
            {Tables, Idx, Frames, Gen, Wm, Next};
        _ -> reload_state(Db, LogSize, BaseSize)
    end.

reload_state(Db, LogSize, BaseSize) ->
    {Gen, Wm, Chron, Idx0} =
        case nestd_store:get(base_key(Db)) of
            {ok, _V, {nestd_sql_base, G, W, C, I}} -> {G, W, C, I};
            {ok, _V, _Other} -> error({corrupt_sql_base, Db});
            not_found ->
                C = case nestd_store:get(key(Db)) of
                        {ok, _V, M} -> M;
                        not_found -> #{};
                        {error, _} = E -> error(E)
                    end,
                I = case nestd_store:get(idx_key(Db)) of
                        {ok, _V2, M2} -> M2;
                        not_found -> #{};
                        {error, _} = E2 -> error(E2)
                    end,
                {0, 0, C, I};
            {error, _} = E -> error(E)
        end,
    Tables0 = maps:map(fun(_T, Rows) ->
                           {length(Rows), lists:reverse(Rows)} end, Chron),
    {Tables, Frames, NextSeq} = replay_log(Db, Tables0, Wm),
    Idx = rebuild_indexes_rev(Tables, Idx0),
    cache_table(),
    ets:insert(?CACHE, {Db, Tables, Idx, LogSize, BaseSize, Frames,
                        Gen, Wm, NextSeq}),
    {Tables, Idx, Frames, Gen, Wm, NextSeq}.

replay_log(Db, Tables0, Wm) ->
    case file:read_file(log_path(Db)) of
        {ok, Bin} ->
            {Tables, Frames, Next, Good} =
                replay_frames(Bin, Tables0, 0, Wm, Wm + 1, 0),
            case Good < byte_size(Bin) of
                true -> truncate_log(Db, Good);
                false -> ok
            end,
            {Tables, Frames, Next};
        _ -> {Tables0, 0, Wm + 1}
    end.
truncate_log(Db, Good) ->
    case file:open(log_path(Db), [read, write, raw, binary]) of
        {ok, Fd} ->
            {ok, Good} = file:position(Fd, Good),
            ok = file:truncate(Fd), ok = file:sync(Fd),
            file:close(Fd), ok;
        _ -> ok
    end.
%% New frames: <<Len:32,Crc:32,Term>> Term={insert,Seq,Table,Row}.
%% Legacy <<Len:32,Term>> {insert,Table,Row} still replayed.
%% Torn/corrupt tail stops replay and is truncated by caller.
replay_frames(Bin, Tables, N, Wm, Next, Off) ->
    case Bin of
        <<Len:32, Crc:32, Rest/binary>> when byte_size(Rest) >= Len ->
            <<Frame:Len/binary, Tail/binary>> = Rest,
            case erlang:crc32(Frame) =:= Crc of
                true ->
                    case (catch binary_to_term(Frame, [safe])) of
                        {insert, Seq, Table, Row} when is_integer(Seq) ->
                            Tables2 = case Seq > Wm of
                                          true -> apply_insert(Tables, Table, Row);
                                          false -> Tables
                                      end,
                            replay_frames(Tail, Tables2, N + 1, Wm,
                                          max(Next, Seq + 1),
                                          Off + 8 + Len);
                        _ -> {Tables, N, Next, Off}
                    end;
                false -> replay_legacy(Bin, Tables, N, Wm, Next, Off)
            end;
        _ -> replay_legacy(Bin, Tables, N, Wm, Next, Off)
    end.
replay_legacy(<<Len:32, Rest/binary>>, Tables, N, Wm, Next, Off)
  when byte_size(Rest) >= Len, Len > 0, Len < 67108864 ->
    <<Frame:Len/binary, Tail/binary>> = Rest,
    case (catch binary_to_term(Frame, [safe])) of
        {insert, Table, Row} ->
            replay_frames(Tail, apply_insert(Tables, Table, Row),
                          N + 1, Wm, Next, Off + 4 + Len);
        _ -> {Tables, N, Next, Off}
    end;
replay_legacy(_Bin, Tables, N, _Wm, Next, Off) -> {Tables, N, Next, Off}.
apply_insert(Tables, Table, Row) ->
    case maps:get(Table, Tables, none) of
        none -> Tables;
        {Count, Rev} -> Tables#{Table := {Count + 1, [Row | Rev]}}
    end.

%% Persist base snapshot atomically (one store value, generation
%% + watermark), then truncate log. Caller holds the Db lock
%% (or is in single-process tx commit under lock).
save_base(Db, TablesRev, Idx) ->
    {_T, _I, _F, Gen, _Wm, Next} = load_state_full(Db),
    Chron = maps:map(fun(_T2, {_C, Rev}) -> lists:reverse(Rev) end,
                     TablesRev),
    Wm = Next - 1,
    {ok, _} = nestd_store:put(base_key(Db),
                              {nestd_sql_base, Gen + 1, Wm, Chron, Idx}),
    Log = log_path(Db), ok = filelib:ensure_dir(Log),
    {ok, Fd} = file:open(Log, [write, raw, binary]),
    ok = file:sync(Fd), ok = file:close(Fd),
    cache_table(),
    ets:insert(?CACHE, {Db, TablesRev, Idx, 0, fsize(base_path(Db)), 0,
                        Gen + 1, Wm, Next}),
    ok.

%% Chronological view for tx staging / rare ops.
load_chron(Db) ->
    case get({nestd_sql_tx, Db}) of
        {Tables, _Idx} -> Tables;
        undefined ->
            {TablesRev, _Idx, _F} = load_state(Db),
            maps:map(fun(_T, {_C, Rev}) -> lists:reverse(Rev) end, TablesRev)
    end.
load_idx(Db) ->
    case get({nestd_sql_tx, Db}) of
        {_Tables, Idx} -> Idx;
        undefined -> {_T, Idx, _F} = load_state(Db), Idx
    end.

save_chron(Db, Chron) ->
    Idx = rebuild_indexes(Chron, load_idx(Db)),
    case get({nestd_sql_tx, Db}) of
        undefined ->
            TablesRev = maps:map(
                fun(_T, Rows) -> {length(Rows), lists:reverse(Rows)} end, Chron),
            save_base(Db, TablesRev, Idx);
        _ -> put({nestd_sql_tx, Db}, {Chron, Idx}), ok
    end.
save_idx(Db, Idx) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            {TablesRev, _Old, _F} = load_state(Db),
            save_base(Db, TablesRev, rebuild_indexes_rev(TablesRev, Idx));
        {Tables, _} -> put({nestd_sql_tx, Db}, {Tables, Idx}), ok
    end.

%% In-node per-Db insert lock (ETS token, jittered spin).
with_db_lock(Db, Fun) ->
    cache_table(),
    LockKey = {lock, Db},
    acquire_lock(LockKey, 0),
    try Fun() after ets:delete(?CACHE, LockKey) end.
acquire_lock(_K, N) when N > 2000 -> error(sql_lock_timeout);
acquire_lock(K, N) ->
    case ets:insert_new(?CACHE, {K, self()}) of
        true -> ok;
        false ->
            case ets:lookup(?CACHE, K) of
                [{K, Pid}] when is_pid(Pid) ->
                    case is_process_alive(Pid) of
                        false -> ets:delete(?CACHE, K);
                        true -> ok
                    end;
                _ -> ok
            end,
            timer:sleep(1 + rand:uniform(min(10, N + 1))),
            acquire_lock(K, N + 1)
    end.

create_table(Db, Table) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            with_db_lock(Db, fun() ->
                {Tables, Idx, _F} = load_state(Db),
                case maps:is_key(Table, Tables) of
                    true -> {error, exists};
                    false -> save_base(Db, Tables#{Table => {0, []}}, Idx)
                end end);
        _ ->
            M = load_chron(Db),
            case maps:is_key(Table, M) of
                true -> {error, exists};
                false -> save_chron(Db, M#{Table => []})
            end
    end.

insert(Db, Table, Row) when is_map(Row) ->
    case get({nestd_sql_tx, Db}) of
        undefined -> insert_fast(Db, Table, Row);
        _ ->
            M = load_chron(Db),
            case maps:get(Table, M, none) of
                none -> {error, unknown_table};
                Rows ->
                    case unique_violation(Db, Table, Row, Rows) of
                        none ->
                            save_chron(Db, M#{Table := Rows ++ [Row]}),
                            {ok, length(Rows) + 1};
                        Field -> {error, {unique_violation, Field,
                                           maps:get(Field, Row, undefined)}}
                    end
            end
    end.

insert_fast(Db, Table, Row) ->
    with_db_lock(Db, fun() ->
        {Tables, Idx, Frames, Gen, Wm, Next} = load_state_full(Db),
        case maps:get(Table, Tables, none) of
            none -> {error, unknown_table};
            {Count, Rev} ->
                case unique_violation_idx(Idx, Table, Row, Rev) of
                    none ->
                        ok = append_log(Db, Table, Row, Next),
                        Tables2 = Tables#{Table := {Count + 1, [Row | Rev]}},
                        Idx2 = index_add(Idx, Table, Row),
                        Frames2 = Frames + 1,
                        case Frames2 >= ?COMPACT_FRAMES of
                            true -> save_base(Db, Tables2, Idx2);
                            false ->
                                ets:insert(?CACHE,
                                    {Db, Tables2, Idx2, fsize(log_path(Db)),
                                     fsize(base_path(Db)), Frames2,
                                     Gen, Wm, Next + 1})
                        end,
                        {ok, Count + 1};
                    Field -> {error, {unique_violation, Field,
                                       maps:get(Field, Row, undefined)}}
                end
        end end).

%% v1.2.0: one lock + one log append for N rows, validated first.
insert_batch(Db, Table, Rows) when is_list(Rows) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            with_db_lock(Db, fun() ->
                {Tables, Idx, Frames, Gen, Wm, Next} = load_state_full(Db),
                case maps:get(Table, Tables, none) of
                    none -> {error, unknown_table};
                    {Count, Rev} ->
                        case batch_unique_ok(Idx, Table, Rows, Rev) of
                            ok ->
                                ok = append_log_batch(Db, Table, Rows, Next),
                                Rev2 = lists:foldl(fun(R, A) -> [R | A] end, Rev, Rows),
                                Idx2 = lists:foldl(fun(R, A) -> index_add(A, Table, R) end, Idx, Rows),
                                Tables2 = Tables#{Table := {Count + length(Rows), Rev2}},
                                Frames2 = Frames + length(Rows),
                                case Frames2 >= ?COMPACT_FRAMES of
                                    true -> save_base(Db, Tables2, Idx2);
                                    false -> ets:insert(?CACHE, {Db, Tables2, Idx2,
                                                 fsize(log_path(Db)), fsize(base_path(Db)), Frames2,
                                                 Gen, Wm, Next + length(Rows)})
                                end,
                                {ok, Count + length(Rows)};
                            Field -> {error, {unique_violation, Field}}
                        end
                end end);
        _ ->
            case lists:foldl(
                   fun(_R, {error, _} = E) -> E;
                      (R, _Acc) -> insert(Db, Table, R)
                   end, {ok, 0}, Rows) of
                {error, _} = E -> E;
                {ok, N} -> {ok, N}
            end
    end.
batch_unique_ok(Idx, Table, Rows, Rev) ->
    Unique = [F || {{T, F}, E} <- maps:to_list(Idx), T =:= Table,
                   maps:get(unique, maps:get(opts, E, #{}), false)],
    Bad = [F || F <- Unique,
                begin Vals = [maps:get(F, R, undefined) || R <- Rows],
                      Existing = [maps:get(F, R, undefined) || R <- Rev],
                      length(Vals) =/= length(lists:usort(Vals)) orelse
                      lists:any(fun(V) -> lists:member(V, Existing) end, Vals)
                end],
    case Bad of [] -> ok; [F | _] -> F end.
frame(Term) ->
    F = term_to_binary(Term),
    <<(byte_size(F)):32, (erlang:crc32(F)):32, F/binary>>.
append_log_batch(Db, Table, Rows, NextSeq) ->
    Log = log_path(Db), ok = filelib:ensure_dir(Log),
    Seqs = lists:seq(NextSeq, NextSeq + length(Rows) - 1),
    Frames = iolist_to_binary(
               [frame({insert, Seq, Table, R})
                || {Seq, R} <- lists:zip(Seqs, Rows)]),
    append_sync(Log, Frames).
append_log(Db, Table, Row, Seq) ->
    Log = log_path(Db), ok = filelib:ensure_dir(Log),
    append_sync(Log, frame({insert, Seq, Table, Row})).
append_sync(Log, Bin) ->
    {ok, Fd} = file:open(Log, [append, raw, binary]),
    ok = file:write(Fd, Bin),
    ok = file:sync(Fd),
    ok = file:close(Fd).

select(Db, Table) -> select(Db, Table, #{}).
select(Db, Table, Where) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            {Tables, Idx, _F} = load_state(Db),
            case maps:get(Table, Tables, none) of
                none -> {error, unknown_table};
                {_Count, Rev} ->
                    Candidates = indexed_candidates_idx(Idx, Table, Where, Rev),
                    {ok, [R || R <- lists:reverse(Candidates),
                               matches(R, Where)]}
            end;
        _ ->
            case maps:get(Table, load_chron(Db), none) of
                none -> {error, unknown_table};
                Rows ->
                    Candidates = indexed_candidates(Db, Table, Where, Rows),
                    {ok, [R || R <- Candidates, matches(R, Where)]}
            end
    end.

delete(Db, Table, Where) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            with_db_lock(Db, fun() ->
                M = load_chron(Db),
                case maps:get(Table, M, none) of
                    none -> {error, unknown_table};
                    Rows ->
                        Kept = [R || R <- Rows, not matches(R, Where)],
                        save_chron(Db, M#{Table := Kept}),
                        {ok, length(Rows) - length(Kept)}
                end end);
        _ ->
            M = load_chron(Db),
            case maps:get(Table, M, none) of
                none -> {error, unknown_table};
                Rows ->
                    Kept = [R || R <- Rows, not matches(R, Where)],
                    save_chron(Db, M#{Table := Kept}),
                    {ok, length(Rows) - length(Kept)}
            end
    end.
drop_table(Db, Table) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            with_db_lock(Db, fun() ->
                {Tables, Idx, _F} = load_state(Db),
                Idx2 = maps:filter(fun({T, _F2}, _) -> T =/= Table end, Idx),
                save_base(Db, maps:remove(Table, Tables),
                          rebuild_indexes_rev(maps:remove(Table, Tables),
                                              Idx2)),
                ok end);
        _ ->
            Idx = maps:filter(fun({T, _F}, _) -> T =/= Table end,
                              load_idx(Db)),
            save_idx(Db, Idx),
            save_chron(Db, maps:remove(Table, load_chron(Db)))
    end.
tables(Db) ->
    case get({nestd_sql_tx, Db}) of
        undefined -> {Tables, _I, _F} = load_state(Db), maps:keys(Tables);
        _ -> maps:keys(load_chron(Db))
    end.

%% Indexes: #{ {Table, Field} => #{opts => #{unique => bool},
%%                                 values => #{Value => [Row]}} }
create_index(Db, Table, Field) -> create_index(Db, Table, Field, #{}).
create_index(Db, Table, Field, Opts) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            with_db_lock(Db, fun() ->
                case maps:is_key(Table, load_chron(Db)) of
                    false -> {error, unknown_table};
                    true ->
                        Idx = load_idx(Db),
                        save_idx(Db, Idx#{{Table, Field} =>
                                              #{opts => Opts, values => #{}}}),
                        ok
                end end);
        _ ->
            case maps:is_key(Table, load_chron(Db)) of
                false -> {error, unknown_table};
                true ->
                    Idx = load_idx(Db),
                    save_idx(Db, Idx#{{Table, Field} =>
                                          #{opts => Opts, values => #{}}}),
                    ok
            end
    end.
drop_index(Db, Table, Field) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            with_db_lock(Db, fun() ->
                save_idx(Db, maps:remove({Table, Field}, load_idx(Db)))
            end);
        _ -> save_idx(Db, maps:remove({Table, Field}, load_idx(Db)))
    end.

indexes(Db) -> lists:sort(maps:keys(load_idx(Db))).

index_add(Idx, Table, Row) ->
    maps:map(fun({T, Field}, Entry) when T =:= Table ->
                     V = maps:get(Field, Row, undefined),
                     Values = maps:get(values, Entry, #{}),
                     Entry#{values := Values#{V => [Row | maps:get(V, Values, [])]}};
                (_K, Entry) -> Entry
             end, Idx).

rebuild_indexes(Tables, Idx) ->
    maps:map(fun({Table, Field}, Entry) ->
        Rows = maps:get(Table, Tables, []),
        Values = lists:foldl(
            fun(Row, Acc) ->
                V = maps:get(Field, Row, undefined),
                Acc#{V => [Row | maps:get(V, Acc, [])]}
            end, #{}, Rows),
        Entry#{values := Values}
    end, Idx).
rebuild_indexes_rev(TablesRev, Idx) ->
    Chron = maps:map(fun(_T, {_C, Rev}) -> lists:reverse(Rev) end, TablesRev),
    rebuild_indexes(Chron, Idx).

indexed_candidates(Db, Table, Where, Rows) ->
    indexed_candidates_idx(load_idx(Db), Table, Where, Rows).
indexed_candidates_idx(Idx, Table, Where, Rows) ->
    Hits = [{F, V} || {F, V} <- maps:to_list(Where),
                      maps:is_key({Table, F}, Idx)],
    case Hits of
        [] -> Rows;
        [{Field, Value} | _] ->
            Entry = maps:get({Table, Field}, Idx),
            %% index values are newest-first; select reverses
            maps:get(Value, maps:get(values, Entry, #{}), [])
    end.

unique_violation(Db, Table, Row, Rows) ->
    unique_violation_idx(load_idx(Db), Table, Row, Rows).
unique_violation_idx(Idx, Table, Row, Rows) ->
    Unique = [F || {{T, F}, Entry} <- maps:to_list(Idx), T =:= Table,
                   maps:get(unique, maps:get(opts, Entry, #{}), false)],
    case [F || F <- Unique,
               lists:any(fun(R) -> maps:get(F, R, undefined) =:=
                                       maps:get(F, Row, undefined) end,
                         Rows)] of
        [] -> none;
        [F | _] -> F
    end.

%% Transactions (single-process staging; commit writes once).
begin_tx(Db) ->
    case get({nestd_sql_tx, Db}) of
        undefined ->
            {TablesRev, Idx, _F, Gen, _Wm, Next} = load_state_full(Db),
            Chron = maps:map(fun(_T, {_C, Rev}) -> lists:reverse(Rev) end,
                             TablesRev),
            put({nestd_sql_tx, Db}, {Chron, Idx}),
            put({nestd_sql_tx_base, Db}, {Gen, Next}),
            ok;
        _ -> {error, already_in_transaction}
    end.

commit_tx(Db) ->
    case erase({nestd_sql_tx, Db}) of
        undefined -> {error, no_transaction};
        {Chron, Idx} ->
            Base = erase({nestd_sql_tx_base, Db}),
            with_db_lock(Db, fun() ->
                {_T, _I, _F, Gen, _Wm, Next} = load_state_full(Db),
                case Base of
                    {Gen, Next} ->
                        TablesRev = maps:map(
                            fun(_T2, Rows) ->
                                {length(Rows), lists:reverse(Rows)}
                            end, Chron),
                        save_base(Db, TablesRev,
                                  rebuild_indexes(Chron, Idx));
                    _ -> {error, {tx_conflict, Db}}
                end end)
    end.

rollback_tx(Db) ->
    _ = erase({nestd_sql_tx_base, Db}),
    case erase({nestd_sql_tx, Db}) of
        undefined -> {error, no_transaction};
        _ -> ok
    end.

transaction(Db, Fun) ->
    case begin_tx(Db) of
        {error, _} = E -> E;
        ok ->
            try Fun() of
                {rollback, Reason} ->
                    rollback_tx(Db), {error, {rollback, Reason}};
                {error, _} = E ->
                    rollback_tx(Db), E;
                Result ->
                    case commit_tx(Db) of
                        ok -> {ok, Result};
                        {error, _} = E -> E
                    end
            catch throw:{rollback_op, OpError} ->
                    rollback_tx(Db), OpError;
                  Class:Reason ->
                    rollback_tx(Db),
                    {error, {rollback, {Class, Reason}}}
            end
    end.

transaction_ops(Db, Ops) ->
    transaction(Db, fun() -> run_ops(Db, Ops, []) end).

run_ops(_Db, [], Acc) -> lists:reverse(Acc);
run_ops(Db, [Op | Rest], Acc) ->
    Result = case Op of
                 {create_table, T} -> create_table(Db, T);
                 {insert, T, Row} -> insert(Db, T, Row);
                 {delete, T, Where} -> delete(Db, T, Where);
                 {drop_table, T} -> drop_table(Db, T);
                 {create_index, T, F} -> create_index(Db, T, F);
                 {create_index, T, F, Opts} -> create_index(Db, T, F, Opts);
                 _ -> {error, {bad_op, Op}}
             end,
    case Result of
        {error, _} -> throw({rollback_op, Result});
        _ -> run_ops(Db, Rest, [Result | Acc])
    end.

matches(Row, Where) ->
    lists:all(fun({K, V}) -> maps:get(K, Row, undefined) =:= V end,
              maps:to_list(Where)).
