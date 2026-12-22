%% SQL-ish table API over persisted cell state tables (generic).
%% Tables are row maps in store sql/<db>/tables; indexes live in
%% sql/<db>/indexes and are rebuilt on every write, used by
%% select/3 when the Where map hits an indexed field.
%% Transactions stage in the process dictionary: transaction/2
%% commits all staged writes at once or rolls back on error /
%% {rollback, Reason} return. nestd_sqlite provides the real
%% SQLite engine behind the same table concepts.
-module(nestd_sql).
-export([create_table/2, insert/3, select/2, select/3, delete/3,
         drop_table/2, tables/1, create_index/3, create_index/4,
         drop_index/3, indexes/1, transaction/2, transaction_ops/2,
         begin_tx/1, commit_tx/1, rollback_tx/1]).

key(Db) -> "sql/" ++ Db ++ "/tables".
idx_key(Db) -> "sql/" ++ Db ++ "/indexes".

load(Db) ->
    case get({nestd_sql_tx, Db}) of
        {Tables, _Idx} -> Tables;
        undefined ->
            case nestd_store:get(key(Db)) of
                {ok, _V, M} -> M; not_found -> #{} end
    end.
load_idx(Db) ->
    case get({nestd_sql_tx, Db}) of
        {_Tables, Idx} -> Idx;
        undefined ->
            case nestd_store:get(idx_key(Db)) of
                {ok, _V, M} -> M; not_found -> #{} end
    end.

%% save/2 persists tables + rebuilt indexes, or stages in a tx.
save(Db, Tables) ->
    Idx = rebuild_indexes(Tables, load_idx(Db)),
    case get({nestd_sql_tx, Db}) of
        undefined ->
            nestd_store:put(key(Db), Tables),
            nestd_store:put(idx_key(Db), Idx),
            ok;
        _ ->
            put({nestd_sql_tx, Db}, {Tables, Idx}),
            ok
    end.

save_idx(Db, Idx) ->
    case get({nestd_sql_tx, Db}) of
        undefined -> nestd_store:put(idx_key(Db), Idx), ok;
        {Tables, _} -> put({nestd_sql_tx, Db}, {Tables, Idx}), ok
    end.

create_table(Db, Table) ->
    M = load(Db),
    case maps:is_key(Table, M) of
        true -> {error, exists};
        false -> save(Db, M#{Table => []})
    end.

insert(Db, Table, Row) when is_map(Row) ->
    M = load(Db),
    case maps:get(Table, M, none) of
        none -> {error, unknown_table};
        Rows ->
            case unique_violation(Db, Table, Row, Rows) of
                none ->
                    save(Db, M#{Table := Rows ++ [Row]}),
                    {ok, length(Rows) + 1};
                Field -> {error, {unique_violation, Field,
                                   maps:get(Field, Row, undefined)}}
            end
    end.

select(Db, Table) -> select(Db, Table, #{}).
select(Db, Table, Where) ->
    case maps:get(Table, load(Db), none) of
        none -> {error, unknown_table};
        Rows ->
            Candidates = indexed_candidates(Db, Table, Where, Rows),
            {ok, [R || R <- Candidates, matches(R, Where)]}
    end.

delete(Db, Table, Where) ->
    M = load(Db),
    case maps:get(Table, M, none) of
        none -> {error, unknown_table};
        Rows ->
            Kept = [R || R <- Rows, not matches(R, Where)],
            save(Db, M#{Table := Kept}),
            {ok, length(Rows) - length(Kept)}
    end.

drop_table(Db, Table) ->
    Idx = maps:filter(fun({T, _F}, _) -> T =/= Table end, load_idx(Db)),
    save_idx(Db, Idx),
    save(Db, maps:remove(Table, load(Db))).
tables(Db) -> maps:keys(load(Db)).

%% Indexes: #{ {Table, Field} => #{opts => #{unique => bool},
%%                                 values => #{Value => [Row]}} }
create_index(Db, Table, Field) -> create_index(Db, Table, Field, #{}).
create_index(Db, Table, Field, Opts) ->
    case maps:is_key(Table, load(Db)) of
        false -> {error, unknown_table};
        true ->
            Idx = load_idx(Db),
            Idx2 = Idx#{{Table, Field} => #{opts => Opts, values => #{}}},
            save_idx(Db, rebuild_indexes(load(Db), Idx2)),
            ok
    end.

drop_index(Db, Table, Field) ->
    save_idx(Db, maps:remove({Table, Field}, load_idx(Db))).

indexes(Db) -> lists:sort(maps:keys(load_idx(Db))).

rebuild_indexes(Tables, Idx) ->
    maps:map(fun({Table, Field}, Entry) ->
        Rows = maps:get(Table, Tables, []),
        Values = lists:foldl(
            fun(Row, Acc) ->
                V = maps:get(Field, Row, undefined),
                Acc#{V => maps:get(V, Acc, []) ++ [Row]}
            end, #{}, Rows),
        Entry#{values := Values}
    end, Idx).

indexed_candidates(Db, Table, Where, Rows) ->
    Idx = load_idx(Db),
    Hits = [{F, V} || {F, V} <- maps:to_list(Where),
                      maps:is_key({Table, F}, Idx)],
    case Hits of
        [] -> Rows;
        [{Field, Value} | _] ->
            Entry = maps:get({Table, Field}, Idx),
            maps:get(Value, maps:get(values, Entry, #{}), [])
    end.

unique_violation(Db, Table, Row, Rows) ->
    Idx = load_idx(Db),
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
            Tables = case nestd_store:get(key(Db)) of
                         {ok, _V, M} -> M; not_found -> #{} end,
            Idx = case nestd_store:get(idx_key(Db)) of
                      {ok, _V2, M2} -> M2; not_found -> #{} end,
            put({nestd_sql_tx, Db}, {Tables, Idx}),
            ok;
        _ -> {error, already_in_transaction}
    end.

commit_tx(Db) ->
    case erase({nestd_sql_tx, Db}) of
        undefined -> {error, no_transaction};
        {Tables, Idx} ->
            nestd_store:put(key(Db), Tables),
            nestd_store:put(idx_key(Db), Idx),
            ok
    end.

rollback_tx(Db) ->
    case erase({nestd_sql_tx, Db}) of
        undefined -> {error, no_transaction};
        _ -> ok
    end.

%% transaction(Db, Fun): Fun() -> Result | {rollback, Reason}.
%% Any error tuple returned by a staged op does not auto-abort;
%% throw/raise or {rollback,_} does. Returns {ok, Result} |
%% {error, {rollback, Reason}}.
transaction(Db, Fun) ->
    case begin_tx(Db) of
        {error, _} = E -> E;
        ok ->
            try Fun() of
                {rollback, Reason} ->
                    rollback_tx(Db), {error, {rollback, Reason}};
                Result ->
                    ok = commit_tx(Db), {ok, Result}
            catch throw:{rollback_op, OpError} ->
                    rollback_tx(Db), OpError;
                  Class:Reason ->
                    rollback_tx(Db),
                    {error, {rollback, {Class, Reason}}}
            end
    end.

%% transaction_ops(Db, Ops): atomic op list, aborts on first
%% error op. Ops: {create_table,T} {insert,T,Row}
%% {delete,T,Where} {drop_table,T} {create_index,T,F[,Opts]}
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
