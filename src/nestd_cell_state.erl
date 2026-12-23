%% SQLite-backed cell state (option) with term-file fallback.
%%
%% save(Path, Key, State) / load(Path, Key): Path is the database
%% file when sqlite3 is present, otherwise a term file at
%% Path ++ ".term" holding a #{Key => State} map. State is any
%% Erlang term; in SQLite it is stored base64(term_to_binary) in
%% table cell_state(k TEXT PRIMARY KEY, v TEXT) via one batched
%% nestd_sqlite port call per operation. Force a backend with
%% save/4 / load/3 Opts #{backend => sqlite | term}.
-module(nestd_cell_state).
-export([backend/0, save/3, save/4, load/2, load/3, delete/2, delete/3]).

%% Stored terms: [safe] decode only, compressed ETF rejected
%% (expands far beyond stored size), 64MiB cap matching the
%% default max_body_bytes. Corrupt data is an explicit error,
%% never a silent empty state.
-define(MAX_STORED_BYTES, 67108864).

backend() ->
    case nestd_sqlite:available() of
        true -> sqlite;
        false -> term
    end.

save(Path, Key, State) -> save(Path, Key, State, #{}).
save(Path, Key, State, Opts) ->
    case pick(Opts) of
        sqlite -> save_sqlite(Path, Key, State);
        term -> save_term(Path, Key, State)
    end.

load(Path, Key) -> load(Path, Key, #{}).
load(Path, Key, Opts) ->
    case pick(Opts) of
        sqlite -> load_sqlite(Path, Key);
        term -> load_term(Path, Key)
    end.

delete(Path, Key) -> delete(Path, Key, #{}).
delete(Path, Key, Opts) ->
    case pick(Opts) of
        sqlite ->
            case nestd_sqlite:exec_batch(Path,
                    [create_sql(),
                     "DELETE FROM cell_state WHERE k='" ++ esc(Key) ++ "'"]) of
                {ok, _} -> {ok, sqlite};
                E -> E
            end;
        term ->
            case read_term(Path) of
                {ok, M} ->
                    ok = write_term(Path, maps:remove(Key, M)),
                    {ok, term};
                {error, _} = E -> E
            end
    end.

pick(Opts) ->
    case maps:get(backend, Opts, auto) of
        auto -> backend();
        sqlite -> case nestd_sqlite:available() of
                      true -> sqlite;
                      false -> term
                  end;
        term -> term
    end.

create_sql() ->
    "CREATE TABLE IF NOT EXISTS cell_state "
    "(k TEXT PRIMARY KEY, v TEXT NOT NULL)".

save_sqlite(Path, Key, State) ->
    ok = filelib:ensure_dir(Path),
    B64 = base64:encode(term_to_binary(State)),
    Sql = "INSERT INTO cell_state(k,v) VALUES('" ++ esc(Key) ++ "','" ++
          binary_to_list(B64) ++ "') "
          "ON CONFLICT(k) DO UPDATE SET v=excluded.v",
    case nestd_sqlite:exec_batch(Path, [create_sql(), Sql]) of
        {ok, _} -> {ok, sqlite};
        E -> E
    end.

load_sqlite(Path, Key) ->
    case filelib:is_regular(Path) of
        false -> not_found;
        true ->
            case nestd_sqlite:query(Path,
                    "SELECT v FROM cell_state WHERE k='" ++ esc(Key) ++ "'") of
                {ok, <<>>} -> not_found;
                {ok, Out} ->
                    case decode_b64(string:trim(Out)) of
                        {ok, State} -> {ok, State, sqlite};
                        error -> {error, {corrupt_value, Key}}
                    end;
                E -> E
            end
    end.

term_path(Path) -> Path ++ ".term".
%% {ok, Map} | {error, {corrupt_value, File}} |
%% {error, {read_failed, Reason}}. Missing file = empty map;
%% a present-but-corrupt file must never read as empty (the
%% next save would silently wipe every key).
read_term(Path) ->
    File = term_path(Path),
    case file:read_file(File) of
        {ok, Bin} ->
            case decode_stored(Bin) of
                {ok, M} when is_map(M) -> {ok, M};
                _ -> {error, {corrupt_value, File}}
            end;
        {error, enoent} -> {ok, #{}};
        {error, Reason} -> {error, {read_failed, Reason}}
    end.

decode_b64(B64) when byte_size(B64) > ((?MAX_STORED_BYTES + 2) div 3) * 4 + 4 ->
    error;
decode_b64(B64) ->
    try decode_stored(base64:decode(B64))
    catch _:_ -> error
    end.

decode_stored(Bin) when byte_size(Bin) > ?MAX_STORED_BYTES -> error;
decode_stored(<<131, 80, _/binary>>) -> error;
decode_stored(Bin) ->
    try {ok, binary_to_term(Bin, [safe])}
    catch _:_ -> error
    end.
write_term(Path, M) ->
    ok = filelib:ensure_dir(term_path(Path)),
    Tmp = term_path(Path) ++ ".tmp." ++
          integer_to_list(erlang:unique_integer([positive])),
    ok = file:write_file(Tmp, term_to_binary(M)),
    file:rename(Tmp, term_path(Path)).

save_term(Path, Key, State) ->
    case read_term(Path) of
        {ok, M} ->
            ok = write_term(Path, M#{Key => State}),
            {ok, term};
        {error, _} = E -> E
    end.

load_term(Path, Key) ->
    case read_term(Path) of
        {ok, M} ->
            case maps:get(Key, M, none) of
                none -> not_found;
                State -> {ok, State, term}
            end;
        {error, _} = E -> E
    end.

esc(S) -> lists:flatten(string:replace(S, "'", "''", all)).
