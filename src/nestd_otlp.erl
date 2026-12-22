%% OTLP/HTTP JSON encoding + bounded batching exporter.
%% encode_metrics/1,2 -> resourceMetrics structure (map, JSON-ready
%% via nestd_json). Metric: #{name, value, type => gauge|counter,
%% unit, attributes, timestamp_ns} or {Name, Value}.
%% encode_logs/1,2 -> resourceLogs. Log: #{body, severity, attributes,
%% timestamp_ns} or a binary body.
%% Exporter gen_server: bounded queue, shed + counted past max_queue,
%% batches POSTed via httpc to Endpoint ++ "/v1/metrics"|"/v1/logs".
-module(nestd_otlp).
-behaviour(gen_server).
-export([encode_metrics/1, encode_metrics/2, encode_logs/1, encode_logs/2,
         columnar_encode/1, columnar_decode/1, columnar_write/2,
         columnar_read/1, columnar_encode_columns/1,
         columnar_decode_columns/1, export_parquet/2,
         start_link/1, enqueue_metric/1, enqueue_metric/2,
         enqueue_log/1, enqueue_log/2, flush/0, flush/1,
         stats/0, stats/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

-define(DEFAULT_MAX_QUEUE, 8192).
-define(DEFAULT_BATCH, 100).
-define(DEFAULT_FLUSH_MS, 5000).

%% ---- encoding -------------------------------------------------------
encode_metrics(Metrics) -> encode_metrics(Metrics, #{}).
encode_metrics(Metrics, ResourceAttrs) ->
    #{<<"resourceMetrics">> =>
      [#{<<"resource">> => resource(ResourceAttrs),
         <<"scopeMetrics">> =>
         [#{<<"scope">> => #{<<"name">> => <<"nestd">>},
            <<"metrics">> => [metric(M) || M <- Metrics]}]}]}.

encode_logs(Logs) -> encode_logs(Logs, #{}).
encode_logs(Logs, ResourceAttrs) ->
    #{<<"resourceLogs">> =>
      [#{<<"resource">> => resource(ResourceAttrs),
         <<"scopeLogs">> =>
         [#{<<"scope">> => #{<<"name">> => <<"nestd">>},
            <<"logRecords">> => [log_record(L) || L <- Logs]}]}]}.

resource(Attrs) ->
    Merged = maps:merge(#{<<"service.name">> => <<"nestd">>}, Attrs),
    #{<<"attributes">> => attributes(Merged)}.

attributes(Attrs) ->
    [#{<<"key">> => to_bin(K), <<"value">> => attr_value(V)} ||
        {K, V} <- maps:to_list(Attrs)].

attr_value(V) when is_binary(V) -> #{<<"stringValue">> => V};
attr_value(V) when is_list(V) -> #{<<"stringValue">> => list_to_binary(V)};
attr_value(V) when is_atom(V) -> #{<<"stringValue">> => atom_to_binary(V, utf8)};
attr_value(V) when is_integer(V) -> #{<<"intValue">> => integer_to_binary(V)};
attr_value(V) when is_float(V) -> #{<<"doubleValue">> => V};
attr_value(V) when is_boolean(V) -> #{<<"boolValue">> => V}.

metric({Name, Value}) -> metric(#{name => Name, value => Value});
metric(M) ->
    Name = to_bin(maps:get(name, M)),
    Value = maps:get(value, M),
    Point = #{<<"timeUnixNano">> =>
                  integer_to_binary(maps:get(timestamp_ns, M, now_ns())),
              <<"attributes">> => attributes(maps:get(attributes, M, #{}))},
    Point2 = case Value of
                 I when is_integer(I) -> Point#{<<"asInt">> => integer_to_binary(I)};
                 F when is_float(F) -> Point#{<<"asDouble">> => F}
             end,
    Base = #{<<"name">> => Name, <<"unit">> => to_bin(maps:get(unit, M, <<>>))},
    case maps:get(type, M, gauge) of
        counter ->
            Base#{<<"sum">> => #{<<"aggregationTemporality">> => 2,
                                  <<"isMonotonic">> => true,
                                  <<"dataPoints">> => [Point2]}};
        _ ->
            Base#{<<"gauge">> => #{<<"dataPoints">> => [Point2]}}
    end.

log_record(B) when is_binary(B) -> log_record(#{body => B});
log_record(L) ->
    #{<<"timeUnixNano">> =>
          integer_to_binary(maps:get(timestamp_ns, L, now_ns())),
      <<"severityText">> => to_bin(maps:get(severity, L, <<"INFO">>)),
      <<"body">> => #{<<"stringValue">> => to_bin(maps:get(body, L, <<>>))},
      <<"attributes">> => attributes(maps:get(attributes, L, #{}))}.

to_bin(B) when is_binary(B) -> B;
to_bin(L) when is_list(L) -> list_to_binary(L);
to_bin(A) when is_atom(A) -> atom_to_binary(A, utf8);
to_bin(I) when is_integer(I) -> integer_to_binary(I).

now_ns() -> erlang:system_time(nanosecond).

%% ---- exporter -------------------------------------------------------
%% Opts: #{endpoint := BaseUrl, max_queue, batch_size, flush_ms,
%%         name => atom() | none (default nestd_otlp),
%%         resource => Attrs, timeout => Ms}
start_link(Opts) ->
    case maps:get(name, Opts, ?MODULE) of
        none -> gen_server:start_link(?MODULE, Opts, []);
        Name -> gen_server:start_link({local, Name}, ?MODULE, Opts, [])
    end.

enqueue_metric(M) -> enqueue_metric(?MODULE, M).
enqueue_metric(Server, M) -> gen_server:call(Server, {enqueue, metric, M}).
enqueue_log(L) -> enqueue_log(?MODULE, L).
enqueue_log(Server, L) -> gen_server:call(Server, {enqueue, log, L}).
flush() -> flush(?MODULE).
flush(Server) -> gen_server:call(Server, flush, 30000).
stats() -> stats(?MODULE).
stats(Server) -> gen_server:call(Server, stats).
stop(Server) -> gen_server:stop(Server).

init(Opts) ->
    FlushMs = maps:get(flush_ms, Opts, ?DEFAULT_FLUSH_MS),
    case FlushMs > 0 of
        true -> erlang:send_after(FlushMs, self(), flush_tick);
        false -> ok
    end,
    {ok, #{endpoint => maps:get(endpoint, Opts),
           max_queue => maps:get(max_queue, Opts, ?DEFAULT_MAX_QUEUE),
           batch_size => maps:get(batch_size, Opts, ?DEFAULT_BATCH),
           flush_ms => FlushMs,
           resource => maps:get(resource, Opts, #{}),
           timeout => maps:get(timeout, Opts, 10000),
           metrics => [], logs => [],
           sent => 0, shed => 0, failed => 0}}.

handle_call({enqueue, Kind, Item}, _From, S) ->
    Key = case Kind of metric -> metrics; log -> logs end,
    Queue = maps:get(Key, S),
    Total = length(maps:get(metrics, S)) + length(maps:get(logs, S)),
    case Total >= maps:get(max_queue, S) of
        true ->
            {reply, {error, shed}, S#{shed := maps:get(shed, S) + 1}};
        false ->
            S1 = S#{Key := [Item | Queue]},
            case length(maps:get(Key, S1)) >= maps:get(batch_size, S1) of
                true -> {_, S2} = do_flush(S1), {reply, ok, S2};
                false -> {reply, ok, S1}
            end
    end;
handle_call(flush, _From, S) ->
    {Result, S1} = do_flush(S),
    {reply, Result, S1};
handle_call(stats, _From, S) ->
    {reply, #{queued => length(maps:get(metrics, S)) + length(maps:get(logs, S)),
              sent => maps:get(sent, S), shed => maps:get(shed, S),
              failed => maps:get(failed, S)}, S};
handle_call(_, _From, S) -> {reply, {error, unknown_call}, S}.

handle_cast(_, S) -> {noreply, S}.
handle_info(flush_tick, S) ->
    {_, S1} = do_flush(S),
    erlang:send_after(maps:get(flush_ms, S1), self(), flush_tick),
    {noreply, S1};
handle_info(_, S) -> {noreply, S}.

%% Failed batches are dropped + counted, never requeued unboundedly.
do_flush(S) ->
    {R1, S1} = post_batch(S, metrics, "/v1/metrics",
                          fun(Items) -> encode_metrics(Items, maps:get(resource, S)) end),
    {R2, S2} = post_batch(S1, logs, "/v1/logs",
                          fun(Items) -> encode_logs(Items, maps:get(resource, S)) end),
    Result = case {R1, R2} of
                 {{ok, A}, {ok, B}} -> {ok, A + B};
                 {{error, _} = E, _} -> E;
                 {_, {error, _} = E} -> E
             end,
    {Result, S2}.

post_batch(S, Key, Path, Encode) ->
    case maps:get(Key, S) of
        [] -> {{ok, 0}, S};
        Rev ->
            Items = lists:reverse(Rev),
            Body = nestd_json:encode(Encode(Items)),
            Url = maps:get(endpoint, S) ++ Path,
            {ok, _} = application:ensure_all_started(inets),
            {ok, _} = application:ensure_all_started(ssl),
            Req = {Url, [], "application/json", Body},
            HttpOpts = [{timeout, maps:get(timeout, S)}],
            case httpc:request(post, Req, HttpOpts, [{body_format, binary}]) of
                {ok, {{_, Code, _}, _, _}} when Code >= 200, Code < 300 ->
                    {{ok, length(Items)},
                     S#{Key := [], sent := maps:get(sent, S) + length(Items)}};
                {ok, {{_, Code, _}, _, RespBody}} ->
                    {{error, {http_status, Code, RespBody}},
                     S#{Key := [], failed := maps:get(failed, S) + length(Items)}};
                {error, R} ->
                    {{error, {http_failed, R}},
                     S#{Key := [], failed := maps:get(failed, S) + length(Items)}}
            end
    end.

%% ---- Parquet export --------------------------------------------
%% Real Apache Parquet via nestd_parquet (plain encoding,
%% uncompressed): name/timestamp_ns/value/type/unit columns, all
%% required. Readable by pyarrow and other Parquet readers.
export_parquet(Path, Metrics) ->
    Rows = [metric_row(M) || M <- Metrics],
    Cols = [{<<"name">>, utf8, required,
             [maps:get(name, R) || R <- Rows]},
            {<<"timestamp_ns">>, int64, required,
             [maps:get(timestamp_ns, R) || R <- Rows]},
            {<<"value">>, double, required,
             [maps:get(value, R) || R <- Rows]},
            {<<"type">>, utf8, required,
             [maps:get(type, R) || R <- Rows]},
            {<<"unit">>, utf8, required,
             [maps:get(unit, R) || R <- Rows]}],
    nestd_parquet:write_file(Path, Cols).

%% ---- Nestd columnar export ------------------------------------
%% Binary columnar format for metrics ("nestd columnar", magic
%% NCL1). NOT Parquet and not Parquet-compatible; kept as the
%% dictionary/RLE-encoded own format alongside export_parquet/2.
%% Columns are typed
%% (int|float|string|bool); string columns are dictionary-encoded,
%% runs are RLE-encoded (dict+RLE combined for strings). Footer
%% CRC32; corrupt input is a typed error, never partial rows.
%%   <<"NCL1", Ver:8, Rows:32, Cols:16, Column..., Crc32:32>>
%%   Column = <<NameLen:16, Name, Type:8, Encoding:8,
%%              PayloadLen:32, Payload>>
%%   Type: 1 int, 2 float, 3 string, 4 bool
%%   Encoding: 0 plain, 1 dict, 2 rle, 3 dict+rle
columnar_encode(Metrics) ->
    Rows = [metric_row(M) || M <- Metrics],
    Cols = [{<<"name">>, string, [maps:get(name, R) || R <- Rows]},
            {<<"timestamp_ns">>, int,
             [maps:get(timestamp_ns, R) || R <- Rows]},
            {<<"value">>, float, [maps:get(value, R) || R <- Rows]},
            {<<"type">>, string, [maps:get(type, R) || R <- Rows]},
            {<<"unit">>, string, [maps:get(unit, R) || R <- Rows]}],
    columnar_encode_columns(Cols).

metric_row({Name, Value}) -> metric_row(#{name => Name, value => Value});
metric_row(M) ->
    #{name => to_bin(maps:get(name, M)),
      timestamp_ns => maps:get(timestamp_ns, M, 0),
      value => float(maps:get(value, M)),
      type => to_bin(maps:get(type, M, gauge)),
      unit => to_bin(maps:get(unit, M, <<>>))}.

columnar_decode(Bin) ->
    case columnar_decode_columns(Bin) of
        {ok, #{rows := N, columns := Cols}} ->
            Get = fun(Name) ->
                      {Name, _T, Vs} = lists:keyfind(Name, 1, Cols), Vs
                  end,
            Names = Get(<<"name">>), Ts = Get(<<"timestamp_ns">>),
            Vals = Get(<<"value">>), Types = Get(<<"type">>),
            Units = Get(<<"unit">>),
            Rows = [#{name => Nm, timestamp_ns => T, value => V,
                      type => Ty, unit => U}
                    || {Nm, T, V, Ty, U} <-
                           zip5(Names, Ts, Vals, Types, Units)],
            true = (length(Rows) =:= N),
            {ok, Rows};
        E -> E
    end.

zip5([], [], [], [], []) -> [];
zip5([A|As], [B|Bs], [C|Cs], [D|Ds], [E|Es]) ->
    [{A, B, C, D, E} | zip5(As, Bs, Cs, Ds, Es)].

columnar_write(Path, Metrics) ->
    file:write_file(Path, columnar_encode(Metrics)).

columnar_read(Path) ->
    case file:read_file(Path) of
        {ok, Bin} -> columnar_decode(Bin);
        {error, R} -> {error, {columnar_read_failed, R}}
    end.

columnar_encode_columns(Cols) ->
    Rows = case Cols of
               [] -> 0;
               [{_, _, Vs} | _] -> length(Vs)
           end,
    true = lists:all(fun({_, _, Vs}) -> length(Vs) =:= Rows end, Cols),
    Body = iolist_to_binary(
             [<<"NCL1", 1, Rows:32/big, (length(Cols)):16/big>> |
              [encode_column(C) || C <- Cols]]),
    <<Body/binary, (erlang:crc32(Body)):32/big>>.

encode_column({Name, Type, Values}) ->
    {Encoding, Payload} = encode_values(Type, Values),
    <<(byte_size(Name)):16/big, Name/binary,
      (type_code(Type)):8, Encoding:8,
      (byte_size(Payload)):32/big, Payload/binary>>.

type_code(int) -> 1; type_code(float) -> 2;
type_code(string) -> 3; type_code(bool) -> 4.
code_type(1) -> int; code_type(2) -> float;
code_type(3) -> string; code_type(4) -> bool.

encode_values(string, Values) ->
    Dict = lists:usort(Values),
    Index = maps:from_list(
              lists:zip(Dict, lists:seq(0, length(Dict) - 1))),
    Codes = [maps:get(V, Index) || V <- Values],
    DictBin = iolist_to_binary(
                [<<(length(Dict)):32/big>> |
                 [<<(byte_size(D)):32/big, D/binary>> || D <- Dict]]),
    Runs = runs(Codes),
    case length(Runs) < length(Codes) of
        true -> {3, <<DictBin/binary, (encode_runs(Runs, int32))/binary>>};
        false -> {1, iolist_to_binary(
                       [DictBin | [<<C:32/big>> || C <- Codes]])}
    end;
encode_values(int, Values) ->
    Runs = runs(Values),
    case length(Runs) < length(Values) of
        true -> {2, encode_runs(Runs, int64)};
        false -> {0, iolist_to_binary(
                       [<<V:64/big-signed>> || V <- Values])}
    end;
encode_values(bool, Values) ->
    Runs = runs(Values),
    case length(Runs) < length(Values) of
        true -> {2, encode_runs(Runs, bool)};
        false -> {0, << <<(bool_byte(V))>> || V <- Values >>}
    end;
encode_values(float, Values) ->
    {0, iolist_to_binary([<<(float(V)):64/big-float>> || V <- Values])}.

bool_byte(true) -> 1; bool_byte(false) -> 0.

runs([]) -> [];
runs([V | Rest]) -> runs(Rest, V, 1, []).
runs([], V, N, Acc) -> lists:reverse([{N, V} | Acc]);
runs([V | Rest], V, N, Acc) -> runs(Rest, V, N + 1, Acc);
runs([W | Rest], V, N, Acc) -> runs(Rest, W, 1, [{N, V} | Acc]).

encode_runs(Runs, Kind) ->
    Enc = fun({N, V}) ->
              case Kind of
                  int32 -> <<N:32/big, V:32/big>>;
                  int64 -> <<N:32/big, V:64/big-signed>>;
                  bool -> <<N:32/big, (bool_byte(V)):8>>
              end
          end,
    iolist_to_binary([<<(length(Runs)):32/big>> | [Enc(R) || R <- Runs]]).

columnar_decode_columns(Bin) when byte_size(Bin) < 16 ->
    {error, bad_columnar};
columnar_decode_columns(Bin) ->
    BodyLen = byte_size(Bin) - 4,
    <<Body:BodyLen/binary, Crc:32/big>> = Bin,
    case erlang:crc32(Body) =:= Crc of
        false -> {error, bad_columnar_crc};
        true ->
            case Body of
                <<"NCL1", 1, Rows:32/big, NumCols:16/big, Rest/binary>> ->
                    case decode_columns(Rest, NumCols, Rows, []) of
                        {ok, Cols} -> {ok, #{rows => Rows, columns => Cols}};
                        E -> E
                    end;
                _ -> {error, bad_columnar}
            end
    end.

decode_columns(<<>>, 0, _Rows, Acc) -> {ok, lists:reverse(Acc)};
decode_columns(_Rest, 0, _Rows, _Acc) -> {error, bad_columnar};
decode_columns(Bin, N, Rows, Acc) ->
    case Bin of
        <<NameLen:16/big, Name:NameLen/binary, TypeCode:8, Enc:8,
          PayloadLen:32/big, Payload:PayloadLen/binary, Rest/binary>> ->
            Type = code_type(TypeCode),
            case decode_values(Type, Enc, Payload, Rows) of
                {ok, Values} when length(Values) =:= Rows ->
                    decode_columns(Rest, N - 1, Rows,
                                   [{Name, Type, Values} | Acc]);
                _ -> {error, bad_columnar}
            end;
        _ -> {error, bad_columnar}
    end.

decode_values(string, 1, Payload, _Rows) ->
    case decode_dict(Payload) of
        {ok, Dict, CodesBin} ->
            Codes = [C || <<C:32/big>> <= CodesBin],
            {ok, [lists:nth(C + 1, Dict) || C <- Codes]};
        E -> E
    end;
decode_values(string, 3, Payload, _Rows) ->
    case decode_dict(Payload) of
        {ok, Dict, RunsBin} ->
            case decode_runs(RunsBin, int32) of
                {ok, Codes} -> {ok, [lists:nth(C + 1, Dict) || C <- Codes]};
                E -> E
            end;
        E -> E
    end;
decode_values(int, 0, Payload, _Rows) ->
    {ok, [V || <<V:64/big-signed>> <= Payload]};
decode_values(int, 2, Payload, _Rows) -> decode_runs(Payload, int64);
decode_values(bool, 0, Payload, _Rows) ->
    {ok, [B =:= 1 || <<B>> <= Payload]};
decode_values(bool, 2, Payload, _Rows) -> decode_runs(Payload, bool);
decode_values(float, 0, Payload, _Rows) ->
    {ok, [V || <<V:64/big-float>> <= Payload]};
decode_values(_, _, _, _) -> {error, bad_columnar}.

decode_dict(<<Count:32/big, Rest/binary>>) ->
    decode_dict_entries(Rest, Count, []);
decode_dict(_) -> {error, bad_columnar}.

decode_dict_entries(Rest, 0, Acc) -> {ok, lists:reverse(Acc), Rest};
decode_dict_entries(<<Len:32/big, Entry:Len/binary, Rest/binary>>, N, Acc) ->
    decode_dict_entries(Rest, N - 1, [Entry | Acc]);
decode_dict_entries(_, _, _) -> {error, bad_columnar}.

decode_runs(<<NumRuns:32/big, Rest/binary>>, Kind) ->
    decode_runs(Rest, NumRuns, Kind, []);
decode_runs(_, _) -> {error, bad_columnar}.

decode_runs(<<>>, 0, _Kind, Acc) -> {ok, lists:append(lists:reverse(Acc))};
decode_runs(Bin, N, int32, Acc) when N > 0 ->
    case Bin of
        <<Count:32/big, V:32/big, Rest/binary>> ->
            decode_runs(Rest, N - 1, int32, [lists:duplicate(Count, V) | Acc]);
        _ -> {error, bad_columnar}
    end;
decode_runs(Bin, N, int64, Acc) when N > 0 ->
    case Bin of
        <<Count:32/big, V:64/big-signed, Rest/binary>> ->
            decode_runs(Rest, N - 1, int64, [lists:duplicate(Count, V) | Acc]);
        _ -> {error, bad_columnar}
    end;
decode_runs(Bin, N, bool, Acc) when N > 0 ->
    case Bin of
        <<Count:32/big, V:8, Rest/binary>> ->
            decode_runs(Rest, N - 1, bool,
                        [lists:duplicate(Count, V =:= 1) | Acc]);
        _ -> {error, bad_columnar}
    end;
decode_runs(_, _, _, _) -> {error, bad_columnar}.
