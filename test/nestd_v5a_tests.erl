%% v0.5 slice A: real Parquet subset (nestd_parquet + OTLP export)
%% and TLA+ model checking via exhaustive BFS explorer
%% (nestd_model_check; scripts/verify-tla.sh prefers real TLC).
-module(nestd_v5a_tests).
-compile(export_all).
-define(assertEqual(E,A), (fun() -> case (A) =:= (E) of true -> ok; false -> error({assertEqual, ?LINE, E, A}) end end)()).
-define(assert(X), (fun() -> case (X) of true -> ok; Other -> error({assert, ?LINE, Other}) end end)()).
-define(assertMatch(P,A), (fun() -> case (A) of P -> ok; Other -> error({assertMatch, ?LINE, Other}) end end)()).

run() ->
    Tests = [parquet_roundtrip_all_types, parquet_empty_and_single,
             parquet_many_rows_alternating_nulls, parquet_footer_parse,
             parquet_corrupt_detected, parquet_writer_validation,
             parquet_file_roundtrip, otlp_export_parquet,
             parquet_pyarrow_external,
             model_check_default, model_check_broken_variants,
             model_check_bounds_and_multi],
    Results = [begin io:format("test ~p ... ", [T]),
        try ?MODULE:T(), io:format("ok~n"), ok
        catch C:R:St -> io:format("FAIL ~p:~p ~p~n", [C, R, St]), fail end
        end || T <- Tests],
    case lists:member(fail, Results) of
        true -> {error, failures};
        false -> io:format("all ~p v5a tests passed~n", [length(Tests)]),
                 ok
    end.

sample_columns() ->
    [{<<"name">>, utf8, required, [<<"cpu">>, <<"mem">>, <<"cpu">>,
                                   <<"disk">>]},
     {<<"timestamp_ns">>, int64, required,
      [1700000000000000000, 1700000000000000001, -5,
       9223372036854775807]},
     {<<"value">>, double, optional, [1.5, null, -0.25, 3.0]},
     {<<"blob">>, byte_array, optional,
      [<<0, 1>>, <<>>, null, <<"hello">>]},
     {<<"count">>, int64, optional,
      [null, 42, null, -9223372036854775808]}].

tmp_path(Suffix) ->
    "/tmp/nestd-v5a-" ++ os:getpid() ++ "-" ++
        integer_to_list(erlang:system_time(microsecond)) ++ Suffix.

%% ---------- parquet ----------

parquet_roundtrip_all_types() ->
    Cols = sample_columns(),
    {ok, Bin} = nestd_parquet:encode(Cols),
    ?assertEqual(<<"PAR1">>, binary:part(Bin, 0, 4)),
    ?assertEqual(<<"PAR1">>, binary:part(Bin, byte_size(Bin) - 4, 4)),
    {ok, Decoded} = nestd_parquet:decode(Bin),
    ?assertEqual(4, maps:get(num_rows, Decoded)),
    ?assertEqual(Cols, maps:get(columns, Decoded)).

parquet_empty_and_single() ->
    Empty = [{<<"x">>, int64, required, []},
             {<<"s">>, utf8, optional, []}],
    {ok, EmptyBin} = nestd_parquet:encode(Empty),
    {ok, #{num_rows := 0, columns := Empty}} =
        nestd_parquet:decode(EmptyBin),
    Single = [{<<"x">>, double, optional, [null]}],
    {ok, SingleBin} = nestd_parquet:encode(Single),
    {ok, #{num_rows := 1, columns := Single}} =
        nestd_parquet:decode(SingleBin),
    AllNull = [{<<"x">>, int64, optional, [null, null, null]}],
    {ok, AllNullBin} = nestd_parquet:encode(AllNull),
    {ok, #{columns := AllNull}} = nestd_parquet:decode(AllNullBin).

parquet_many_rows_alternating_nulls() ->
    Cols = [{<<"x">>, int64, optional,
             [case I rem 2 of 0 -> null; _ -> I end ||
                 I <- lists:seq(0, 999)]},
            {<<"s">>, utf8, optional,
             [case I rem 3 of
                  0 -> <<"s", (integer_to_binary(I))/binary>>;
                  _ -> null
              end || I <- lists:seq(0, 999)]},
            {<<"v">>, double, required,
             [I * 0.5 || I <- lists:seq(0, 999)]}],
    {ok, Bin} = nestd_parquet:encode(Cols),
    {ok, #{num_rows := 1000, columns := Cols}} =
        nestd_parquet:decode(Bin).

parquet_footer_parse() ->
    {ok, Bin} = nestd_parquet:encode(sample_columns()),
    {ok, Meta} = nestd_parquet:footer(Bin),
    ?assertEqual(1, maps:get(version, Meta)),
    ?assertEqual(4, maps:get(num_rows, Meta)),
    ?assertEqual(<<"nestd_parquet">>, maps:get(created_by, Meta)),
    Schema = maps:get(schema, Meta),
    ?assertEqual([<<"name">>, <<"timestamp_ns">>, <<"value">>,
                  <<"blob">>, <<"count">>],
                 [maps:get(name, S) || S <- Schema]),
    ?assertEqual([utf8, int64, double, byte_array, int64],
                 [maps:get(type, S) || S <- Schema]),
    ?assertEqual([required, required, optional, optional, optional],
                 [maps:get(repetition, S) || S <- Schema]),
    [RowGroup] = maps:get(row_groups, Meta),
    ?assertEqual(4, maps:get(num_rows, RowGroup)),
    [?assertEqual(0, maps:get(codec, C)) ||
        C <- maps:get(columns, RowGroup)],
    %% footer length field agrees with the parsed footer
    Size = byte_size(Bin),
    <<FooterLen:32/little-signed>> = binary:part(Bin, Size - 8, 4),
    ?assertEqual(FooterLen, maps:get(footer_len, Meta)),
    ?assertEqual(Size - 8 - FooterLen, maps:get(footer_offset, Meta)).

parquet_corrupt_detected() ->
    {ok, Bin} = nestd_parquet:encode(sample_columns()),
    Size = byte_size(Bin),
    {ok, Meta} = nestd_parquet:footer(Bin),
    %% bad magic, both ends
    <<_:4/binary, Rest/binary>> = Bin,
    ?assertMatch({error, {bad_parquet, bad_magic}},
                 nestd_parquet:decode(<<"XXXX", Rest/binary>>)),
    <<Head:(Size - 4)/binary, _:4/binary>> = Bin,
    ?assertMatch({error, {bad_parquet, bad_magic}},
                 nestd_parquet:decode(<<Head/binary, "XXXX">>)),
    %% truncated / trailing garbage / empty / not binary
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(binary:part(Bin, 0, Size div 2))),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(<<Bin/binary, "junk">>)),
    ?assertMatch({error, {bad_parquet, _}}, nestd_parquet:decode(<<>>)),
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(not_a_binary)),
    %% corrupt footer length
    <<Body:(Size - 8)/binary, _Len:32, Tail:4/binary>> = Bin,
    ?assertMatch({error, {bad_parquet, {bad_footer_length, _}}},
                 nestd_parquet:decode(
                   <<Body/binary, 16#7fffffff:32/little-signed,
                     Tail/binary>>)),
    %% corrupt thrift footer (first field header byte)
    FooterOffset = maps:get(footer_offset, Meta),
    <<Before:FooterOffset/binary, _B:8, After/binary>> = Bin,
    ?assertMatch({error, {bad_parquet, _}},
                 nestd_parquet:decode(<<Before/binary, 16#ff, After/binary>>)),
    %% flip one byte of page data: page CRC must catch it
    [RowGroup] = maps:get(row_groups, Meta),
    [FirstCol | _] = maps:get(columns, RowGroup),
    LastDataByte = maps:get(data_page_offset, FirstCol) +
                   maps:get(total_compressed_size, FirstCol) - 1,
    <<Pre:LastDataByte/binary, Byte:8, Post/binary>> = Bin,
    Flipped = <<Pre/binary, (Byte bxor 16#ff):8, Post/binary>>,
    ?assertMatch({error, {bad_parquet, page_crc_mismatch}},
                 nestd_parquet:decode(Flipped)).

parquet_writer_validation() ->
    ?assertMatch({error, {invalid_columns, _}},
                 nestd_parquet:encode([])),
    ?assertMatch({error, {invalid_columns, null_in_required_column}},
                 nestd_parquet:encode(
                   [{<<"x">>, int64, required, [1, null]}])),
    ?assertMatch({error, {invalid_columns, column_length_mismatch}},
                 nestd_parquet:encode(
                   [{<<"x">>, int64, required, [1]},
                    {<<"y">>, int64, required, [1, 2]}])),
    ?assertMatch({error, {invalid_columns, duplicate_column_names}},
                 nestd_parquet:encode(
                   [{<<"x">>, int64, required, [1]},
                    {<<"x">>, int64, required, [2]}])),
    ?assertMatch({error, {invalid_columns, {bad_value, int64, _}}},
                 nestd_parquet:encode(
                   [{<<"x">>, int64, required, [9223372036854775808]}])),
    ?assertMatch({error, {invalid_columns, {bad_value, int64, _}}},
                 nestd_parquet:encode(
                   [{<<"x">>, int64, required, [1.5]}])),
    ?assertMatch({error, {invalid_columns, _}},
                 nestd_parquet:encode(
                   [{<<"x">>, boolean, required, [true]}])).

parquet_file_roundtrip() ->
    Path = tmp_path(".parquet"),
    Cols = sample_columns(),
    ok = nestd_parquet:write_file(Path, Cols),
    {ok, #{columns := Cols, num_rows := 4}} =
        nestd_parquet:read_file(Path),
    ok = file:delete(Path),
    ?assertMatch({error, {parquet_read_failed, enoent}},
                 nestd_parquet:read_file(Path)).

otlp_export_parquet() ->
    Path = tmp_path("-otlp.parquet"),
    Metrics = [#{name => <<"cpu">>, value => 1.5, timestamp_ns => 100,
                 type => gauge, unit => <<"ratio">>},
               {<<"mem">>, 42}],
    ok = nestd_otlp:export_parquet(Path, Metrics),
    {ok, #{num_rows := 2, columns := Cols}} =
        nestd_parquet:read_file(Path),
    ok = file:delete(Path),
    ?assertEqual([{<<"name">>, utf8, required, [<<"cpu">>, <<"mem">>]},
                  {<<"timestamp_ns">>, int64, required, [100, 0]},
                  {<<"value">>, double, required, [1.5, 42.0]},
                  {<<"type">>, utf8, required,
                   [<<"gauge">>, <<"gauge">>]},
                  {<<"unit">>, utf8, required, [<<"ratio">>, <<>>]}],
                 Cols).

%% External validation when python3 + pyarrow are present; a clean
%% skip (not a pass claim) when they are not. Import failure prints
%% SKIP, any other failure leaves no PASS marker and fails the test.
parquet_pyarrow_external() ->
    Path = tmp_path("-pyarrow.parquet"),
    ScriptPath = tmp_path("-check.py"),
    ok = nestd_parquet:write_file(Path, sample_columns()),
    Script = "import sys\n"
             "try:\n"
             "    import pyarrow.parquet as pq\n"
             "except ImportError:\n"
             "    print('SKIP no pyarrow'); sys.exit(0)\n"
             "f = pq.ParquetFile(sys.argv[1])\n"
             "rows = f.read().to_pylist()\n"
             "assert f.metadata.num_rows == 4, f.metadata\n"
             "assert rows[0] == {'name': 'cpu',"
             " 'timestamp_ns': 1700000000000000000, 'value': 1.5,"
             " 'blob': b'\\x00\\x01', 'count': None}, rows[0]\n"
             "assert rows[1]['value'] is None and rows[1]['count'] == 42\n"
             "assert rows[2]['blob'] is None and rows[2]['value'] == -0.25\n"
             "assert rows[3]['count'] == -9223372036854775808\n"
             "print('PYARROW_PASS')\n",
    ok = file:write_file(ScriptPath, Script),
    Out = os:cmd("python3 " ++ ScriptPath ++ " " ++ Path ++ " 2>&1"),
    ok = file:delete(Path),
    ok = file:delete(ScriptPath),
    case {string:find(Out, "PYARROW_PASS"),
          string:find(Out, "SKIP no pyarrow")} of
        {nomatch, nomatch} -> error({pyarrow_check_failed, Out});
        {_, nomatch} -> io:format("(pyarrow validated) ", []);
        {nomatch, _} -> io:format("(pyarrow absent, skipped) ", [])
    end,
    ok.

%% ---------- model checker ----------

model_check_default() ->
    {ok, Stats} = nestd_model_check:check(),
    %% single-cell cfg bounds + two-cell abstracted search
    ?assert(maps:get(states, Stats) > 100000),
    ?assert(maps:get(transitions, Stats) > maps:get(states, Stats)),
    Single = maps:get(single_cell, Stats),
    ?assertEqual(#{nodes => 2, ids => 2, cap => 2, max_time => 3,
                   max_epoch => 3, cells => 1, orthogonal => true,
                   variant => none},
                 maps:get(bounds, Single)),
    ?assertEqual(2, maps:get(cells,
                             maps:get(bounds,
                                      maps:get(multi_cell, Stats)))),
    Invariants = nestd_model_check:invariants(),
    [?assert(lists:member(I, Invariants)) ||
        I <- [ownership, epoch, output_gate, epoch_monotonic,
              release_without_proof]].

model_check_broken_variants() ->
    Expected = [{broken_release, release_without_proof},
                {broken_owner, ownership},
                {broken_epoch, epoch},
                {broken_hibernate, no_hibernate_with_pending}],
    [begin
         {error, {invariant_violation, Name, Trace}} =
             nestd_model_check:check(#{variant => Variant}),
         ?assertEqual(ExpectedName, Name),
         ?assert(length(Trace) >= 2),
         {init, _} = hd(Trace)
     end || {Variant, ExpectedName} <- Expected].

model_check_bounds_and_multi() ->
    {ok, Small} = nestd_model_check:check(
                    #{nodes => 1, ids => 1, cap => 0, max_time => 0,
                      max_epoch => 1}),
    ?assert(maps:get(states, Small) > 10),
    {ok, Multi} = nestd_model_check:check(
                    #{cells => 2, ids => 1, orthogonal => false}),
    ?assert(maps:get(states, Multi) > maps:get(states, Small)),
    ?assertMatch({error, {state_space_too_large, 10}},
                 nestd_model_check:check(#{max_states => 10})).
