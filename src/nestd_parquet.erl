%% Real Apache Parquet subset writer/reader (not the NCL1 own format
%% in nestd_otlp). Plain encoding, uncompressed, one row group on
%% write; reader accepts multiple row groups / data pages per chunk.
%%
%% Supported columns: flat schema, required|optional, types
%%   int64      -> INT64
%%   double     -> DOUBLE
%%   byte_array -> BYTE_ARRAY
%%   utf8       -> BYTE_ARRAY + ConvertedType UTF8 + LogicalType STRING
%% Values are lists; `null' marks a missing optional value (definition
%% levels are RLE-encoded per the format spec). Footer is Thrift
%% compact protocol FileMetaData between PAR1 magics. Data pages carry
%% the optional PageHeader CRC32 of the compressed (= plain) page data,
%% so single-byte page corruption is detected on read, not just
%% structural damage. Anything outside the subset (dictionary/RLE
%% value encoding, compression, nested/repeated schema, other
%% physical types) is a typed {error, {bad_parquet, _}}, never a
%% partial result.
%%
%% encode(Columns) -> {ok, Bin} | {error, {invalid_columns, _}}
%%   Columns = [{Name, Type, required|optional, Values}]
%% decode(Bin) -> {ok, #{num_rows, columns, metadata}} | {error, _}
%%   columns come back in the same {Name, Type, Repetition, Values}
%%   shape, so decode(encode(C)) roundtrips.
%% footer(Bin) -> {ok, Metadata} | {error, _}  (metadata only)
-module(nestd_parquet).
-export([encode/1, decode/1, write_file/2, read_file/1, footer/1]).

-define(INT64_MIN, -9223372036854775808).
-define(INT64_MAX, 9223372036854775807).

%% ---- public API -----------------------------------------------------

encode(Columns) ->
    try {ok, encode_columns(normalize_columns(Columns))}
    catch throw:{invalid_columns, _} = E -> {error, E}
    end.

write_file(Path, Columns) ->
    case encode(Columns) of
        {ok, Bin} -> file:write_file(Path, Bin);
        {error, _} = E -> E
    end.

read_file(Path) ->
    case file:read_file(Path) of
        {ok, Bin} -> decode(Bin);
        {error, R} -> {error, {parquet_read_failed, R}}
    end.

footer(Bin) when is_binary(Bin) ->
    try {ok, parse_footer(Bin)}
    catch
        throw:{bad_parquet, _} = E -> {error, E};
        error:badmatch -> {error, {bad_parquet, malformed}}
    end;
footer(_) -> {error, {bad_parquet, not_binary}}.

decode(Bin) when is_binary(Bin) ->
    try {ok, decode_file(Bin)}
    catch
        throw:{bad_parquet, _} = E -> {error, E};
        error:badmatch -> {error, {bad_parquet, malformed}}
    end;
decode(_) -> {error, {bad_parquet, not_binary}}.

bad(R) -> throw({bad_parquet, R}).
invalid(R) -> throw({invalid_columns, R}).

%% ---- writer ---------------------------------------------------------

normalize_columns(Columns) when is_list(Columns), Columns =/= [] ->
    Cols = [normalize_column(C) || C <- Columns],
    Names = [N || {N, _, _, _} <- Cols],
    case length(Names) =:= length(lists:usort(Names)) of
        true -> ok;
        false -> invalid(duplicate_column_names)
    end,
    Lengths = lists:usort([length(Vs) || {_, _, _, Vs} <- Cols]),
    case Lengths of
        [_] -> Cols;
        _ -> invalid(column_length_mismatch)
    end;
normalize_columns(_) -> invalid(empty_or_not_a_list).

normalize_column({Name, Type, Rep, Values})
  when (Type =:= int64 orelse Type =:= double orelse
        Type =:= byte_array orelse Type =:= utf8),
       (Rep =:= required orelse Rep =:= optional),
       is_list(Values) ->
    NameBin = normalize_name(Name),
    {NameBin, Type, Rep, [normalize_value(Type, Rep, V) || V <- Values]};
normalize_column(Other) -> invalid({bad_column, Other}).

normalize_name(B) when is_binary(B), B =/= <<>> -> B;
normalize_name(L) when is_list(L), L =/= [] ->
    case unicode:characters_to_binary(L) of
        B when is_binary(B) -> B;
        _ -> invalid(bad_column_name)
    end;
normalize_name(_) -> invalid(bad_column_name).

normalize_value(_Type, optional, null) -> null;
normalize_value(_Type, required, null) -> invalid(null_in_required_column);
normalize_value(int64, _, V) when is_integer(V),
                                  V >= ?INT64_MIN, V =< ?INT64_MAX -> V;
normalize_value(double, _, V) when is_number(V) -> float(V);
normalize_value(byte_array, _, V) when is_binary(V) -> V;
normalize_value(utf8, _, V) when is_binary(V) ->
    case unicode:characters_to_binary(V) of
        V -> V;
        _ -> invalid(invalid_utf8_value)
    end;
normalize_value(utf8, _, V) when is_list(V) ->
    case unicode:characters_to_binary(V) of
        B when is_binary(B) -> B;
        _ -> invalid(invalid_utf8_value)
    end;
normalize_value(Type, _, V) -> invalid({bad_value, Type, V}).

encode_columns(Cols) ->
    Rows = length(element(4, hd(Cols))),
    {PagesRev, ChunksRev, _NextOffset, Total} =
        lists:foldl(
          fun(Col, {Pages, Chunks, Offset, Tot}) ->
                  Page = page_binary(Col, Rows),
                  Chunk = column_chunk(Col, Rows, Offset, byte_size(Page)),
                  {[Page | Pages], [Chunk | Chunks],
                   Offset + byte_size(Page), Tot + byte_size(Page)}
          end, {[], [], 4, 0}, Cols),
    Pages = iolist_to_binary(lists:reverse(PagesRev)),
    Footer = t_struct(file_metadata(Cols, Rows,
                                     lists:reverse(ChunksRev), Total)),
    <<"PAR1", Pages/binary, Footer/binary,
      (byte_size(Footer)):32/little-signed, "PAR1">>.

physical_type(int64) -> 2;
physical_type(double) -> 5;
physical_type(byte_array) -> 6;
physical_type(utf8) -> 6.

page_binary({_Name, Type, Rep, Values}, Rows) ->
    Data = page_data(Type, Rep, Values),
    Crc = erlang:crc32(Data),
    SignedCrc = case Crc >= 16#80000000 of
                    true -> Crc - 16#100000000;
                    false -> Crc
                end,
    Header = t_struct(
               [{1, i32, 0},                       %% DATA_PAGE
                {2, i32, byte_size(Data)},         %% uncompressed size
                {3, i32, byte_size(Data)},         %% compressed size
                {4, i32, SignedCrc},
                {5, struct, [{1, i32, Rows},
                             {2, i32, 0},          %% PLAIN
                             {3, i32, 3},          %% def levels RLE
                             {4, i32, 3}]}]),      %% rep levels RLE
    <<Header/binary, Data/binary>>.

page_data(Type, optional, Values) ->
    Levels = [case V of null -> 0; _ -> 1 end || V <- Values],
    Present = [V || V <- Values, V =/= null],
    <<(def_levels(Levels))/binary,
      (plain_values(Type, Present))/binary>>;
page_data(Type, required, Values) ->
    plain_values(Type, Values).

%% Definition levels: 4-byte little-endian length + RLE/bit-packed
%% hybrid at bit width 1. We emit RLE runs of equal levels.
def_levels(Levels) ->
    Body = iolist_to_binary(
             [<<(varint(N bsl 1))/binary, V:8>> || {N, V} <- runs(Levels)]),
    <<(byte_size(Body)):32/little-signed, Body/binary>>.

runs([]) -> [];
runs([V | Rest]) -> runs(Rest, V, 1, []).
runs([], V, N, Acc) -> lists:reverse([{N, V} | Acc]);
runs([V | Rest], V, N, Acc) -> runs(Rest, V, N + 1, Acc);
runs([W | Rest], V, N, Acc) -> runs(Rest, W, 1, [{N, V} | Acc]).

plain_values(int64, Vs) ->
    iolist_to_binary([<<V:64/little-signed>> || V <- Vs]);
plain_values(double, Vs) ->
    iolist_to_binary([<<V:64/little-float>> || V <- Vs]);
plain_values(_ByteArray, Vs) ->
    iolist_to_binary([<<(byte_size(V)):32/little-signed, V/binary>>
                      || V <- Vs]).

column_chunk({Name, Type, Rep, _Values}, Rows, Offset, PageSize) ->
    Encodings = case Rep of optional -> [0, 3]; required -> [0] end,
    Meta = [{1, i32, physical_type(Type)},
            {2, list, {i32, Encodings}},
            {3, list, {binary, [Name]}},
            {4, i32, 0},                           %% UNCOMPRESSED
            {5, i64, Rows},
            {6, i64, PageSize},                    %% total uncompressed
            {7, i64, PageSize},                    %% total compressed
            {9, i64, Offset}],                     %% data_page_offset
    [{2, i64, Offset}, {3, struct, Meta}].

file_metadata(Cols, Rows, Chunks, Total) ->
    Root = [{4, binary, <<"schema">>}, {5, i32, length(Cols)}],
    Schema = [Root | [schema_element(C) || C <- Cols]],
    RowGroup = [{1, list, {struct, Chunks}},
                {2, i64, Total},
                {3, i64, Rows}],
    [{1, i32, 1},
     {2, list, {struct, Schema}},
     {3, i64, Rows},
     {4, list, {struct, [RowGroup]}},
     {6, binary, <<"nestd_parquet">>}].

schema_element({Name, Type, Rep, _Values}) ->
    Base = [{1, i32, physical_type(Type)},
            {3, i32, case Rep of required -> 0; optional -> 1 end},
            {4, binary, Name}],
    case Type of
        utf8 ->
            %% ConvertedType UTF8 + LogicalType{1: StringType{}}
            Base ++ [{6, i32, 0}, {10, struct, [{1, struct, []}]}];
        _ -> Base
    end.

%% ---- Thrift compact protocol: encode --------------------------------
%% Field = {Id, i32|i64|binary|list|struct, Value};
%% list value = {ElemType, [Value]}.

t_struct(Fields) ->
    Sorted = lists:keysort(1, Fields),
    {Bin, _Last} =
        lists:foldl(
          fun({Id, Type, Value}, {Acc, Last}) ->
                  Delta = Id - Last,
                  Head = case Delta > 0 andalso Delta =< 15 of
                             true -> <<((Delta bsl 4) bor t_type(Type)):8>>;
                             false -> <<(t_type(Type)):8,
                                        (varint(zigzag(Id)))/binary>>
                         end,
                  {<<Acc/binary, Head/binary, (t_value(Type, Value))/binary>>,
                   Id}
          end, {<<>>, 0}, Sorted),
    <<Bin/binary, 0>>.

t_type(i32) -> 5;
t_type(i64) -> 6;
t_type(binary) -> 8;
t_type(list) -> 9;
t_type(struct) -> 12.

t_value(i32, V) -> varint(zigzag(V));
t_value(i64, V) -> varint(zigzag(V));
t_value(binary, V) -> <<(varint(byte_size(V)))/binary, V/binary>>;
t_value(struct, Fields) -> t_struct(Fields);
t_value(list, {ElemType, Items}) ->
    Head = case length(Items) =< 14 of
               true -> <<((length(Items) bsl 4) bor t_type(ElemType)):8>>;
               false -> <<(16#f0 bor t_type(ElemType)):8,
                          (varint(length(Items)))/binary>>
           end,
    iolist_to_binary([Head | [t_value(ElemType, I) || I <- Items]]).

varint(N) when N >= 0, N < 128 -> <<N:8>>;
varint(N) when N >= 128 -> <<((N band 16#7f) bor 16#80):8,
                             (varint(N bsr 7))/binary>>.

zigzag(N) -> (N bsl 1) bxor (N bsr 63).

%% ---- Thrift compact protocol: decode --------------------------------
%% Generic: struct -> #{FieldId => {Type, Value}} with Type in
%% bool|byte|i16|i32|i64|double|binary|list|map|struct; list value is
%% {ElemType, [Value]}, map value is [{K, V}].

d_struct(Bin) -> d_struct(Bin, 0, #{}).

d_struct(<<0, Rest/binary>>, _Last, Acc) -> {Acc, Rest};
d_struct(<<B:8, Rest/binary>>, Last, Acc) ->
    TypeCode = B band 16#0f,
    {Id, Rest1} = case B bsr 4 of
                      0 ->
                          {Raw, R} = d_varint(Rest),
                          {unzigzag(Raw), R};
                      Delta -> {Last + Delta, Rest}
                  end,
    {Value, Rest2} = d_field_value(TypeCode, Rest1),
    d_struct(Rest2, Id, Acc#{Id => Value});
d_struct(<<>>, _Last, _Acc) -> bad(truncated_thrift_struct).

d_field_value(1, Bin) -> {{bool, true}, Bin};
d_field_value(2, Bin) -> {{bool, false}, Bin};
d_field_value(TypeCode, Bin) ->
    {Value, Rest} = d_value(TypeCode, Bin),
    {{d_type_name(TypeCode), Value}, Rest}.

d_type_name(3) -> byte;
d_type_name(4) -> i16;
d_type_name(5) -> i32;
d_type_name(6) -> i64;
d_type_name(7) -> double;
d_type_name(8) -> binary;
d_type_name(9) -> list;
d_type_name(10) -> list;
d_type_name(11) -> map;
d_type_name(12) -> struct;
d_type_name(Other) -> bad({unknown_thrift_type, Other}).

d_value(3, <<V:8/signed, Rest/binary>>) -> {V, Rest};
d_value(Code, Bin) when Code =:= 4; Code =:= 5; Code =:= 6 ->
    {Raw, Rest} = d_varint(Bin),
    {unzigzag(Raw), Rest};
d_value(7, <<V:64/little-float, Rest/binary>>) -> {V, Rest};
d_value(8, Bin) ->
    {Len, Rest} = d_varint(Bin),
    case Rest of
        <<V:Len/binary, Rest2/binary>> -> {V, Rest2};
        _ -> bad(truncated_thrift_binary)
    end;
d_value(Code, <<B:8, Rest/binary>>) when Code =:= 9; Code =:= 10 ->
    ElemCode = B band 16#0f,
    {Size, Rest1} = case B bsr 4 of
                        15 -> d_varint(Rest);
                        N -> {N, Rest}
                    end,
    case Size =< byte_size(Rest1) orelse Size =:= 0 of
        true -> ok;
        false -> bad(thrift_list_too_large)
    end,
    {Items, Rest2} = d_list_items(ElemCode, Size, Rest1, []),
    {{d_elem_name(ElemCode), Items}, Rest2};
d_value(11, Bin) ->
    {Size, Rest} = d_varint(Bin),
    case Size of
        0 -> {[], Rest};
        _ ->
            case Rest of
                <<KV:8, Rest1/binary>> ->
                    {Pairs, Rest2} =
                        d_map_pairs(KV bsr 4, KV band 16#0f, Size, Rest1, []),
                    {Pairs, Rest2};
                _ -> bad(truncated_thrift_map)
            end
    end;
d_value(12, Bin) -> d_struct(Bin);
d_value(Code, _Bin) -> bad({bad_thrift_value, Code}).

d_elem_name(1) -> bool;
d_elem_name(2) -> bool;
d_elem_name(Code) -> d_type_name(Code).

d_list_items(_Code, 0, Bin, Acc) -> {lists:reverse(Acc), Bin};
d_list_items(Code, N, Bin, Acc) when Code =:= 1; Code =:= 2 ->
    case Bin of
        <<B:8, Rest/binary>> ->
            d_list_items(Code, N - 1, Rest, [B =:= 1 | Acc]);
        _ -> bad(truncated_thrift_list)
    end;
d_list_items(Code, N, Bin, Acc) ->
    {Value, Rest} = d_value(Code, Bin),
    d_list_items(Code, N - 1, Rest, [Value | Acc]).

d_map_pairs(_K, _V, 0, Bin, Acc) -> {lists:reverse(Acc), Bin};
d_map_pairs(KCode, VCode, N, Bin, Acc) ->
    {K, Rest1} = d_value(KCode, Bin),
    {V, Rest2} = d_value(VCode, Rest1),
    d_map_pairs(KCode, VCode, N - 1, Rest2, [{K, V} | Acc]).

d_varint(Bin) -> d_varint(Bin, 0, 0).
d_varint(_Bin, _Shift, _Acc) when _Shift > 63 -> bad(thrift_varint_too_long);
d_varint(<<B:8, Rest/binary>>, Shift, Acc) ->
    Acc1 = Acc bor ((B band 16#7f) bsl Shift),
    case B band 16#80 of
        0 -> {Acc1, Rest};
        _ -> d_varint(Rest, Shift + 7, Acc1)
    end;
d_varint(<<>>, _Shift, _Acc) -> bad(truncated_thrift_varint).

unzigzag(N) -> (N bsr 1) bxor -(N band 1).

%% ---- footer / metadata interpretation -------------------------------

parse_footer(Bin) ->
    Size = byte_size(Bin),
    case Size >= 12 andalso binary:part(Bin, 0, 4) =:= <<"PAR1">> andalso
         binary:part(Bin, Size - 4, 4) =:= <<"PAR1">> of
        true -> ok;
        false -> bad(bad_magic)
    end,
    <<FooterLen:32/little-signed>> = binary:part(Bin, Size - 8, 4),
    case FooterLen > 0 andalso FooterLen =< Size - 12 of
        true -> ok;
        false -> bad({bad_footer_length, FooterLen})
    end,
    FooterOffset = Size - 8 - FooterLen,
    FooterBin = binary:part(Bin, FooterOffset, FooterLen),
    {Meta, Rest} = d_struct(FooterBin),
    case Rest of
        <<>> -> ok;
        _ -> bad(trailing_bytes_in_footer)
    end,
    Schema = parse_schema(req_list(Meta, 2)),
    RowGroups = [parse_row_group(RG, Schema)
                 || RG <- req_list(Meta, 4)],
    #{version => req_int(Meta, 1),
      num_rows => req_int(Meta, 3),
      created_by => opt_binary(Meta, 6),
      schema => Schema,
      row_groups => RowGroups,
      footer_len => FooterLen,
      footer_offset => FooterOffset}.

parse_schema([Root | Leaves]) ->
    NumChildren = opt_int(Root, 5, -1),
    case NumChildren =:= length(Leaves) of
        true -> ok;
        false -> bad(schema_child_count_mismatch)
    end,
    [parse_schema_element(E) || E <- Leaves];
parse_schema(_) -> bad(empty_schema).

parse_schema_element(E) ->
    case opt_int(E, 5, 0) of
        0 -> ok;
        _ -> bad(nested_schema_unsupported)
    end,
    Type = type_atom(req_int(E, 1)),
    Converted = opt_int(E, 6, none),
    LogicalString = case maps:get(10, E, none) of
                        {struct, Logical} -> maps:is_key(1, Logical);
                        _ -> false
                    end,
    ColType = case {Type, Converted, LogicalString} of
                  {byte_array, 0, _} -> utf8;
                  {byte_array, _, true} -> utf8;
                  _ -> Type
              end,
    #{name => req_binary(E, 4),
      type => ColType,
      physical_type => Type,
      repetition => repetition_atom(req_int(E, 3)),
      converted_type => Converted}.

type_atom(0) -> boolean;
type_atom(1) -> int32;
type_atom(2) -> int64;
type_atom(3) -> int96;
type_atom(4) -> float;
type_atom(5) -> double;
type_atom(6) -> byte_array;
type_atom(7) -> fixed_len_byte_array;
type_atom(N) -> bad({unknown_physical_type, N}).

repetition_atom(0) -> required;
repetition_atom(1) -> optional;
repetition_atom(2) -> repeated;
repetition_atom(N) -> bad({unknown_repetition_type, N}).

parse_row_group(RG, Schema) ->
    Chunks = req_list(RG, 1),
    case length(Chunks) =:= length(Schema) of
        true -> ok;
        false -> bad(row_group_column_count_mismatch)
    end,
    Columns = [parse_column_chunk(C, S)
               || {C, S} <- lists:zip(Chunks, Schema)],
    #{num_rows => req_int(RG, 3),
      total_byte_size => req_int(RG, 2),
      columns => Columns}.

parse_column_chunk(Chunk, SchemaCol) ->
    Meta = case maps:get(3, Chunk, none) of
               {struct, M} -> M;
               _ -> bad(missing_column_metadata)
           end,
    Path = req_list(Meta, 3),
    Name = maps:get(name, SchemaCol),
    case Path =:= [Name] of
        true -> ok;
        false -> bad({column_path_mismatch, Path, Name})
    end,
    Type = type_atom(req_int(Meta, 1)),
    case Type =:= maps:get(physical_type, SchemaCol) of
        true -> ok;
        false -> bad(column_type_mismatch)
    end,
    #{name => Name,
      type => maps:get(type, SchemaCol),
      repetition => maps:get(repetition, SchemaCol),
      encodings => req_list(Meta, 2),
      codec => req_int(Meta, 4),
      num_values => req_int(Meta, 5),
      total_uncompressed_size => req_int(Meta, 6),
      total_compressed_size => req_int(Meta, 7),
      data_page_offset => req_int(Meta, 9)}.

req_int(Map, Id) ->
    case maps:get(Id, Map, none) of
        {T, V} when (T =:= i32 orelse T =:= i64 orelse T =:= i16),
                    is_integer(V) -> V;
        _ -> bad({missing_or_bad_field, Id})
    end.

opt_int(Map, Id, Default) ->
    case maps:get(Id, Map, none) of
        none -> Default;
        {T, V} when (T =:= i32 orelse T =:= i64 orelse T =:= i16),
                    is_integer(V) -> V;
        _ -> bad({bad_field, Id})
    end.

req_binary(Map, Id) ->
    case maps:get(Id, Map, none) of
        {binary, V} -> V;
        _ -> bad({missing_or_bad_field, Id})
    end.

opt_binary(Map, Id) ->
    case maps:get(Id, Map, none) of
        none -> none;
        {binary, V} -> V;
        _ -> bad({bad_field, Id})
    end.

req_list(Map, Id) ->
    case maps:get(Id, Map, none) of
        {list, {_ElemType, Items}} -> Items;
        _ -> bad({missing_or_bad_field, Id})
    end.

%% ---- reader ---------------------------------------------------------

decode_file(Bin) ->
    Meta = parse_footer(Bin),
    Schema = maps:get(schema, Meta),
    [check_supported(C) || C <- Schema],
    RowGroups = maps:get(row_groups, Meta),
    TotalRows = lists:sum([maps:get(num_rows, RG) || RG <- RowGroups]),
    case TotalRows =:= maps:get(num_rows, Meta) of
        true -> ok;
        false -> bad(row_count_mismatch)
    end,
    FooterOffset = maps:get(footer_offset, Meta),
    PerGroup = [[decode_chunk(Bin, Col, maps:get(num_rows, RG),
                                FooterOffset)
                 || Col <- maps:get(columns, RG)] || RG <- RowGroups],
    Columns = [begin
                   Values = lists:append(
                              [lists:nth(I, Group) || Group <- PerGroup]),
                   {maps:get(name, S), maps:get(type, S),
                    maps:get(repetition, S), Values}
               end || {I, S} <- lists:enumerate(Schema)],
    #{num_rows => TotalRows, columns => Columns, metadata => Meta}.

check_supported(#{type := Type, repetition := Rep}) ->
    case lists:member(Type, [int64, double, byte_array, utf8]) of
        true -> ok;
        false -> bad({unsupported_type, Type})
    end,
    case Rep of
        repeated -> bad(repeated_columns_unsupported);
        _ -> ok
    end.

decode_chunk(Bin, Col, NumRows, FooterOffset) ->
    case maps:get(codec, Col) of
        0 -> ok;
        Codec -> bad({unsupported_codec, Codec})
    end,
    case [E || E <- maps:get(encodings, Col), E =/= 0, E =/= 3] of
        [] -> ok;
        [E | _] -> bad({unsupported_encoding, E})
    end,
    case maps:get(num_values, Col) =:= NumRows of
        true -> ok;
        false -> bad(column_value_count_mismatch)
    end,
    Start = maps:get(data_page_offset, Col),
    ChunkEnd = Start + maps:get(total_compressed_size, Col),
    case Start >= 4 andalso ChunkEnd =< FooterOffset andalso
         maps:get(total_compressed_size, Col) >= 0 of
        true -> ok;
        false -> bad(column_chunk_out_of_bounds)
    end,
    decode_pages(Bin, Col, Start, ChunkEnd, NumRows, []).

decode_pages(_Bin, _Col, ChunkEnd, ChunkEnd, 0, Acc) ->
    lists:append(lists:reverse(Acc));
decode_pages(Bin, Col, Offset, ChunkEnd, Remaining, Acc)
  when Remaining >= 0, Offset < ChunkEnd ->
    {Values, NextOffset} = decode_page(Bin, Col, Offset, ChunkEnd),
    case length(Values) =< Remaining of
        true -> ok;
        false -> bad(page_value_count_overflow)
    end,
    decode_pages(Bin, Col, NextOffset, ChunkEnd,
                 Remaining - length(Values), [Values | Acc]);
decode_pages(_Bin, _Col, _Offset, _ChunkEnd, _Remaining, _Acc) ->
    bad(truncated_column_chunk).

decode_page(Bin, Col, Offset, ChunkEnd) ->
    HeaderBin = binary:part(Bin, Offset, ChunkEnd - Offset),
    {Header, Rest} = d_struct(HeaderBin),
    HeaderLen = byte_size(HeaderBin) - byte_size(Rest),
    case req_int(Header, 1) of
        0 -> ok;
        PageType -> bad({unsupported_page_type, PageType})
    end,
    Uncompressed = req_int(Header, 2),
    Compressed = req_int(Header, 3),
    case Uncompressed =:= Compressed andalso Compressed >= 0 andalso
         Offset + HeaderLen + Compressed =< ChunkEnd of
        true -> ok;
        false -> bad(bad_page_size)
    end,
    Data = binary:part(Bin, Offset + HeaderLen, Compressed),
    case maps:get(4, Header, none) of
        none -> ok;
        {i32, Crc} ->
            case erlang:crc32(Data) =:= (Crc band 16#ffffffff) of
                true -> ok;
                false -> bad(page_crc_mismatch)
            end;
        _ -> bad(bad_page_crc_field)
    end,
    DataHeader = case maps:get(5, Header, none) of
                     {struct, DH} -> DH;
                     _ -> bad(missing_data_page_header)
                 end,
    NumValues = req_int(DataHeader, 1),
    case NumValues >= 0 of
        true -> ok;
        false -> bad(bad_page_value_count)
    end,
    case req_int(DataHeader, 2) of
        0 -> ok;
        Enc -> bad({unsupported_page_encoding, Enc})
    end,
    case {req_int(DataHeader, 3), req_int(DataHeader, 4)} of
        {3, 3} -> ok;
        _ -> bad(unsupported_level_encoding)
    end,
    Values = decode_page_values(maps:get(type, Col),
                                maps:get(repetition, Col),
                                NumValues, Data),
    {Values, Offset + HeaderLen + Compressed}.

decode_page_values(Type, required, NumValues, Data) ->
    {Values, Rest} = plain_decode(Type, NumValues, Data, []),
    case Rest of
        <<>> -> Values;
        _ -> bad(trailing_bytes_in_page)
    end;
decode_page_values(Type, optional, NumValues, Data) ->
    {Levels, ValuesBin} =
        case Data of
            <<Len:32/little-signed, AfterLen/binary>>
              when Len >= 0, Len =< byte_size(AfterLen) ->
                <<LevelBin:Len/binary, VBin/binary>> = AfterLen,
                {rle_decode(LevelBin, NumValues), VBin};
            _ -> bad(bad_definition_level_length)
        end,
    Present = length([1 || L <- Levels, L =:= 1]),
    {PresentValues, Rest} = plain_decode(Type, Present, ValuesBin, []),
    case Rest of
        <<>> -> ok;
        _ -> bad(trailing_bytes_in_page)
    end,
    merge_nulls(Levels, PresentValues).

merge_nulls([], []) -> [];
merge_nulls([0 | Levels], Values) -> [null | merge_nulls(Levels, Values)];
merge_nulls([1 | Levels], [V | Values]) -> [V | merge_nulls(Levels, Values)].

plain_decode(_Type, 0, Bin, Acc) -> {lists:reverse(Acc), Bin};
plain_decode(int64, N, <<V:64/little-signed, Rest/binary>>, Acc) ->
    plain_decode(int64, N - 1, Rest, [V | Acc]);
plain_decode(double, N, <<V:64/little-float, Rest/binary>>, Acc) ->
    plain_decode(double, N - 1, Rest, [V | Acc]);
plain_decode(Type, N, <<Len:32/little-signed, Rest/binary>>, Acc)
  when Type =:= byte_array; Type =:= utf8 ->
    case Rest of
        <<V:Len/binary, Rest2/binary>> when Len >= 0 ->
            case Type of
                utf8 ->
                    case unicode:characters_to_binary(V) of
                        V -> ok;
                        _ -> bad(invalid_utf8_value)
                    end;
                byte_array -> ok
            end,
            plain_decode(Type, N - 1, Rest2, [V | Acc]);
        _ -> bad(bad_byte_array_length)
    end;
plain_decode(_Type, _N, _Bin, _Acc) -> bad(truncated_plain_values).

%% RLE/bit-packed hybrid at bit width 1 (definition levels).
%% Must consume the whole buffer; a final bit-packed run may pad
%% past Count with extra bits, an RLE run may not overrun.
rle_decode(Bin, Count) -> rle_decode(Bin, Count, []).

rle_decode(<<>>, 0, Acc) -> lists:append(lists:reverse(Acc));
rle_decode(<<>>, _Remaining, _Acc) -> bad(truncated_rle_levels);
rle_decode(_Bin, 0, _Acc) -> bad(trailing_rle_level_bytes);
rle_decode(Bin, Remaining, Acc) ->
    {Header, Rest} = d_varint(Bin),
    case Header band 1 of
        0 ->
            RunLen = Header bsr 1,
            case RunLen > 0 andalso RunLen =< Remaining of
                true -> ok;
                false -> bad(bad_rle_run_length)
            end,
            case Rest of
                <<V:8, Rest2/binary>> when V =:= 0; V =:= 1 ->
                    rle_decode(Rest2, Remaining - RunLen,
                               [lists:duplicate(RunLen, V) | Acc]);
                _ -> bad(bad_rle_level_value)
            end;
        1 ->
            Groups = Header bsr 1,
            Total = Groups * 8,
            case Groups > 0 andalso Total =< Remaining + 7 of
                true -> ok;
                false -> bad(bad_bitpacked_run_length)
            end,
            case Rest of
                <<Packed:Groups/binary, Rest2/binary>> ->
                    Bits = [bit_at(Packed, I) || I <- lists:seq(0, Total - 1)],
                    Take = min(Total, Remaining),
                    rle_decode(Rest2, Remaining - Take,
                               [lists:sublist(Bits, Take) | Acc]);
                _ -> bad(truncated_bitpacked_levels)
            end
    end.

bit_at(Packed, I) ->
    Byte = binary:at(Packed, I div 8),
    (Byte bsr (I rem 8)) band 1.
