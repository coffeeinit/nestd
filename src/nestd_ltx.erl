%% SQLite WAL parser + own page-snapshot format (zlib + SHA-256)
%% + LTX v3 byte-format encode/decode (see encode_v3/2 below).
%% WAL: 32-byte header, frames of 24-byte header + page.
%% Frame checksum chain verified per SQLite WAL spec.
-module(nestd_ltx).
-export([parse_wal/1, encode_pages/1, decode_pages/1, compact/1,
         compact_levels/1, promote/2, encode_level/2, decode_level/1,
         encode_v3/1, encode_v3/2, decode_v3/1, header_v3/1,
         lock_page/1, crc64/1, crc64/2,
         lz4_compress/1, lz4_decompress/1, lz4_decompress/2]).

parse_wal(Bin) ->
    try parse_wal_impl(Bin)
    catch throw:bad_wal_magic -> {error, bad_wal} end.

parse_wal_impl(<<Header24:24/binary, C1:32, C2:32, Rest/binary>>) ->
    <<Magic:32, _Ver:32, PageSize:32, _Ckpt:32, Salt1:32, Salt2:32>> = Header24,
    BigEndian = (Magic =:= 16#377f0682),
    case (Magic =:= 16#377f0682) orelse (Magic =:= 16#377f0683) of
        false -> throw(bad_wal_magic);
        true -> ok
    end,
    {S1, S2} = wal_checksum(Header24, 0, 0, BigEndian),
    HeaderOk = (S1 =:= C1) andalso (S2 =:= C2),
    Frames = frames(Rest, PageSize, Salt1, Salt2, C1, C2, BigEndian, []),
    {ok, #{page_size => PageSize, header_checksum_ok => HeaderOk, frames => Frames}};
parse_wal_impl(_) -> {error, bad_wal}.

frames(Bin, PageSize, Salt1, Salt2, PC1, PC2, BE, Acc)
  when byte_size(Bin) >= 24 + PageSize ->
    <<Pgno:32, Commit:32, Salt1:32, Salt2:32, C1:32, C2:32,
      Page:PageSize/binary, Rest/binary>> = Bin,
    %% checksum covers first 8 bytes of frame header, then page data
    {H1, H2} = wal_checksum(<<Pgno:32, Commit:32>>, PC1, PC2, BE),
    {F1, F2} = wal_checksum(Page, H1, H2, BE),
    Frame = #{pgno => Pgno, commit => Commit, page => Page,
              checksum_ok => (F1 =:= C1) andalso (F2 =:= C2)},
    frames(Rest, PageSize, Salt1, Salt2, C1, C2, BE, [Frame | Acc]);
frames(_Rest, _PS, _S1, _S2, _C1, _C2, _BE, Acc) -> lists:reverse(Acc).

%% SQLite WAL checksum: s1 += x[i] + s2; s2 += x[i+1] + s1 (u32 words).
wal_checksum(Bin, S1, S2, BE) -> wal_checksum(Bin, S1, S2, BE, 0).
wal_checksum(<<>>, S1, S2, _BE, _I) -> {S1 band 16#ffffffff, S2 band 16#ffffffff};
wal_checksum(<<X:32, Y:32, Rest/binary>>, S1, S2, true, I) ->
    A = (S1 + X + S2) band 16#ffffffff,
    B = (S2 + Y + A) band 16#ffffffff,
    wal_checksum(Rest, A, B, true, I + 2);
wal_checksum(<<X:32/little, Y:32/little, Rest/binary>>, S1, S2, false, I) ->
    A = (S1 + X + S2) band 16#ffffffff,
    B = (S2 + Y + A) band 16#ffffffff,
    wal_checksum(Rest, A, B, false, I + 2).

%% Own snapshot format NST1: count, then per page pgno/len/sha256/zlib data.
encode_pages(Pages) ->
    Body = << <<Pgno:32, (byte_size(C)):32, (crypto:hash(sha256, Data))/binary,
                C/binary>>
              || {Pgno, Data} <- Pages, C <- [zlib:compress(Data)] >>,
    <<"NST1", (length(Pages)):32, Body/binary>>.

decode_pages(<<"NST1", Count:32, Rest/binary>>) ->
    decode_pages(Rest, Count, []);
decode_pages(_) -> {error, bad_pages_file}.
decode_pages(_Rest, 0, Acc) -> {ok, lists:reverse(Acc)};
decode_pages(<<Pgno:32, Len:32, Sha:32/binary, C:Len/binary, Rest/binary>>,
             N, Acc) when N > 0 ->
    try zlib:uncompress(C) of
        Data ->
            case crypto:hash(sha256, Data) of
                Sha -> decode_pages(Rest, N - 1, [{Pgno, Data} | Acc]);
                _ -> {error, {page_checksum_mismatch, Pgno}}
            end
    catch _:_ -> {error, {corrupt_page, Pgno}}
    end;
decode_pages(_, _, _) -> {error, truncated_pages_file}.

%% Compaction: list of page-lists oldest..newest, latest page wins.
compact(PageLists) ->
    M = lists:foldl(fun(Pages, Acc) ->
            lists:foldl(fun({Pgno, Data}, A) -> A#{Pgno => Data} end, Acc, Pages)
        end, #{}, PageLists),
    lists:sort(maps:to_list(M)).

%% --- Compaction levels (L0 -> L1 -> ...) ---
%% A level is a list of page-lists (files) oldest..newest.
%% compact_levels/1 takes [{Level, PageLists}] and returns
%% [{Level, MergedPages}] with every level's files merged
%% latest-page-wins; promote/2 folds L0 files into the existing
%% L1 pages, producing the new L1 and an empty L0. In level
%% compaction an empty page binary is a tombstone (page deleted).
%% encode_level/2 tags the NST1 page format with its level
%% ("NSTL" header) so stored files self-describe their level.

compact_levels(Levels) ->
    [{Level, merge_pages(PageLists)} || {Level, PageLists} <- Levels].

promote(L0PageLists, L1Pages) ->
    {merge_pages([L1Pages | L0PageLists]), []}.

merge_pages(PageLists) ->
    M = lists:foldl(fun(Pages, Acc) ->
            lists:foldl(fun({Pgno, <<>>}, A) -> maps:remove(Pgno, A);
                           ({Pgno, Data}, A) -> A#{Pgno => Data}
                        end, Acc, Pages)
        end, #{}, PageLists),
    lists:sort(maps:to_list(M)).

encode_level(Level, Pages) ->
    <<"NSTL", Level:32, (encode_pages(Pages))/binary>>.

decode_level(<<"NSTL", Level:32, Rest/binary>>) ->
    case decode_pages(Rest) of
        {ok, Pages} -> {ok, Level, Pages};
        E -> E
    end;
decode_level(_) -> {error, bad_level_file}.

%% =====================================================================
%% LTX v3 byte format (clean-room implementation of the generic
%% layout: fixed header, compressed page blocks, varint index,
%% checksum trailer). All integers big-endian unless noted.
%%
%% Header, 100 bytes:
%%   0   4  magic "LTX1"
%%   4   4  flags u32 (bit0: some page LZ4; bit1: post-apply
%%          checksum is over this file's pages, verifiable on decode;
%%          other bits caller-defined)
%%   8   4  page size u32
%%   12  4  commit u32 (database size in pages after apply)
%%   16  8  min TXID u64
%%   24  8  max TXID u64
%%   32  8  timestamp ms u64
%%   40  8  pre-apply checksum u64 (CRC-64-ISO of prior state,
%%          caller-supplied; 0 when unknown)
%%   48  8  WAL offset u64
%%   56  8  WAL size u64
%%   64  4  WAL salt-1 u32
%%   68  4  WAL salt-2 u32
%%   72  8  node id u64
%%   80 20  reserved, zero
%% Page blocks: sequence of {pgno u32, flags u16, data}; flags
%% bit0 set = data is one LZ4 block decompressing to page size,
%% clear = raw page-size bytes. Ended by a zero header (6 bytes).
%% The SQLite lock page (pending-byte page) is never stored.
%% Index: per page, uvarints {pgno, block offset, block size
%% (header+data)}, then index size u64 (bytes of index only).
%% Trailer, 16 bytes: post-apply checksum u64, then file checksum
%% u64 = CRC-64-ISO of every byte before the trailer.
%% =====================================================================

-define(LTX_HEADER_SIZE, 100).
-define(LTX_FLAG_LZ4, 1).
-define(LTX_FLAG_POST_PAGES, 2).

%% SQLite pending-byte lock page for a page size; never replicated.
lock_page(PageSize) when is_integer(PageSize), PageSize > 0 ->
    (16#40000000 div PageSize) + 1.

encode_v3(Pages) -> encode_v3(Pages, #{}).

%% encode_v3([{Pgno, Page}], Opts) -> {ok, Binary} | {error, _}
%% Opts: page_size, commit, min_txid, max_txid, timestamp_ms,
%% pre_apply_checksum, post_apply_checksum, wal_offset, wal_size,
%% wal_salt1, wal_salt2, node_id, flags. Pages must be exactly
%% page_size bytes; duplicate pgno: last wins; lock page skipped.
%% Without post_apply_checksum it is computed over the stored
%% pages (sorted <<Pgno:32, Page>> records) and flagged verifiable.
encode_v3(Pages, Opts) when is_list(Pages), is_map(Opts) ->
    PageSize = maps:get(page_size, Opts,
                        case Pages of
                            [{_, P} | _] -> byte_size(P);
                            [] -> 4096
                        end),
    case valid_page_size(PageSize) of
        false -> {error, {bad_page_size, PageSize}};
        true -> encode_v3_checked(Pages, Opts, PageSize)
    end.

valid_page_size(N) ->
    is_integer(N) andalso N >= 512 andalso N =< 65536 andalso
        (N band (N - 1)) =:= 0.

encode_v3_checked(Pages, Opts, PageSize) ->
    Lock = lock_page(PageSize),
    Dedup = lists:foldl(fun({Pgno, _}, Acc) when Pgno =:= Lock -> Acc;
                           ({Pgno, Data}, Acc) -> Acc#{Pgno => Data}
                        end, #{}, Pages),
    Sorted = lists:sort(maps:to_list(Dedup)),
    Bad = [{Pgno, byte_size(Data)} || {Pgno, Data} <- Sorted,
                                       byte_size(Data) =/= PageSize],
    MinTx = maps:get(min_txid, Opts, 1),
    MaxTx = maps:get(max_txid, Opts, MinTx),
    case {Bad, MinTx =< MaxTx} of
        {[_ | _], _} -> {error, {bad_page_sizes, Bad, PageSize}};
        {_, false} -> {error, {bad_txid_range, MinTx, MaxTx}};
        {[], true} -> encode_v3_build(Sorted, Opts, PageSize, MinTx, MaxTx)
    end.

encode_v3_build(Sorted, Opts, PageSize, MinTx, MaxTx) ->
    Blocks = [page_block(Pgno, Data) || {Pgno, Data} <- Sorted],
    AnyLz4 = lists:any(fun({_, F, _}) -> F band ?LTX_FLAG_LZ4 =/= 0 end,
                       Blocks),
    {Post, PostFlag} =
        case maps:find(post_apply_checksum, Opts) of
            {ok, V} -> {V, 0};
            error -> {pages_checksum(Sorted), ?LTX_FLAG_POST_PAGES}
        end,
    Flags = (maps:get(flags, Opts, 0) band (bnot 3)) bor
            (case AnyLz4 of true -> ?LTX_FLAG_LZ4; false -> 0 end) bor
            PostFlag,
    Commit = maps:get(commit, Opts,
                      case Sorted of
                          [] -> 0;
                          _ -> element(1, lists:last(Sorted))
                      end),
    Header = <<"LTX1", Flags:32, PageSize:32, Commit:32,
               MinTx:64, MaxTx:64,
               (maps:get(timestamp_ms, Opts,
                         erlang:system_time(millisecond))):64,
               (maps:get(pre_apply_checksum, Opts, 0)):64,
               (maps:get(wal_offset, Opts, 0)):64,
               (maps:get(wal_size, Opts, 0)):64,
               (maps:get(wal_salt1, Opts, 0)):32,
               (maps:get(wal_salt2, Opts, 0)):32,
               (maps:get(node_id, Opts, 0)):64,
               0:160>>,
    {BlockBin, IndexEntries} = layout_blocks(Blocks, ?LTX_HEADER_SIZE),
    Index = iolist_to_binary(
              [[uvarint(Pgno), uvarint(Off), uvarint(Size)]
               || {Pgno, Off, Size} <- IndexEntries]),
    Body = <<Header/binary, BlockBin/binary, 0:48,
             Index/binary, (byte_size(Index)):64>>,
    {ok, <<Body/binary, Post:64, (crc64(Body)):64>>}.

page_block(Pgno, Data) ->
    Compressed = lz4_compress(Data),
    case byte_size(Compressed) < byte_size(Data) of
        true -> {Pgno, ?LTX_FLAG_LZ4, Compressed};
        false -> {Pgno, 0, Data}
    end.

layout_blocks(Blocks, Offset) -> layout_blocks(Blocks, Offset, [], []).

layout_blocks([], _Offset, BinAcc, IdxAcc) ->
    {iolist_to_binary(lists:reverse(BinAcc)), lists:reverse(IdxAcc)};
layout_blocks([{Pgno, Flags, Data} | Rest], Offset, BinAcc, IdxAcc) ->
    Block = <<Pgno:32, Flags:16, Data/binary>>,
    layout_blocks(Rest, Offset + byte_size(Block), [Block | BinAcc],
                  [{Pgno, Offset, byte_size(Block)} | IdxAcc]).

pages_checksum(Sorted) ->
    lists:foldl(fun({Pgno, Data}, Acc) ->
                    crc64(<<Pgno:32, Data/binary>>, Acc)
                end, 0, Sorted).

%% header_v3(Binary) -> {ok, HeaderMap} | {error, _}
%% Parses the fixed header only; does not verify checksums.
header_v3(<<"LTX1", Flags:32, PageSize:32, Commit:32,
            MinTx:64, MaxTx:64, Ts:64, Pre:64,
            WalOff:64, WalSize:64, Salt1:32, Salt2:32,
            NodeId:64, _Reserved:160, _/binary>>) ->
    {ok, #{flags => Flags, page_size => PageSize, commit => Commit,
           min_txid => MinTx, max_txid => MaxTx, timestamp_ms => Ts,
           pre_apply_checksum => Pre, wal_offset => WalOff,
           wal_size => WalSize, wal_salt1 => Salt1, wal_salt2 => Salt2,
           node_id => NodeId}};
header_v3(<<_:100/binary, _/binary>>) -> {error, bad_magic};
header_v3(_) -> {error, truncated}.

%% decode_v3(Binary) ->
%%   {ok, #{header => H, pages => [{Pgno, Page}],
%%          post_apply_checksum => Post, file_checksum => FileCrc}}
%%   | {error, Reason}
%% Verifies file checksum, index/block agreement, page sizes and,
%% when flagged, the post-apply pages checksum. Lock page entries
%% in a foreign file are skipped, never returned.
decode_v3(Bin) when is_binary(Bin), byte_size(Bin) >= 130 ->
    Size = byte_size(Bin),
    <<Body:(Size - 16)/binary, Post:64, FileCrc:64>> = Bin,
    case crc64(Body) of
        FileCrc -> decode_v3_body(Bin, Body, Post, FileCrc);
        Actual -> {error, {file_checksum_mismatch, FileCrc, Actual}}
    end;
decode_v3(Bin) when is_binary(Bin) -> {error, truncated};
decode_v3(_) -> {error, not_binary}.

decode_v3_body(Bin, Body, Post, FileCrc) ->
    case header_v3(Bin) of
        {error, _} = E -> E;
        {ok, H = #{page_size := PageSize}} ->
            case valid_page_size(PageSize) of
                false -> {error, {bad_page_size, PageSize}};
                true -> decode_v3_index(Bin, Body, H, Post, FileCrc)
            end
    end.

decode_v3_index(Bin, Body, H, Post, FileCrc) ->
    BodySize = byte_size(Body),
    <<_:(BodySize - 8)/binary, IndexSize:64>> = Body,
    IndexStart = BodySize - 8 - IndexSize,
    if IndexSize < 0 orelse IndexStart < ?LTX_HEADER_SIZE + 6 ->
            {error, {bad_index_size, IndexSize}};
       true ->
            IndexBin = binary:part(Body, IndexStart, IndexSize),
            case parse_index(IndexBin, []) of
                {ok, Entries} ->
                    decode_v3_pages(Bin, IndexStart, Entries, H,
                                    Post, FileCrc);
                {error, _} = E -> E
            end
    end.

parse_index(<<>>, Acc) -> {ok, lists:reverse(Acc)};
parse_index(Bin, Acc) ->
    case read_uvarint(Bin) of
        {ok, Pgno, R1} ->
            case read_uvarint(R1) of
                {ok, Off, R2} ->
                    case read_uvarint(R2) of
                        {ok, Sz, R3} ->
                            parse_index(R3, [{Pgno, Off, Sz} | Acc]);
                        E -> E
                    end;
                E -> E
            end;
        E -> E
    end.

decode_v3_pages(Bin, IndexStart, Entries, H, Post, FileCrc) ->
    PageSize = maps:get(page_size, H),
    Lock = lock_page(PageSize),
    %% Blocks must tile [100, IndexStart-6) contiguously, in index
    %% order, followed by the 6-byte zero terminator.
    TerminatorAt = IndexStart - 6,
    case binary:part(Bin, TerminatorAt, 6) of
        <<0:48>> ->
            case extract_pages(Bin, Entries, ?LTX_HEADER_SIZE,
                               TerminatorAt, PageSize, []) of
                {ok, AllPages} ->
                    Pages = [{P, D} || {P, D} <- AllPages, P =/= Lock],
                    verify_post(H, AllPages, Pages, Post, FileCrc);
                {error, _} = E -> E
            end;
        _ -> {error, missing_page_terminator}
    end.

verify_post(H, AllPages, Pages, Post, FileCrc) ->
    Flagged = maps:get(flags, H) band ?LTX_FLAG_POST_PAGES =/= 0,
    SortedAll = lists:sort(AllPages),
    case Flagged andalso pages_checksum(SortedAll) =/= Post of
        true -> {error, {post_apply_checksum_mismatch, Post,
                         pages_checksum(SortedAll)}};
        false -> {ok, #{header => H, pages => Pages,
                        post_apply_checksum => Post,
                        file_checksum => FileCrc}}
    end.

extract_pages(_Bin, [], ExpectedOff, TerminatorAt, _PS, Acc)
  when ExpectedOff =:= TerminatorAt ->
    {ok, lists:reverse(Acc)};
extract_pages(_Bin, [], ExpectedOff, TerminatorAt, _PS, _Acc) ->
    {error, {page_blocks_gap, ExpectedOff, TerminatorAt}};
extract_pages(Bin, [{Pgno, Off, Size} | Rest], Off, TerminatorAt,
              PageSize, Acc) when Size >= 6, Off + Size =< TerminatorAt ->
    <<_:Off/binary, HdrPgno:32, Flags:16, Data:(Size - 6)/binary,
      _/binary>> = Bin,
    case HdrPgno =:= Pgno of
        false -> {error, {page_block_mismatch, Pgno, HdrPgno}};
        true ->
            case page_data(Flags, Data, PageSize) of
                {ok, Page} ->
                    extract_pages(Bin, Rest, Off + Size, TerminatorAt,
                                  PageSize, [{Pgno, Page} | Acc]);
                {error, _} = E -> E
            end
    end;
extract_pages(_Bin, [{Pgno, Off, Size} | _], ExpectedOff,
              _TerminatorAt, _PS, _Acc) ->
    {error, {page_block_mismatch, Pgno, {offset, Off, ExpectedOff},
             {size, Size}}}.

page_data(Flags, Data, PageSize) when Flags band ?LTX_FLAG_LZ4 =/= 0 ->
    case lz4_decompress(Data, PageSize) of
        {ok, Page} -> {ok, Page};
        {error, R} -> {error, {lz4, R}}
    end;
page_data(_Flags, Data, PageSize) when byte_size(Data) =:= PageSize ->
    {ok, Data};
page_data(_Flags, Data, PageSize) ->
    {error, {bad_raw_page_size, byte_size(Data), PageSize}}.

%% --- uvarint (unsigned LEB128) ---

uvarint(N) when N < 128 -> <<N>>;
uvarint(N) -> <<(N band 127 bor 128), (uvarint(N bsr 7))/binary>>.

read_uvarint(Bin) -> read_uvarint(Bin, 0, 0).

read_uvarint(<<B, Rest/binary>>, Shift, Acc) when Shift < 64 ->
    Acc2 = Acc bor ((B band 127) bsl Shift),
    case B band 128 of
        0 -> {ok, Acc2, Rest};
        _ -> read_uvarint(Rest, Shift + 7, Acc2)
    end;
read_uvarint(_, _, _) -> {error, bad_varint}.

%% --- CRC-64-ISO (HDLC): reflected poly 16#D800000000000000,
%% init/xorout all-ones. Check: crc64(<<"123456789">>) =
%% 16#B90956C775A41001. crc64/2 chains a previous finalised value.

crc64(Data) -> crc64(Data, 0).

crc64(Data, Prev) when is_binary(Data) ->
    Table = crc64_table(),
    Init = Prev bxor 16#ffffffffffffffff,
    Final = crc64_bytes(Data, Init, Table),
    Final bxor 16#ffffffffffffffff.

crc64_bytes(<<>>, Crc, _Table) -> Crc;
crc64_bytes(<<B, Rest/binary>>, Crc, Table) ->
    Idx = (Crc bxor B) band 16#ff,
    crc64_bytes(Rest, (Crc bsr 8) bxor element(Idx + 1, Table), Table).

crc64_table() ->
    case persistent_term:get({?MODULE, crc64_table}, undefined) of
        undefined ->
            Table = list_to_tuple([crc64_entry(N)
                                   || N <- lists:seq(0, 255)]),
            persistent_term:put({?MODULE, crc64_table}, Table),
            Table;
        Table -> Table
    end.

crc64_entry(N) -> crc64_entry(N, 8).

crc64_entry(Crc, 0) -> Crc;
crc64_entry(Crc, K) ->
    Next = case Crc band 1 of
               1 -> (Crc bsr 1) bxor 16#d800000000000000;
               0 -> Crc bsr 1
           end,
    crc64_entry(Next, K - 1).

%% --- LZ4 block codec (raw block format, no frame) ---
%% Sequence: token (literal-len high nibble, match-len-4 low
%% nibble), extended length bytes (255-continued), literals,
%% offset u16 little-endian, extended match length. The block
%% ends with a literals-only sequence. Compressor is a greedy
%% hash-table matcher; matches never start in the last 12 bytes
%% and never end in the last 5, per the block format rules.

lz4_compress(Bin) when is_binary(Bin), byte_size(Bin) < 13 ->
    iolist_to_binary(lz4_literal_seq(Bin));
lz4_compress(Bin) when is_binary(Bin) ->
    iolist_to_binary(lz4_scan(Bin, byte_size(Bin), 0, 0, #{}, [])).

lz4_literal_seq(Literals) ->
    Len = byte_size(Literals),
    [<<(min(Len, 15)):4, 0:4>>, lz4_ext_len(Len - 15), Literals].

lz4_ext_len(N) when N < 0 -> [];
lz4_ext_len(N) when N < 255 -> [<<N>>];
lz4_ext_len(N) -> [<<255>> | lz4_ext_len(N - 255)].

lz4_scan(Bin, N, Pos, Anchor, _Table, Acc) when Pos > N - 12 ->
    lists:reverse([lz4_literal_seq(binary:part(Bin, Anchor, N - Anchor))
                   | Acc]);
lz4_scan(Bin, N, Pos, Anchor, Table, Acc) ->
    Hash = lz4_hash(binary:part(Bin, Pos, 4)),
    Candidate = maps:get(Hash, Table, none),
    Table2 = Table#{Hash => Pos},
    case Candidate =/= none andalso Pos - Candidate =< 65535 andalso
         binary:part(Bin, Candidate, 4) =:= binary:part(Bin, Pos, 4) of
        false ->
            lz4_scan(Bin, N, Pos + 1, Anchor, Table2, Acc);
        true ->
            MaxMatch = (N - 5) - Pos,
            MatchLen = lz4_match_len(Bin, Candidate + 4, Pos + 4, 4,
                                     MaxMatch),
            Literals = binary:part(Bin, Anchor, Pos - Anchor),
            Seq = lz4_match_seq(Literals, Pos - Candidate, MatchLen),
            NewPos = Pos + MatchLen,
            lz4_scan(Bin, N, NewPos, NewPos, Table2, [Seq | Acc])
    end.

lz4_hash(<<V:32/little>>) ->
    ((V * 2654435761) band 16#ffffffff) bsr 20.

lz4_match_len(_Bin, _A, _B, Len, Max) when Len >= Max -> Max;
lz4_match_len(Bin, A, B, Len, Max) ->
    case binary:at(Bin, A) =:= binary:at(Bin, B) of
        true -> lz4_match_len(Bin, A + 1, B + 1, Len + 1, Max);
        false -> Len
    end.

lz4_match_seq(Literals, Offset, MatchLen) ->
    LitLen = byte_size(Literals),
    MatchCode = MatchLen - 4,
    [<<(min(LitLen, 15)):4, (min(MatchCode, 15)):4>>,
     lz4_ext_len(LitLen - 15), Literals,
     <<Offset:16/little>>, lz4_ext_len(MatchCode - 15)].

lz4_decompress(Bin) -> lz4_decompress(Bin, any).

%% lz4_decompress(Block, ExpectedSize | any) -> {ok, Data} | {error,_}
lz4_decompress(Bin, Expected) when is_binary(Bin) ->
    lz4_seq(Bin, <<>>, Expected).

lz4_seq(<<>>, _Out, _Expected) -> {error, truncated_lz4};
lz4_seq(<<Token, Rest/binary>>, Out, Expected) ->
    LitCode = Token bsr 4,
    case lz4_read_len(LitCode, Rest) of
        {error, _} = E -> E;
        {ok, LitLen, R1} ->
            case R1 of
                <<Literals:LitLen/binary, R2/binary>> ->
                    Out2 = <<Out/binary, Literals/binary>>,
                    lz4_after_literals(Token, R2, Out2, Expected);
                _ -> {error, truncated_lz4_literals}
            end
    end.

lz4_after_literals(_Token, <<>>, Out, Expected) ->
    case Expected =:= any orelse byte_size(Out) =:= Expected of
        true -> {ok, Out};
        false -> {error, {lz4_size_mismatch, byte_size(Out), Expected}}
    end;
lz4_after_literals(Token, <<Offset:16/little, Rest/binary>>, Out,
                   Expected) ->
    case lz4_read_len(Token band 15, Rest) of
        {error, _} = E -> E;
        {ok, MatchCode, R1} ->
            MatchLen = MatchCode + 4,
            OutSize = byte_size(Out),
            if Offset =:= 0 orelse Offset > OutSize ->
                    {error, {bad_lz4_offset, Offset, OutSize}};
               Expected =/= any andalso OutSize + MatchLen > Expected ->
                    {error, {lz4_size_mismatch, OutSize + MatchLen,
                             Expected}};
               true ->
                    Copied = lz4_copy_match(Out, Offset, MatchLen),
                    lz4_seq(R1, <<Out/binary, Copied/binary>>, Expected)
            end
    end;
lz4_after_literals(_Token, _Rest, _Out, _Expected) ->
    {error, truncated_lz4_offset}.

lz4_read_len(Code, Bin) when Code < 15 -> {ok, Code, Bin};
lz4_read_len(15, Bin) -> lz4_read_ext(Bin, 15).

lz4_read_ext(<<255, Rest/binary>>, Acc) -> lz4_read_ext(Rest, Acc + 255);
lz4_read_ext(<<B, Rest/binary>>, Acc) -> {ok, Acc + B, Rest};
lz4_read_ext(<<>>, _Acc) -> {error, truncated_lz4_length}.

%% Overlapping copy: the last Offset bytes repeat as a pattern.
lz4_copy_match(Out, Offset, Len) ->
    Pattern = binary:part(Out, byte_size(Out) - Offset, Offset),
    Reps = (Len + Offset - 1) div Offset,
    binary:part(iolist_to_binary(lists:duplicate(Reps, Pattern)), 0, Len).
