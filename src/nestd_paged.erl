%% Paged snapshot: chunk index + lazy per-page fetch.
%% Format: "NPAG1", PageSize:32, Count:32, then Count index entries
%% (Pgno:32, Offset:64, Len:32, Sha256:32) sorted by pgno, then the
%% zlib-compressed page chunks at those offsets. open/1 reads only the
%% header+index; fetch_page/2 preads exactly one chunk on a cache miss
%% and caches it in ETS. stats/1 reports how many chunks were fetched.
-module(nestd_paged).
-export([write_paged/3, open/1, fetch_page/2, stats/1, close/1]).

-define(MAGIC, "NPAG1").
-define(ENTRY, 48). %% 4 + 8 + 4 + 32

write_paged(Path, Pages, PageSize)
  when is_map(Pages), is_integer(PageSize), PageSize > 0 ->
    Sorted = lists:sort(maps:to_list(Pages)),
    case [Pg || {Pg, D} <- Sorted, byte_size(D) > PageSize] of
        [Pg | _] -> {error, {page_too_large, Pg, PageSize}};
        [] ->
            HeaderLen = 5 + 4 + 4 + length(Sorted) * ?ENTRY,
            {Index, Chunks, _} =
                lists:foldl(
                  fun({Pgno, Data}, {Idx, Ch, Off}) ->
                      C = zlib:compress(Data),
                      Entry = <<Pgno:32, Off:64, (byte_size(C)):32,
                                (crypto:hash(sha256, Data))/binary>>,
                      {[Entry | Idx], [C | Ch], Off + byte_size(C)}
                  end, {[], [], HeaderLen}, Sorted),
            Bin = iolist_to_binary(
                    [<<?MAGIC, PageSize:32, (length(Sorted)):32>>,
                     lists:reverse(Index), lists:reverse(Chunks)]),
            Tmp = Path ++ ".tmp-" ++ os:getpid(),
            case file:write_file(Tmp, Bin) of
                ok -> file:rename(Tmp, Path);
                E -> E
            end
    end;
write_paged(_, _, _) -> {error, invalid_arguments}.

open(Path) ->
    case file:open(Path, [read, binary, raw]) of
        {error, enoent} -> {error, {snapshot_not_found, Path}};
        {error, R} -> {error, {snapshot_open_failed, Path, R}};
        {ok, Fd} ->
            case file:pread(Fd, 0, 13) of
                {ok, <<?MAGIC, PageSize:32, Count:32>>} ->
                    case file:pread(Fd, 13, Count * ?ENTRY) of
                        {ok, IndexBin} when byte_size(IndexBin) =:= Count * ?ENTRY ->
                            Index = maps:from_list(
                                      [{Pg, {Off, Len, Sha}} ||
                                          <<Pg:32, Off:64, Len:32, Sha:32/binary>>
                                              <= IndexBin]),
                            Cache = ets:new(nestd_paged_cache, [public, set]),
                            ets:insert(Cache, {{stats, fetched}, 0}),
                            {ok, #{fd => Fd, path => Path, page_size => PageSize,
                                   index => Index, cache => Cache}};
                        _ -> file:close(Fd), {error, truncated_index}
                    end;
                _ -> file:close(Fd), {error, bad_snapshot_magic}
            end
    end.

fetch_page(H, Pgno) ->
    Cache = maps:get(cache, H),
    case ets:lookup(Cache, {page, Pgno}) of
        [{_, Data}] -> {ok, Data};
        [] ->
            case maps:get(Pgno, maps:get(index, H), none) of
                none -> {error, {page_not_found, Pgno}};
                {Off, Len, Sha} ->
                    case file:pread(maps:get(fd, H), Off, Len) of
                        {ok, Chunk} when byte_size(Chunk) =:= Len ->
                            ets:update_counter(Cache, {stats, fetched}, 1),
                            Data = zlib:uncompress(Chunk),
                            case crypto:hash(sha256, Data) =:= Sha of
                                true ->
                                    ets:insert(Cache, {{page, Pgno}, Data}),
                                    {ok, Data};
                                false -> {error, {checksum_mismatch, Pgno}}
                            end;
                        {ok, _} -> {error, {truncated_chunk, Pgno}};
                        eof -> {error, {truncated_chunk, Pgno}};
                        {error, R} -> {error, {pread_failed, Pgno, R}}
                    end
            end
    end.

stats(H) ->
    Cache = maps:get(cache, H),
    [{_, Fetched}] = ets:lookup(Cache, {stats, fetched}),
    #{fetched => Fetched,
      cached => ets:info(Cache, size) - 1,
      pages => maps:size(maps:get(index, H)),
      page_size => maps:get(page_size, H)}.

close(H) ->
    ets:delete(maps:get(cache, H)),
    file:close(maps:get(fd, H)).
