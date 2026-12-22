%% Chunked snapshot pack/unpack: streaming zlib + SHA-256 per chunk.
%% Format: "NSNP1", chunk count, per chunk len/sha256/compressed data.
%% Diff/delta over raw binaries at the same chunk size: delta
%% carries only added/changed chunks, apply_delta verifies the
%% reconstructed snapshot against the new snapshot's SHA-256.
-module(nestd_snap).
-export([pack_file/2, unpack_file/2, pack_binary/1, unpack_binary/1,
         diff/2, delta/2, apply_delta/2]).

-define(CHUNK, 65536).

%% v1.1.0: chunks compressed/hashed in parallel across schedulers
%% (order preserved); small inputs stay on the calling process.
pack_binary(Bin) ->
    Chunks = chunks(Bin),
    Parts = pmap(fun(Raw) ->
                     C = zlib:compress(Raw),
                     <<(byte_size(C)):32,
                       (crypto:hash(sha256, Raw))/binary, C/binary>>
                 end, Chunks),
    <<"NSNP1", (length(Chunks)):32,
      (iolist_to_binary(Parts))/binary>>.

%% Ordered parallel map, bounded by scheduler count.
pmap(Fun, List) when length(List) < 8 -> [Fun(X) || X <- List];
pmap(Fun, List) ->
    Workers = max(1, erlang:system_info(schedulers_online)),
    Indexed = lists:enumerate(0, List),
    Buckets = lists:foldl(
        fun({I, X}, Acc) ->
            K = I rem Workers,
            Acc#{K => [{I, X} | maps:get(K, Acc, [])]}
        end, #{}, Indexed),
    Parent = self(),
    Pids = [spawn_monitor(fun() ->
                Parent ! {self(), [{I, Fun(X)} || {I, X} <- Items]}
            end) || Items <- maps:values(Buckets)],
    Results = lists:append(
        [receive {Pid, R} -> R
                 after 60000 -> error(snap_worker_timeout) end
         || {Pid, _Ref} <- Pids]),
    [V || {_I, V} <- lists:keysort(1, Results)].

unpack_binary(<<"NSNP1", Count:32, Rest/binary>>) ->
    unpack_chunks(Rest, Count, []);
unpack_binary(_) -> {error, bad_snapshot}.

unpack_chunks(Rest, Count, _Acc) ->
    case split_chunks(Rest, Count, []) of
        {ok, Items} ->
            Raws = pmap(fun({Sha, C}) ->
                            try zlib:uncompress(C) of
                                Raw ->
                                    case crypto:hash(sha256, Raw)
                                         =:= Sha of
                                        true -> {ok, Raw};
                                        false ->
                                            {error, checksum_mismatch}
                                    end
                            catch _:_ -> {error, corrupt_chunk}
                            end
                        end, Items),
            case [E || {error, _} = E <- Raws] of
                [] -> {ok, iolist_to_binary([R || {ok, R} <- Raws])};
                [E | _] -> E
            end;
        E -> E
    end.

split_chunks(<<>>, 0, Acc) -> {ok, lists:reverse(Acc)};
split_chunks(_Rest, 0, _Acc) -> {error, trailing_snapshot_data};
split_chunks(<<Len:32, Sha:32/binary, C:Len/binary, Rest/binary>>, N, Acc) ->
    split_chunks(Rest, N - 1, [{Sha, C} | Acc]);
split_chunks(_, _, _) -> {error, truncated_snapshot}.

chunks(<<>>) -> [<<>>];
chunks(Bin) -> chunks(Bin, []).
chunks(<<>>, Acc) -> lists:reverse(Acc);
chunks(Bin, Acc) when byte_size(Bin) =< ?CHUNK -> lists:reverse([Bin | Acc]);
chunks(Bin, Acc) ->
    <<Chunk:?CHUNK/binary, Rest/binary>> = Bin,
    chunks(Rest, [Chunk | Acc]).

pack_file(In, Out) ->
    {ok, Bin} = file:read_file(In),
    file:write_file(Out, pack_binary(Bin)).

unpack_file(In, Out) ->
    {ok, Bin} = file:read_file(In),
    case unpack_binary(Bin) of
        {ok, Raw} -> file:write_file(Out, Raw);
        E -> E
    end.

%% diff(Old, New) -> #{added, removed, changed, unchanged (chunk
%% indexes, 0-based), old_chunks, new_chunks, old_bytes, new_bytes}
diff(Old, New) ->
    OldChunks = chunks(Old), NewChunks = chunks(New),
    OldN = length(OldChunks), NewN = length(NewChunks),
    Common = lists:zip(lists:seq(0, min(OldN, NewN) - 1),
                       lists:zip(lists:sublist(OldChunks, NewN),
                                 lists:sublist(NewChunks, OldN))),
    Changed = [I || {I, {A, B}} <- Common, A =/= B],
    Unchanged = [I || {I, {A, B}} <- Common, A =:= B],
    #{added => seq_or_empty(OldN, NewN - 1),
      removed => seq_or_empty(NewN, OldN - 1),
      changed => Changed,
      unchanged => Unchanged,
      old_chunks => OldN, new_chunks => NewN,
      old_bytes => byte_size(Old), new_bytes => byte_size(New)}.

seq_or_empty(From, To) when From > To -> [];
seq_or_empty(From, To) -> lists:seq(From, To).

%% Delta format "NSDL1": new chunk count, new size, new sha256,
%% then per carried chunk: index, compressed len, sha256, data.
delta(Old, New) ->
    D = diff(Old, New),
    NewChunks = chunks(New),
    Carry = lists:sort(maps:get(added, D) ++ maps:get(changed, D)),
    Body = << <<I:32, (byte_size(C)):32,
                (crypto:hash(sha256, Raw))/binary, C/binary>>
              || I <- Carry, Raw <- [lists:nth(I + 1, NewChunks)],
                 C <- [zlib:compress(Raw)] >>,
    <<"NSDL1", (length(NewChunks)):32, (byte_size(New)):64,
      (crypto:hash(sha256, New))/binary, (length(Carry)):32, Body/binary>>.

apply_delta(Old, Delta) ->
    try apply_delta_impl(Old, Delta)
    catch _:_ -> {error, delta_mismatch} end.

apply_delta_impl(Old, <<"NSDL1", NewN:32, NewSize:64, NewSha:32/binary,
                   CarryN:32, Rest/binary>>) ->
    case read_carried(Rest, CarryN, #{}) of
        {error, _} = E -> E;
        {ok, Carried} ->
            OldChunks = chunks(Old),
            NewChunks = [case maps:get(I, Carried, none) of
                             none -> lists:nth(I + 1, OldChunks);
                             Raw -> Raw
                         end || I <- lists:seq(0, NewN - 1)],
            New = iolist_to_binary(NewChunks),
            Trimmed = binary:part(New, 0, min(NewSize, byte_size(New))),
            case byte_size(Trimmed) =:= NewSize andalso
                 crypto:hash(sha256, Trimmed) =:= NewSha of
                true -> {ok, Trimmed};
                false -> {error, delta_mismatch}
            end
    end;
apply_delta_impl(_Old, _Delta) -> {error, bad_delta}.

read_carried(_Rest, 0, Acc) -> {ok, Acc};
read_carried(<<I:32, Len:32, Sha:32/binary, C:Len/binary, Rest/binary>>,
             N, Acc) ->
    try zlib:uncompress(C) of
        Raw ->
            case crypto:hash(sha256, Raw) =:= Sha of
                true -> read_carried(Rest, N - 1, Acc#{I => Raw});
                false -> {error, checksum_mismatch}
            end
    catch _:_ -> {error, corrupt_chunk}
    end;
read_carried(_, _, _) -> {error, bad_delta}.
