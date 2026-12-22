%% Object storage API over store: buckets of binary objects with
%% metadata, multipart upload, and ranged reads.
-module(nestd_objects).
-export([put/3, put/4, get/2, get_range/3, head/2, delete/2,
         list/1, list/2, create_multipart/2, upload_part/5,
         list_parts/3, complete_multipart/4, abort_multipart/3]).

put(B,K,Bin) -> put(B,K,Bin,#{}).
put(B,K,Bin,Meta) when is_binary(Bin) ->
    ok = nestd_store:put_binary(key(B,K), Bin),
    {ok,_} = nestd_store:put(key(B,K)++".meta",
        Meta#{size=>byte_size(Bin), sha256=>hex(crypto:hash(sha256,Bin)),
              etag=>hex(crypto:hash(md5,Bin))}), ok.
get(B,K) -> nestd_store:get_binary(key(B,K)).

%% get_range(B,K,{Start,End} | {Start,open} | {suffix,N})
%%   -> {ok, Bin, #{start,end,size}} | not_found | {error,invalid_range}
%% End is inclusive and clamped to size-1.
get_range(B,K,Range) ->
    case get(B,K) of
        not_found -> not_found;
        {error, _} = E -> E;
        {ok, Bin} ->
            Size = byte_size(Bin),
            Bounds = case Range of
                         {suffix, N} when is_integer(N), N > 0 ->
                             {max(0, Size - N), Size - 1};
                         {Start, open} when is_integer(Start), Start >= 0 ->
                             {Start, Size - 1};
                         {Start, End} when is_integer(Start),
                                           is_integer(End),
                                           Start >= 0, End >= Start ->
                             {Start, min(End, Size - 1)};
                         _ -> invalid
                     end,
            case Bounds of
                invalid -> {error, invalid_range};
                {S, _E} when S >= Size -> {error, invalid_range};
                {S, E} ->
                    {ok, binary:part(Bin, S, E - S + 1),
                     #{start => S, 'end' => E, size => Size}}
            end
    end.

head(B,K) -> case nestd_store:get(key(B,K)++".meta") of
    {ok,_,M} -> {ok,M}; not_found -> not_found end.
delete(B,K) -> nestd_store:delete(key(B,K)), nestd_store:delete(key(B,K)++".meta"), ok.
list(B) -> list(B,"").
list(B,Prefix) -> [K || F <- nestd_store:list("objects/"++B),
    not lists:suffix(".meta",F),
    K <- [string:prefix(F,"objects/"++B++"/")],
    not lists:prefix(".multipart/", K),
    lists:prefix(Prefix,K)].

%% Multipart: parts staged under objects/<B>/.multipart/<Id>/<No>;
%% complete assembles in part order after etag validation.
create_multipart(B,K) ->
    Id = integer_to_list(erlang:unique_integer([positive])) ++ "-" ++
         integer_to_list(erlang:system_time(microsecond)),
    {ok,_} = nestd_store:put(part_key(B,Id,"manifest"),
                                #{bucket => B, key => K,
                                  created_ms => erlang:system_time(millisecond)}),
    {ok, Id}.

upload_part(B,_K,Id,PartNo,Bin) when is_integer(PartNo), PartNo > 0,
                                     is_binary(Bin) ->
    case manifest(B,Id) of
        not_found -> {error, unknown_upload};
        {ok, _} ->
            ok = nestd_store:put_binary(
                   part_key(B,Id,integer_to_list(PartNo)), Bin),
            Etag = hex(crypto:hash(md5,Bin)),
            {ok,_} = nestd_store:put(
                       part_key(B,Id,integer_to_list(PartNo)++".meta"),
                       #{etag => Etag, size => byte_size(Bin)}),
            {ok, Etag}
    end.

list_parts(B,_K,Id) ->
    case manifest(B,Id) of
        not_found -> {error, unknown_upload};
        {ok, _} ->
            Prefix = "objects/"++B++"/.multipart/"++Id++"/",
            Parts = [{list_to_integer(string:prefix(F,Prefix)), F}
                     || F <- nestd_store:list("objects/"++B++"/.multipart/"++Id),
                        not lists:suffix(".meta",F),
                        filename:basename(F) =/= "manifest"],
            {ok, lists:sort([{No, part_etag(B,Id,No)} || {No,_} <- Parts])}
    end.

%% complete_multipart(B,K,Id,[{PartNo,Etag}]) -- parts must be
%% ascending and etags must match the staged parts.
complete_multipart(B,K,Id,Parts) ->
    case manifest(B,Id) of
        not_found -> {error, unknown_upload};
        {ok, _} ->
            Nos = [No || {No,_} <- Parts],
            case Nos =:= lists:sort(Nos) andalso Parts =/= [] of
                false -> {error, parts_not_ascending};
                true ->
                    case collect_parts(B,Id,Parts,[]) of
                        {ok, Bins} ->
                            ok = put(B,K,iolist_to_binary(Bins)),
                            abort_multipart(B,K,Id),
                            {ok, #{size => iolist_size(Bins),
                                   parts => length(Parts)}};
                        E -> E
                    end
            end
    end.

abort_multipart(B,_K,Id) ->
    [nestd_store:delete(F)
     || F <- nestd_store:list("objects/"++B++"/.multipart/"++Id)],
    ok.

collect_parts(_B,_Id,[],Acc) -> {ok, lists:reverse(Acc)};
collect_parts(B,Id,[{No,Etag}|Rest],Acc) ->
    case part_etag(B,Id,No) of
        Etag ->
            {ok,Bin} = nestd_store:get_binary(
                         part_key(B,Id,integer_to_list(No))),
            collect_parts(B,Id,Rest,[Bin|Acc]);
        _ -> {error, {etag_mismatch, No}}
    end.

manifest(B,Id) ->
    case nestd_store:get(part_key(B,Id,"manifest")) of
        {ok,_,M} -> {ok,M};
        not_found -> not_found
    end.
part_etag(B,Id,No) ->
    case nestd_store:get(part_key(B,Id,integer_to_list(No)++".meta")) of
        {ok,_,M} -> maps:get(etag,M);
        not_found -> none
    end.
part_key(B,Id,Name) -> "objects/"++B++"/.multipart/"++Id++"/"++Name.
key(B,K) -> "objects/"++B++"/"++K.
hex(Bin) -> list_to_binary(lists:flatten([io_lib:format("~2.16.0b",[X])||<<X>> <= Bin])).
