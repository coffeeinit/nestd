%% Object storage API over store: buckets of binary objects with
%% metadata, multipart upload, and ranged reads.
-module(nestd_objects).
-export([put/3, put/4, get/2, get_range/3, head/2, delete/2,
         list/1, list/2, create_multipart/2, upload_part/5,
         list_parts/3, complete_multipart/4, abort_multipart/3]).

%% Bucket is one path component; key components must be
%% non-empty and not "." / ".." (empty key would alias the
%% bucket directory itself, e.g. head("") reading ".meta").
valid_bucket(B) ->
    is_list(B) andalso B =/= "" andalso B =/= "." andalso
    B =/= ".." andalso not lists:member($/, B) andalso
    not lists:member(0, B).
valid_key(K) ->
    is_list(K) andalso K =/= "" andalso
    lists:all(fun(P) -> P =/= "" andalso P =/= "." andalso
                        P =/= ".." andalso not lists:member(0, P)
              end, string:split(K, "/", all)).
valid_bk(B, K) -> valid_bucket(B) andalso valid_key(K).

put(B,K,Bin) -> put(B,K,Bin,#{}).
put(B,K,Bin,Meta) when is_binary(Bin), is_map(Meta) ->
    case valid_bk(B, K) of
        false -> {error, {invalid_key, {B, K}}};
        true -> put_valid(B, K, Bin, Meta)
    end;
put(_B,_K,_Bin,_Meta) -> {error, invalid_object}.
put_valid(B,K,Bin,Meta) ->
    case nestd_store:put_binary(key(B,K), Bin) of
        ok ->
            case nestd_store:put(key(B,K)++".meta",
                    Meta#{size=>byte_size(Bin),
                          sha256=>hex(crypto:hash(sha256,Bin)),
                          etag=>hex(crypto:hash(md5,Bin))}) of
                {ok,_} -> ok;
                {error,_} = E -> E
            end;
        {error,_} = E -> E
    end.
get(B,K) ->
    case valid_bk(B, K) of
        false -> {error, {invalid_key, {B, K}}};
        true -> nestd_store:get_binary(key(B,K))
    end.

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

head(B,K) ->
    case valid_bk(B, K) of
        false -> {error, {invalid_key, {B, K}}};
        true -> case nestd_store:get(key(B,K)++".meta") of
                    {ok,_,M} -> {ok,M}; not_found -> not_found;
                    {error,_} = E -> E
                end
    end.
delete(B,K) ->
    case valid_bk(B, K) of
        false -> {error, {invalid_key, {B, K}}};
        true ->
            case nestd_store:delete(key(B,K)) of
                ok -> nestd_store:delete(key(B,K)++".meta");
                {error,_} = E -> E
            end
    end.
list(B) -> list(B,"").
list(B,Prefix) -> [K || F <- nestd_store:list("objects/"++B),
    not lists:suffix(".meta",F),
    K <- [string:prefix(F,"objects/"++B++"/")],
    not lists:prefix(".multipart/", K),
    lists:prefix(Prefix,K)].

%% Multipart: parts staged under objects/<B>/.multipart/<Id>/<No>;
%% complete assembles in part order after etag validation.
create_multipart(B,K) ->
    case valid_bk(B, K) of
        false -> {error, {invalid_key, {B, K}}};
        true -> create_multipart_valid(B, K)
    end.
create_multipart_valid(B,K) ->
    Id = integer_to_list(erlang:unique_integer([positive])) ++ "-" ++
         integer_to_list(erlang:system_time(microsecond)),
    case nestd_store:put(part_key(B,Id,"manifest"),
                            #{bucket => B, key => K,
                              created_ms => erlang:system_time(millisecond)}) of
        {ok,_} -> {ok, Id};
        {error,_} = E -> E
    end.

upload_part(B,_K,Id,PartNo,Bin) when is_integer(PartNo), PartNo > 0,
                                     is_binary(Bin) ->
    case manifest(B,Id) of
        not_found -> {error, unknown_upload};
        {error,_} = E -> E;
        {ok, _} ->
            case nestd_store:put_binary(
                   part_key(B,Id,integer_to_list(PartNo)), Bin) of
                ok ->
                    Etag = hex(crypto:hash(md5,Bin)),
                    case nestd_store:put(
                           part_key(B,Id,integer_to_list(PartNo)++".meta"),
                           #{etag => Etag, size => byte_size(Bin)}) of
                        {ok,_} -> {ok, Etag};
                        {error,_} = E -> E
                    end;
                {error,_} = E -> E
            end
    end;
upload_part(_B,_K,_Id,PartNo,_Bin) ->
    {error, {invalid_part, PartNo}}.

list_parts(B,_K,Id) ->
    case manifest(B,Id) of
        not_found -> {error, unknown_upload};
        {error,_} = E -> E;
        {ok, _} ->
            Prefix = "objects/"++B++"/.multipart/"++Id++"/",
            %% Stray/corrupt non-numeric files in the upload dir
            %% are skipped, never a list_to_integer crash.
            Parts = [No || F <- nestd_store:list(
                                   "objects/"++B++"/.multipart/"++Id),
                           not lists:suffix(".meta",F),
                           filename:basename(F) =/= "manifest",
                           No <- [part_no(string:prefix(F,Prefix))],
                           No =/= none],
            {ok, lists:sort([{No, part_etag(B,Id,No)} || No <- Parts])}
    end.

part_no(S) when is_list(S), S =/= "" ->
    case lists:all(fun(C) -> C >= $0 andalso C =< $9 end, S) of
        true -> list_to_integer(S);
        false -> none
    end;
part_no(_) -> none.

%% complete_multipart(B,K,Id,[{PartNo,Etag}]) -- parts must be
%% ascending and etags must match the staged parts.
complete_multipart(B,K,Id,Parts) ->
    case manifest(B,Id) of
        not_found -> {error, unknown_upload};
        {error,_} = E -> E;
        {ok, _} ->
            Nos = [No || {No,_} <- Parts],
            Strict = Nos =:= lists:sort(Nos) andalso
                     length(Nos) =:= length(lists:usort(Nos)),
            case Strict andalso Parts =/= [] of
                false -> {error, parts_not_ascending};
                true ->
                    case collect_parts(B,Id,Parts,[]) of
                        {ok, Bins} ->
                            case put(B,K,iolist_to_binary(Bins)) of
                                ok ->
                                    abort_multipart(B,K,Id),
                                    {ok, #{size => iolist_size(Bins),
                                           parts => length(Parts)}};
                                {error,_} = E -> E
                            end;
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
            case nestd_store:get_binary(
                   part_key(B,Id,integer_to_list(No))) of
                {ok, Bin} -> collect_parts(B,Id,Rest,[Bin|Acc]);
                not_found -> {error, {missing_part, No}};
                {error,_} = E -> E
            end;
        _ -> {error, {etag_mismatch, No}}
    end.

manifest(B,Id) ->
    case nestd_store:get(part_key(B,Id,"manifest")) of
        {ok,_,M} -> {ok,M};
        not_found -> not_found;
        {error,_} = E -> E
    end.
part_etag(B,Id,No) ->
    case nestd_store:get(part_key(B,Id,integer_to_list(No)++".meta")) of
        {ok,_,M} when is_map(M) -> maps:get(etag,M,none);
        {ok,_,_} -> none;
        not_found -> none;
        {error,_} -> none
    end.
part_key(B,Id,Name) -> "objects/"++B++"/.multipart/"++Id++"/"++Name.
key(B,K) -> "objects/"++B++"/"++K.
hex(Bin) -> list_to_binary(lists:flatten([io_lib:format("~2.16.0b",[X])||<<X>> <= Bin])).
