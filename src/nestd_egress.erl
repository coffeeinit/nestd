%% Outbound fetch gate: deny by default, domain:port allowlist,
%% private/metadata ranges always denied. Pure check + httpc fetch.
-module(nestd_egress).
-export([allowed/3, fetch/2, parse_allowlist/1]).
parse_allowlist(S) -> [case string:split(string:trim(E),":") of
    [H] -> {H,443}; [H,P] -> {H,list_to_integer(P)} end
    || E <- string:split(S,",",all), string:trim(E) =/= ""].
allowed(Host,Port,Allow) ->
    case private(Host) of true -> {error,private_range_denied};
    false -> case lists:member({Host,Port},Allow) of
        true -> ok; false -> {error,not_allowlisted} end end.
private(H) -> lists:any(fun(P)->lists:prefix(P,string:lowercase(H)) end,
    ["10.","192.168.","169.254.","127.","0.","::1","localhost",
     "fe80:","fc","fd","metadata.","100.100."]) orelse
    lists:suffix(".local", string:lowercase(H)) orelse
    lists:suffix(".internal", string:lowercase(H)) orelse
    case string:split(H,".",all) of ["172",B|_] ->
        case catch list_to_integer(B) of N when N>=16,N=<31 -> true; _->false end;
    _ -> false end.
fetch(Url,Allow) ->
    U = uri_string:parse(Url), H = maps:get(host,U),
    Port = maps:get(port,U,443),
    case allowed(H,Port,Allow) of
        ok -> {ok,_}=application:ensure_all_started(inets),
              case httpc:request(Url) of
                  {ok,{{_,Code,_},_,Body}} -> {ok,Code,list_to_binary(Body)};
                  {error,R} -> {error,R} end;
        Err -> Err end.
