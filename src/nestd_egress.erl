%% Outbound fetch gate: deny by default, domain:port allowlist,
%% private/metadata ranges always denied. Pure check + httpc fetch.
%% v1.2.1: https only, redirects never followed (3xx returned as
%% typed error), timeout + body cap, proper CIDR checks incl.
%% 100.64/10 CGNAT and IPv6, encoded/obfuscated IP literals
%% (decimal/octal/hex integer, 0x.., percent-encoded) rejected.
-module(nestd_egress).
-export([allowed/3, fetch/2, parse_allowlist/1, private_host/1]).

-define(MAX_BODY, 1048576).
-define(TIMEOUT_MS, 10000).

%% Invalid entries are dropped (fail closed: they allow
%% nothing), never a list_to_integer crash on operator config.
%% Hosts are normalised (lowercase, no trailing dot/brackets)
%% so EXAMPLE.com, example.com. and example.com are one entry.
parse_allowlist(S) ->
    [Entry || E <- string:split(to_list(S), ",", all),
              string:trim(E) =/= "",
              Entry <- [parse_entry(string:trim(E))],
              Entry =/= invalid].
parse_entry("[" ++ Rest) ->
    case string:split(Rest, "]:") of
        [Host, Port] -> entry(normalize_host(Host), Port);
        _ ->
            case string:trim(Rest, trailing, "]") of
                Host -> entry(normalize_host(Host), "443")
            end
    end;
parse_entry(E) ->
    case string:split(E, ":", all) of
        [Host] -> entry(normalize_host(Host), "443");
        [Host, Port] -> entry(normalize_host(Host), Port);
        _ -> invalid
    end.
entry("", _Port) -> invalid;
entry(Host, PortStr) ->
    case (catch list_to_integer(string:trim(PortStr))) of
        P when is_integer(P), P >= 1, P =< 65535 ->
            case integer_to_list(P) =:= string:trim(PortStr) of
                true -> {Host, P};
                false -> invalid
            end;
        _ -> invalid
    end.
normalize_host(H) ->
    Lower = string:lowercase(string:trim(to_list(H))),
    NoBrackets = case Lower of
                     "[" ++ Rest ->
                         string:trim(Rest, trailing, "]");
                     _ -> Lower
                 end,
    string:trim(NoBrackets, trailing, ".").

allowed(Host, Port, Allow) ->
    case private_host(Host) of
        true -> {error, private_range_denied};
        false ->
            Norm = normalize_host(Host),
            NormAllow = [{normalize_host(H), P} || {H, P} <- Allow],
            case lists:member({Norm, Port}, NormAllow) of
                true -> ok;
                false -> {error, not_allowlisted}
            end
    end.

%% private_host/1: true for private/reserved/metadata hosts and
%% for any obfuscated IP encoding (fail closed).
private_host(H0) ->
    %% Trailing dot is the same host (127.0.0.1. == 127.0.0.1);
    %% strip it before every check or it bypasses the ranges.
    Host = normalize_host(H0),
    Encoded = lists:any(fun(C) -> lists:member(C, Host) end, "%")
        orelse obfuscated_ip(Host),
    Encoded
        orelse Host =:= "localhost"
        orelse lists:suffix(".localhost", Host)
        orelse lists:suffix(".local", Host)
        orelse lists:suffix(".internal", Host)
        orelse lists:prefix("metadata.", Host)
        orelse Host =:= "metadata"
        orelse ip_private(Host).

%% Integer/hex/octal IP forms: 2130706433, 0x7f000001, 0177.0.0.1,
%% 127.1, 0x7f.1 ... inet:parse_address rejects some; reject all
%% numeric-looking hosts that are not a strict dotted quad.
obfuscated_ip(Host) ->
    case inet:parse_address(Host) of
        {ok, _} -> false;
        _ ->
            Parts = string:split(Host, ".", all),
            Numeric = lists:all(
                        fun(P) -> P =/= "" andalso
                                  lists:all(fun(C) ->
                                                (C >= $0 andalso C =< $9)
                                                orelse C =:= $x orelse C =:= $X
                                                orelse (C >= $a andalso C =< $f)
                                                orelse (C >= $A andalso C =< $F)
                                            end, P)
                        end, Parts),
            HasDigit = lists:any(fun(C) -> C >= $0 andalso C =< $9 end, Host),
            Numeric andalso HasDigit andalso
                (length(Parts) =< 4) andalso
                lists:any(fun(P) -> lists:prefix("0x", string:lowercase(P))
                                    orelse (length(P) > 1 andalso hd(P) =:= $0)
                          end, Parts ++ [Host])
                orelse (Numeric andalso HasDigit andalso length(Parts) < 4
                        andalso lists:all(fun(P) -> all_digits(P) end, Parts))
    end.
all_digits(P) -> P =/= "" andalso
    lists:all(fun(C) -> C >= $0 andalso C =< $9 end, P).

ip_private(Host) ->
    case inet:parse_address(Host) of
        {ok, {A, B, _C, _D}} -> ipv4_private(A, B);
        {ok, Addr} when tuple_size(Addr) =:= 8 -> ipv6_private(Addr);
        _ -> false
    end.

ipv4_private(10, _) -> true;
ipv4_private(127, _) -> true;
ipv4_private(0, _) -> true;
ipv4_private(169, 254) -> true;
ipv4_private(172, B) when B >= 16, B =< 31 -> true;
ipv4_private(192, 168) -> true;
ipv4_private(192, 0) -> true;
ipv4_private(198, 18) -> true;
ipv4_private(198, 19) -> true;
ipv4_private(100, B) when B >= 64, B =< 127 -> true;
ipv4_private(240, _) -> true;
ipv4_private(255, _) -> true;
ipv4_private(224, _) -> true;
ipv4_private(_, _) -> false.

ipv6_private({0, 0, 0, 0, 0, 0, 0, 1}) -> true;
ipv6_private({0, 0, 0, 0, 0, 0, 0, 0}) -> true;
ipv6_private({A, _, _, _, _, _, _, _}) when (A band 16#fe00) =:= 16#fc00 -> true;
ipv6_private({A, _, _, _, _, _, _, _}) when (A band 16#ffc0) =:= 16#fe80 -> true;
ipv6_private({A, _, _, _, _, _, _, _}) when (A band 16#ff00) =:= 16#ff00 -> true;
%% IPv4-mapped ::ffff:a.b.c.d
ipv6_private({0, 0, 0, 0, 0, 16#ffff, AB, CD}) ->
    ipv4_private(AB bsr 8, AB band 16#ff) orelse (CD >= 0 andalso false);
ipv6_private(_) -> false.

%% fetch(Url, Allow) -> {ok, Code, Body} | {error, Reason}
%% https only; autoredirect off (3xx = {error,{redirect,Code}});
%% connect/total timeout; body capped at 1 MiB.
fetch(Url, Allow) ->
    U = uri_string:parse(to_list(Url)),
    case U of
        #{scheme := "https", host := H} ->
            Port = maps:get(port, U, 443),
            case allowed(H, Port, Allow) of
                ok -> do_fetch(Url);
                Err -> Err
            end;
        #{scheme := Scheme} -> {error, {scheme_not_allowed, Scheme}};
        _ -> {error, invalid_url}
    end.

do_fetch(Url) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, _} = application:ensure_all_started(ssl),
    Opts = [{autoredirect, false},
            {timeout, ?TIMEOUT_MS},
            {connect_timeout, 5000}],
    case httpc:request(get, {to_list(Url), []}, Opts,
                       [{body_format, binary}]) of
        {ok, {{_, Code, _}, _Headers, _Body}}
          when Code >= 300, Code < 400 ->
            {error, {redirect_not_followed, Code}};
        {ok, {{_, Code, _}, _Headers, Body}} ->
            case byte_size(Body) > ?MAX_BODY of
                true -> {error, body_too_large};
                false -> {ok, Code, Body}
            end;
        {error, Reason} -> {error, Reason}
    end.

to_list(B) when is_binary(B) -> binary_to_list(B);
to_list(L) when is_list(L) -> L.
