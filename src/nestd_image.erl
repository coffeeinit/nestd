%% Guest image build file: simple YAML-ish line format, parsed
%% and validated here; bake_manifest/1 produces the deterministic
%% manifest term baked into the image (layers + firewall baseline).
%% Firewall baseline is non-negotiable: default deny, private /
%% metadata ranges always denied (nestd_container ranges), only
%% explicit host:port allowlist entries open egress. An "open"
%% firewall (default allow, allow all, 0.0.0.0/0, private range,
%% enable_internet) is rejected at parse/validate time.
%%
%%   from: alpine:3.19
%%   packages: curl jq          (or packages: + "- curl" lines)
%%   copy: app/ /srv/app
%%   run: apk add --no-cache ca-certificates
%%   env: MODE=prod
%%   entrypoint: /srv/app/main
%%   firewall: deny default
%%   firewall: allow pypi.org:443
%%   allow: crates.io:443       (shorthand)
-module(nestd_image).
-export([parse/1, parse_file/1, validate/1, layers/1,
         bake_manifest/1, firewall/1]).

parse(Bin) when is_binary(Bin) -> parse(binary_to_list(Bin));
parse(Text) when is_list(Text) ->
    Lines = string:split(Text, "\n", all),
    Init = #{from => none, packages => [], steps => [],
             env => #{}, entrypoint => none,
             firewall => #{default => deny, private => deny,
                           allow => [], explicit => false}},
    case fold_lines(Lines, Init, none) of
        {ok, Spec} ->
            case validate(Spec) of
                ok -> {ok, Spec};
                {error, _} = E -> E
            end;
        {error, _} = E -> E
    end.

parse_file(Path) ->
    case file:read_file(Path) of
        {ok, Bin} -> parse(Bin);
        {error, Reason} -> {error, {read_failed, Reason}}
    end.

fold_lines([], Spec, _Ctx) -> {ok, Spec};
fold_lines([Raw | Rest], Spec, Ctx) ->
    Line = string:trim(Raw),
    case Line of
        "" -> fold_lines(Rest, Spec, Ctx);
        [$# | _] -> fold_lines(Rest, Spec, Ctx);
        "- " ++ Item when Ctx =:= packages ->
            fold_lines(Rest, add_packages(Spec, [string:trim(Item)]), Ctx);
        _ ->
            case directive(Line, Spec) of
                {ok, Spec2, Ctx2} -> fold_lines(Rest, Spec2, Ctx2);
                {error, _} = E -> E
            end
    end.

directive(Line, Spec) ->
    case string:split(Line, ":", all) of
        [Key0 | RestParts] ->
            Key = string:lowercase(string:trim(Key0)),
            %% Rejoin: values contain ':' (host:port, image:tag).
            Value = string:trim(string:join(RestParts, ":")),
            apply_directive(Key, Value, Line, Spec);
        _ -> {error, {bad_line, Line}}
    end.

apply_directive("from", Value, _Line, Spec) ->
    {ok, Spec#{from := Value,
               steps := maps:get(steps, Spec) ++ [{base, Value}]}, none};
apply_directive("packages", "", _Line, Spec) -> {ok, Spec, packages};
apply_directive("packages", Value, _Line, Spec) ->
    {ok, add_packages(Spec, split_ws(Value)), none};
apply_directive("package", Value, _Line, Spec) ->
    {ok, add_packages(Spec, split_ws(Value)), none};
apply_directive("copy", Value, Line, Spec) ->
    case split_ws(Value) of
        [Src, Dst] ->
            {ok, add_step(Spec, {copy, Src, Dst}), none};
        _ -> {error, {bad_copy, Line}}
    end;
apply_directive("run", Value, _Line, Spec) when Value =/= "" ->
    {ok, add_step(Spec, {run, Value}), none};
apply_directive("env", Value, Line, Spec) ->
    case string:split(Value, "=") of
        [K, V] ->
            Env = maps:get(env, Spec),
            {ok, Spec#{env := Env#{string:trim(K) => string:trim(V)}}, none};
        _ -> {error, {bad_env, Line}}
    end;
apply_directive("entrypoint", Value, _Line, Spec) ->
    {ok, Spec#{entrypoint := Value}, none};
apply_directive("cmd", Value, _Line, Spec) ->
    {ok, Spec#{entrypoint := Value}, none};
apply_directive("firewall", Value, Line, Spec) ->
    firewall_directive(string:lowercase(Value), Value, Line, Spec);
apply_directive("allow", Value, _Line, Spec) ->
    {ok, add_allow(Spec, Value), none};
apply_directive("enable_internet", Value, _Line, _Spec) ->
    case string:lowercase(Value) of
        "true" -> {error, {open_firewall, enable_internet}};
        _ -> {error, {unknown_directive, "enable_internet"}}
    end;
apply_directive(Key, _Value, _Line, _Spec) ->
    {error, {unknown_directive, Key}}.

firewall_directive("deny default", _V, _L, Spec) ->
    {ok, set_fw(Spec, #{default => deny, explicit => true}), none};
firewall_directive("default deny", _V, _L, Spec) ->
    {ok, set_fw(Spec, #{default => deny, explicit => true}), none};
firewall_directive("deny private", _V, _L, Spec) ->
    {ok, set_fw(Spec, #{private => deny}), none};
firewall_directive("allow all", _V, _L, _Spec) ->
    {error, {open_firewall, allow_all}};
firewall_directive("default allow", _V, _L, _Spec) ->
    {error, {open_firewall, default_allow}};
firewall_directive("allow default", _V, _L, _Spec) ->
    {error, {open_firewall, default_allow}};
firewall_directive(Lower, Value, Line, Spec) ->
    case string:prefix(Lower, "allow ") of
        nomatch -> {error, {bad_firewall, Line}};
        _ ->
            Entry = string:trim(string:slice(Value, 6)),
            {ok, add_allow(Spec, Entry), none}
    end.

set_fw(Spec, Updates) ->
    Fw = maps:get(firewall, Spec),
    Spec#{firewall := maps:merge(Fw, Updates)}.
add_allow(Spec, Entry) ->
    Fw = maps:get(firewall, Spec),
    Spec#{firewall := Fw#{allow := maps:get(allow, Fw) ++ [Entry],
                          explicit => true}}.
add_packages(Spec, Pkgs) ->
    Spec2 = Spec#{packages := maps:get(packages, Spec) ++ Pkgs},
    add_step(Spec2, {packages, Pkgs}).
add_step(Spec, Step) ->
    Spec#{steps := maps:get(steps, Spec) ++ [Step]}.
split_ws(S) -> [P || P <- string:split(S, " ", all), P =/= ""].

validate(Spec) when is_map(Spec) ->
    From = maps:get(from, Spec, none),
    Fw = maps:get(firewall, Spec, #{}),
    Allow = maps:get(allow, Fw, []),
    BadAllow = [{A, element(2, validate_allow(A))} ||
                A <- Allow, validate_allow(A) =/= ok],
    OpenAllow = [R || {_A, {open_firewall, _} = R} <- BadAllow],
    cond_error(From =:= none orelse From =:= "", missing_from,
      cond_error(maps:get(default, Fw, deny) =/= deny,
                 {open_firewall, default_not_deny},
        cond_error(maps:get(private, Fw, deny) =/= deny,
                   {open_firewall, private_not_denied},
          cond_error(OpenAllow =/= [], hd(OpenAllow ++ [none]),
            cond_error(BadAllow =/= [],
                       {invalid_firewall_allow, BadAllow}, ok)))));
validate(_) -> {error, invalid_spec}.

cond_error(true, Reason, _) -> {error, Reason};
cond_error(false, _, Next) -> Next.

%% Allow entry: host:port, public only. Wildcards, CIDR-wide and
%% private/metadata hosts are open-firewall rejections.
validate_allow(Entry) when is_binary(Entry) ->
    validate_allow(binary_to_list(Entry));
validate_allow(Entry) when is_list(Entry) ->
    case string:split(Entry, ":", all) of
        [Host, PortStr] ->
            case catch list_to_integer(PortStr) of
                Port when is_integer(Port), Port >= 1, Port =< 65535 ->
                    validate_host(string:lowercase(Host));
                _ -> {error, bad_port}
            end;
        _ -> {error, bad_allow_entry}
    end;
validate_allow(_) -> {error, bad_allow_entry}.

validate_host("") -> {error, empty_host};
validate_host("*") -> {error, {open_firewall, wildcard}};
validate_host("0.0.0.0") -> {error, {open_firewall, any_address}};
validate_host(Host) ->
    case string:find(Host, "/") of
        nomatch ->
            case is_private_host(Host) of
                true -> {error, {open_firewall, {private_range, Host}}};
                false -> ok
            end;
        _ -> {error, {open_firewall, {cidr_not_allowed, Host}}}
    end.

is_private_host(Host) ->
    Prefixes = ["10.", "192.168.", "127.", "169.254.", "::1",
                "fc", "fd", "fe80"],
    lists:any(fun(P) -> lists:prefix(P, Host) end, Prefixes)
        orelse in_172_16(Host) orelse in_100_64(Host)
        orelse Host =:= "localhost".

in_172_16(Host) -> second_octet_in(Host, "172", 16, 31).
in_100_64(Host) -> second_octet_in(Host, "100", 64, 127).
second_octet_in(Host, First, Lo, Hi) ->
    case string:split(Host, ".", all) of
        [First, Second | _] ->
            case catch list_to_integer(Second) of
                N when is_integer(N) -> N >= Lo andalso N =< Hi;
                _ -> false
            end;
        _ -> false
    end.

firewall(Spec) ->
    Fw = maps:get(firewall, Spec),
    #{default => deny, private => deny,
      private_ranges => nestd_container:private_ranges(),
      allow => [list_to_binary(A) || A <- maps:get(allow, Fw)],
      rules => nestd_container:firewall_rules(
                 #{allow => maps:get(allow, Fw),
                   enable_internet => false})}.

layers(Spec) ->
    [layer(Step) || Step <- maps:get(steps, Spec, [])].
layer({base, Image}) -> #{type => base, image => list_to_binary(Image)};
layer({packages, Pkgs}) ->
    #{type => packages, packages => [list_to_binary(P) || P <- Pkgs]};
layer({copy, Src, Dst}) ->
    #{type => copy, src => list_to_binary(Src), dst => list_to_binary(Dst)};
layer({run, Cmd}) -> #{type => run, command => list_to_binary(Cmd)}.

%% Deterministic manifest term to bake into the image; sha256
%% covers the canonical spec (same input = same digest).
bake_manifest(Spec) ->
    case validate(Spec) of
        {error, _} = E -> E;
        ok ->
            Canonical = {maps:get(from, Spec), maps:get(packages, Spec),
                         maps:get(steps, Spec), maps:get(env, Spec),
                         maps:get(entrypoint, Spec),
                         maps:get(allow, maps:get(firewall, Spec))},
            {ok, #{version => 1,
                   base => list_to_binary(maps:get(from, Spec)),
                   packages => [list_to_binary(P) ||
                                P <- maps:get(packages, Spec)],
                   layers => layers(Spec),
                   env => maps:get(env, Spec),
                   entrypoint => case maps:get(entrypoint, Spec) of
                                     none -> none;
                                     E -> list_to_binary(E)
                                 end,
                   firewall => firewall(Spec),
                   sha256 => hex(crypto:hash(sha256,
                                             term_to_binary(Canonical)))}}
    end.

hex(Bin) -> << <<(hex_c(H)), (hex_c(L))>> || <<H:4, L:4>> <= Bin >>.
hex_c(N) when N < 10 -> $0 + N;
hex_c(N) -> $a + N - 10.
