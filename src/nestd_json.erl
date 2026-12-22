%% Minimal JSON encode/decode (OTP 25 has no json module).
%% Objects -> maps with binary keys, strings -> binaries.
-module(nestd_json).
-export([encode/1, decode/1]).

encode(M) when is_map(M) ->
    Items = [[$", esc(atom_to_binary(K, utf8)), $", $:, encode(V)]
             || {K, V} <- maps:to_list(M), is_atom(K)] ++
            [[$", esc(K), $", $:, encode(V)] || {K, V} <- maps:to_list(M), is_binary(K)],
    iolist_to_binary([${, join(Items), $}]);
encode(L) when is_list(L) -> iolist_to_binary([$[, join([encode(X) || X <- L]), $]]);
encode(B) when is_binary(B) -> iolist_to_binary([$", esc(B), $"]);
encode(A) when is_atom(A), A =:= true; A =:= false; A =:= null -> atom_to_binary(A, utf8);
encode(A) when is_atom(A) -> encode(atom_to_binary(A, utf8));
encode(I) when is_integer(I) -> integer_to_binary(I);
encode(F) when is_float(F) -> float_to_binary(F, [short]).

join([]) -> []; join([X]) -> X; join([X | T]) -> [X, $, | join(T)].
esc(B) -> << <<(esc_c(C))/binary>> || <<C>> <= B >>.
esc_c($") -> <<"\\\"">>; esc_c($\\) -> <<"\\\\">>; esc_c($\n) -> <<"\\n">>;
esc_c($\r) -> <<"\\r">>; esc_c($\t) -> <<"\\t">>;
esc_c(C) when C < 16#20 -> iolist_to_binary(io_lib:format("\\u~4.16.0b", [C]));
esc_c(C) -> <<C>>.

decode(B) when is_binary(B) ->
    {V, Rest} = value(skip(B)),
    <<>> = skip(Rest), V;
decode(L) when is_list(L) -> decode(iolist_to_binary(L)).

skip(<<C, R/binary>>) when C =:= $\s; C =:= $\n; C =:= $\r; C =:= $\t -> skip(R);
skip(B) -> B.

value(B) -> value(B, 0).
value(<<${, R/binary>>, D) when D < 100 -> object(skip(R), #{}, D);
value(<<$[, R/binary>>, D) when D < 100 -> array(skip(R), [], D);
value(<<$", R/binary>>, _D) -> string(R, <<>>);
value(<<"true", R/binary>>, _D) -> {true, R};
value(<<"false", R/binary>>, _D) -> {false, R};
value(<<"null", R/binary>>, _D) -> {null, R};
value(B, _D) -> number(B, <<>>).

object(<<$}, R/binary>>, M, _D) -> {M, R};
object(<<$", R/binary>>, M, D) ->
    {K, R1} = string(R, <<>>),
    case maps:is_key(K, M) of
        true -> error({duplicate_json_key, K});
        false -> ok
    end,
    <<$:, R2/binary>> = skip(R1),
    {V, R3} = value(skip(R2), D + 1),
    case skip(R3) of
        <<$,, R4/binary>> -> object(skip(R4), M#{K => V}, D);
        <<$}, R4/binary>> -> {M#{K => V}, R4}
    end.

array(<<$], R/binary>>, Acc, _D) -> {lists:reverse(Acc), R};
array(B, Acc, D) ->
    {V, R} = value(B, D + 1),
    case skip(R) of
        <<$,, R2/binary>> -> array(skip(R2), [V | Acc], D);
        <<$], R2/binary>> -> {lists:reverse([V | Acc]), R2}
    end.

string(<<$", R/binary>>, Acc) -> {Acc, R};
string(<<$\\, $u, A, B, C, D, R/binary>>, Acc) ->
    Cp = hex4(A, B, C, D),
    case Cp of
        H when H >= 16#D800, H =< 16#DBFF ->
            <<$\\, $u, A2, B2, C2, D2, R2/binary>> = R,
            Lo = hex4(A2, B2, C2, D2),
            Full = 16#10000 + ((H - 16#D800) bsl 10) + (Lo - 16#DC00),
            string(R2, <<Acc/binary, Full/utf8>>);
        _ ->
            string(R, <<Acc/binary, Cp/utf8>>)
    end;
string(<<$\\, C, R/binary>>, Acc) ->
    Ch = case C of $" -> $"; $\\ -> $\\; $/ -> $/; $n -> $\n; $r -> $\r;
                   $t -> $\t; $b -> $\b; $f -> $\f end,
    string(R, <<Acc/binary, Ch>>);
string(<<C, _R/binary>>, _Acc) when C < 16#20 ->
    error(control_char_in_json_string);
string(<<C/utf8, R/binary>>, Acc) -> string(R, <<Acc/binary, C/utf8>>).

hex4(A, B, C, D) -> (hex(A) bsl 12) bor (hex(B) bsl 8) bor (hex(C) bsl 4) bor hex(D).
hex(C) when C >= $0, C =< $9 -> C - $0;
hex(C) when C >= $a, C =< $f -> C - $a + 10;
hex(C) when C >= $A, C =< $F -> C - $A + 10.

number(<<C, R/binary>>, Acc) when (C >= $0 andalso C =< $9) orelse
        C =:= $- orelse C =:= $+ orelse C =:= $. orelse C =:= $e orelse C =:= $E ->
    number(R, <<Acc/binary, C>>);
number(R, Acc) ->
    V = case binary:match(Acc, [<<".">>, <<"e">>, <<"E">>]) of
            nomatch -> binary_to_integer(Acc);
            _ -> binary_to_float(ensure_dot(Acc))
        end,
    {V, R}.
ensure_dot(B) -> case binary:match(B, <<".">>) of
                     nomatch -> <<B/binary, ".0">>; _ -> B end.
