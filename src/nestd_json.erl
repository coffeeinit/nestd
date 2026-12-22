%% Minimal JSON encode/decode (OTP 25 has no json module).
%% Objects -> maps with binary keys, strings -> binaries.
%% v1.2.1 chaos hardening: strict RFC 8259 grammar on decode
%% (no trailing commas, no leading-zero/plus/bare-dot numbers,
%% no lone surrogates, no invalid UTF-8, bounded depth and
%% number length); every malformed input raises
%% error({invalid_json, Reason}) (duplicate keys keep
%% {duplicate_json_key, K}) instead of badarg/case_clause.
%% Encode never silently drops map entries: atom/binary/integer
%% keys are emitted, anything else raises; invalid UTF-8 bytes
%% in strings are \u00XX-escaped so output is always valid JSON.
-module(nestd_json).
-export([encode/1, decode/1]).

-define(MAX_DEPTH, 100).
-define(MAX_NUMBER, 1024).

encode(M) when is_map(M) ->
    Items = [[$", esc(key_bin(K)), $", $:, encode(V)]
             || {K, V} <- maps:to_list(M)],
    iolist_to_binary([${, join(Items), $}]);
encode(L) when is_list(L) ->
    iolist_to_binary([$[, join([encode(X) || X <- L]), $]]);
encode(B) when is_binary(B) -> iolist_to_binary([$", esc(B), $"]);
encode(A) when A =:= true; A =:= false; A =:= null ->
    atom_to_binary(A, utf8);
encode(A) when is_atom(A) -> encode(atom_to_binary(A, utf8));
encode(I) when is_integer(I) -> integer_to_binary(I);
encode(F) when is_float(F) -> float_to_binary(F, [short]);
encode(Other) -> error({invalid_json_value, Other}).

key_bin(K) when is_atom(K) -> atom_to_binary(K, utf8);
key_bin(K) when is_binary(K) -> K;
key_bin(K) when is_integer(K) -> integer_to_binary(K);
key_bin(K) -> error({invalid_json_key, K}).

join([]) -> []; join([X]) -> X; join([X | T]) -> [X, $, | join(T)].

%% Escape per codepoint; a byte that is not valid UTF-8 becomes
%% \u00XX (lossy but valid JSON, never raw invalid bytes).
esc(B) -> esc(B, <<>>).
esc(<<$", R/binary>>, Acc) -> esc(R, <<Acc/binary, "\\\"">>);
esc(<<$\\, R/binary>>, Acc) -> esc(R, <<Acc/binary, "\\\\">>);
esc(<<$\n, R/binary>>, Acc) -> esc(R, <<Acc/binary, "\\n">>);
esc(<<$\r, R/binary>>, Acc) -> esc(R, <<Acc/binary, "\\r">>);
esc(<<$\t, R/binary>>, Acc) -> esc(R, <<Acc/binary, "\\t">>);
esc(<<C, R/binary>>, Acc) when C < 16#20 ->
    esc(R, <<Acc/binary, (uesc(C))/binary>>);
esc(<<C/utf8, R/binary>>, Acc) -> esc(R, <<Acc/binary, C/utf8>>);
esc(<<C, R/binary>>, Acc) -> esc(R, <<Acc/binary, (uesc(C))/binary>>);
esc(<<>>, Acc) -> Acc.
uesc(C) -> iolist_to_binary(io_lib:format("\\u~4.16.0b", [C])).

decode(B) when is_binary(B) ->
    {V, Rest} = value(skip(B), 0),
    case skip(Rest) of
        <<>> -> V;
        _ -> error({invalid_json, trailing_data})
    end;
decode(L) when is_list(L) -> decode(iolist_to_binary(L));
decode(_) -> error({invalid_json, not_binary}).

skip(<<C, R/binary>>) when C =:= $\s; C =:= $\n; C =:= $\r; C =:= $\t ->
    skip(R);
skip(B) -> B.

value(_B, D) when D > ?MAX_DEPTH -> error({invalid_json, too_deep});
value(<<${, R/binary>>, D) -> object(skip(R), #{}, D, first);
value(<<$[, R/binary>>, D) -> array(skip(R), [], D, first);
value(<<$", R/binary>>, _D) -> string(R, <<>>);
value(<<"true", R/binary>>, _D) -> {true, R};
value(<<"false", R/binary>>, _D) -> {false, R};
value(<<"null", R/binary>>, _D) -> {null, R};
value(B, _D) -> number(B).

%% first = empty container allowed; after a comma a member is
%% required (trailing comma is invalid).
object(<<$}, R/binary>>, M, _D, first) -> {M, R};
object(<<$", R/binary>>, M, D, _State) ->
    {K, R1} = string(R, <<>>),
    case maps:is_key(K, M) of
        true -> error({duplicate_json_key, K});
        false -> ok
    end,
    R2 = case skip(R1) of
             <<$:, Rest/binary>> -> Rest;
             _ -> error({invalid_json, expected_colon})
         end,
    {V, R3} = value(skip(R2), D + 1),
    M2 = M#{K => V},
    case skip(R3) of
        <<$,, R4/binary>> -> object(skip(R4), M2, D, member);
        <<$}, R4/binary>> -> {M2, R4};
        _ -> error({invalid_json, expected_comma_or_brace})
    end;
object(_, _, _, _) -> error({invalid_json, bad_object}).

array(<<$], R/binary>>, Acc, _D, first) -> {lists:reverse(Acc), R};
array(B, Acc, D, _State) ->
    {V, R} = value(B, D + 1),
    case skip(R) of
        <<$,, R2/binary>> -> array(skip(R2), [V | Acc], D, member);
        <<$], R2/binary>> -> {lists:reverse([V | Acc]), R2};
        _ -> error({invalid_json, expected_comma_or_bracket})
    end.

string(<<$", R/binary>>, Acc) -> {Acc, R};
string(<<$\\, $u, A, B, C, D, R/binary>>, Acc) ->
    Cp = hex4(A, B, C, D),
    if Cp >= 16#D800 andalso Cp =< 16#DBFF ->
           case R of
               <<$\\, $u, A2, B2, C2, D2, R2/binary>> ->
                   Lo = hex4(A2, B2, C2, D2),
                   case Lo >= 16#DC00 andalso Lo =< 16#DFFF of
                       true ->
                           Full = 16#10000 + ((Cp - 16#D800) bsl 10) +
                                  (Lo - 16#DC00),
                           string(R2, <<Acc/binary, Full/utf8>>);
                       false -> error({invalid_json, lone_surrogate})
                   end;
               _ -> error({invalid_json, lone_surrogate})
           end;
       Cp >= 16#DC00 andalso Cp =< 16#DFFF ->
           error({invalid_json, lone_surrogate});
       true ->
           string(R, <<Acc/binary, Cp/utf8>>)
    end;
string(<<$\\, C, R/binary>>, Acc) ->
    Ch = case C of
             $" -> $"; $\\ -> $\\; $/ -> $/; $n -> $\n; $r -> $\r;
             $t -> $\t; $b -> $\b; $f -> $\f;
             _ -> error({invalid_json, bad_escape})
         end,
    string(R, <<Acc/binary, Ch>>);
string(<<C, _R/binary>>, _Acc) when C < 16#20 ->
    error(control_char_in_json_string);
string(<<C/utf8, R/binary>>, Acc) -> string(R, <<Acc/binary, C/utf8>>);
string(_, _) -> error({invalid_json, bad_string}).

hex4(A, B, C, D) ->
    (hex(A) bsl 12) bor (hex(B) bsl 8) bor (hex(C) bsl 4) bor hex(D).
hex(C) when C >= $0, C =< $9 -> C - $0;
hex(C) when C >= $a, C =< $f -> C - $a + 10;
hex(C) when C >= $A, C =< $F -> C - $A + 10;
hex(_) -> error({invalid_json, bad_unicode_escape}).

%% Strict number: -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?
number(B) ->
    {Sign, R1} = case B of
                     <<$-, R/binary>> -> {<<"-">>, R};
                     _ -> {<<>>, B}
                 end,
    {Int, R2} = case R1 of
                    <<$0, Rz/binary>> -> {<<"0">>, Rz};
                    <<C, _/binary>> when C >= $1, C =< $9 -> digits(R1);
                    _ -> error({invalid_json, bad_number})
                end,
    {Frac, R3} = case R2 of
                     <<$., Rf/binary>> ->
                         case digits(Rf) of
                             {<<>>, _} -> error({invalid_json, bad_number});
                             {Ds, Rr} -> {<<".", Ds/binary>>, Rr}
                         end;
                     _ -> {<<>>, R2}
                 end,
    {Exp, R4} = case R3 of
                    <<E, Re/binary>> when E =:= $e; E =:= $E ->
                        {ESign, Ra} = case Re of
                                          <<S, Rb/binary>>
                                            when S =:= $+; S =:= $- ->
                                              {<<S>>, Rb};
                                          _ -> {<<>>, Re}
                                      end,
                        case digits(Ra) of
                            {<<>>, _} -> error({invalid_json, bad_number});
                            {Ds2, Rc} -> {<<E, ESign/binary, Ds2/binary>>, Rc}
                        end;
                    _ -> {<<>>, R3}
                end,
    Tok = <<Sign/binary, Int/binary, Frac/binary, Exp/binary>>,
    case byte_size(Tok) > ?MAX_NUMBER of
        true -> error({invalid_json, number_too_long});
        false -> ok
    end,
    V = case {Frac, Exp} of
            {<<>>, <<>>} -> binary_to_integer(Tok);
            _ ->
                FloatTok = case Frac of
                               <<>> -> <<Sign/binary, Int/binary, ".0",
                                         Exp/binary>>;
                               _ -> Tok
                           end,
                try binary_to_float(FloatTok)
                catch error:badarg ->
                        error({invalid_json, number_out_of_range})
                end
        end,
    {V, R4}.

digits(B) -> digits(B, <<>>).
digits(<<C, R/binary>>, Acc) when C >= $0, C =< $9 ->
    digits(R, <<Acc/binary, C>>);
digits(R, Acc) -> {Acc, R}.
