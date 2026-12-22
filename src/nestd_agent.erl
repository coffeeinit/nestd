%% Agent loop: cell holds transcript, model endpoint OpenAI-compatible,
%% tool exec goes to a Docker container. Mock mode for tests/dev.
%% run_turn_stream/5 delivers {chunk, Bin} callbacks as the reply
%% arrives, then {done, Reply} (or {error, Reason}).
-module(nestd_agent).
-export([run_turn/4, run_turn_stream/5, parse_sse/1]).

%% Config: #{mode => mock | live, endpoint, api_key, model,
%%           max_turns, chunk_size, container}
run_turn(Config, Class, Id, Prompt) ->
    with_budget(Config, Class, Id, Prompt, fun() ->
        case model_reply(Config, Prompt) of
            {ok, Reply} ->
                {ok, _} = nestd_router:send(Class, Id, Reply),
                {ok, Reply};
            E -> E
        end
    end).

run_turn_stream(Config, Class, Id, Prompt, Callback) ->
    with_budget(Config, Class, Id, Prompt, fun() ->
        Result = case maps:get(mode, Config, live) of
                     mock ->
                         {ok, MockReply} = model_reply(Config, Prompt),
                         [Callback({chunk, C})
                          || C <- chunks(MockReply,
                                         chunk_size(Config))],
                         {ok, MockReply};
                     _ -> model_reply_stream(Config, Prompt, Callback)
                 end,
        case Result of
            {ok, Reply} ->
                {ok, _} = nestd_router:send(Class, Id, Reply),
                Callback({done, Reply}),
                {ok, Reply};
            {error, Reason} = E ->
                Callback({error, Reason}),
                E
        end
    end).

with_budget(Config, Class, Id, Prompt, Fun) ->
    {ok, State} = nestd_router:get_state(Class, Id),
    Turns = maps:get(count, State),
    case Turns >= maps:get(max_turns, Config, 100) of
        true -> {error, budget_exceeded};
        false ->
            {ok, _} = nestd_router:send(Class, Id, Prompt),
            Fun()
    end.

chunk_size(Config) ->
    case maps:get(chunk_size, Config, 8) of
        N when is_integer(N), N > 0 -> N;
        _ -> 8
    end.

chunks(Bin, Size) -> chunks(Bin, Size, []).
chunks(<<>>, _Size, Acc) -> lists:reverse(Acc);
chunks(Bin, Size, Acc) when byte_size(Bin) =< Size ->
    lists:reverse([Bin | Acc]);
chunks(Bin, Size, Acc) ->
    <<Chunk:Size/binary, Rest/binary>> = Bin,
    chunks(Rest, Size, [Chunk | Acc]).

model_reply(#{mode := mock}, Prompt) ->
    {ok, <<"mock-reply: ", Prompt/binary>>};
model_reply(Config, Prompt) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, _} = application:ensure_all_started(ssl),
    Url = maps:get(endpoint, Config) ++ "/chat/completions",
    Body = nestd_json:encode(
        #{model => list_to_binary(maps:get(model, Config, "default")),
          messages => [#{role => <<"user">>, content => Prompt}]}),
    Headers = [{"Authorization", "Bearer " ++ maps:get(api_key, Config, "")}],
    case httpc:request(post, {Url, Headers, "application/json", Body},
                       [{timeout, 60000}], [{body_format, binary}]) of
        {ok, {{_, 200, _}, _, Resp}} ->
            Decoded = nestd_json:decode(Resp),
            [Choice | _] = maps:get(<<"choices">>, Decoded),
            Msg = maps:get(<<"message">>, Choice),
            {ok, maps:get(<<"content">>, Msg)};
        {ok, {{_, Code, _}, _, Resp}} -> {error, {model_http, Code, Resp}};
        {error, R} -> {error, {model_unavailable, R}}
    end.

%% Live streaming via httpc async stream + SSE delta parsing.
model_reply_stream(Config, Prompt, Callback) ->
    {ok, _} = application:ensure_all_started(inets),
    {ok, _} = application:ensure_all_started(ssl),
    Url = maps:get(endpoint, Config) ++ "/chat/completions",
    Body = nestd_json:encode(
        #{model => list_to_binary(maps:get(model, Config, "default")),
          stream => true,
          messages => [#{role => <<"user">>, content => Prompt}]}),
    Headers = [{"Authorization", "Bearer " ++ maps:get(api_key, Config, "")}],
    case httpc:request(post, {Url, Headers, "application/json", Body},
                       [{timeout, 60000}],
                       [{body_format, binary}, {stream, {self, once}},
                        {sync, false}]) of
        {ok, ReqId} -> stream_loop(ReqId, Callback, <<>>, []);
        {error, R} -> {error, {model_unavailable, R}}
    end.

stream_loop(ReqId, Callback, Buf, Acc) ->
    receive
        {http, {ReqId, stream_start, _Headers, Pid}} ->
            httpc:stream_next(Pid),
            stream_loop(ReqId, Callback, Buf, Acc);
        {http, {ReqId, stream, Data}} ->
            {Deltas, Rest} = parse_sse(<<Buf/binary, Data/binary>>),
            [Callback({chunk, D}) || D <- Deltas],
            stream_loop(ReqId, Callback, Rest, Acc ++ Deltas);
        {http, {ReqId, stream_end, _Headers}} ->
            {Deltas, _Rest} = parse_sse(Buf),
            [Callback({chunk, D}) || D <- Deltas],
            {ok, iolist_to_binary(Acc ++ Deltas)};
        {http, {ReqId, {error, Reason}}} ->
            {error, {model_unavailable, Reason}}
    after 60000 -> {error, {model_unavailable, timeout}}
    end.

%% parse_sse(Bin) -> {[DeltaBin], RestBin}: consumes complete
%% "data: {...}\n\n" events; [DONE] and non-delta events skipped.
parse_sse(Bin) ->
    parse_sse(binary:replace(Bin, <<"\r\n">>, <<"\n">>, [global]),
              []).
parse_sse(Bin, Acc) ->
    case binary:split(Bin, <<"\n\n">>) of
        [Event, Rest] ->
            parse_sse(Rest, Acc ++ event_deltas(Event));
        [_Incomplete] -> {Acc, Bin}
    end.

event_deltas(Event) ->
    Lines = binary:split(Event, <<"\n">>, [global]),
    lists:filtermap(
      fun(<<"data: [DONE]">>) -> false;
         (<<"data: ", Json/binary>>) ->
              case (catch nestd_json:decode(Json)) of
                  #{<<"choices">> := [#{<<"delta">> :=
                                         #{<<"content">> := C}} | _]}
                    when is_binary(C), C =/= <<>> -> {true, C};
                  _ -> false
              end;
         (_) -> false
      end, Lines).
