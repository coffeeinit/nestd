%% Cell-to-cell RPC via router, with timeout. Bindings config:
%% app env rpc_bindings = #{"name" => "class"} (service bindings).
-module(nestd_rpc).
-export([call/3, call/4, call_cell/3, call_cell/4, bindings/0]).

bindings() -> application:get_env(nestd, rpc_bindings, #{}).

call(Binding, Id, Msg) -> call(Binding, Id, Msg, 5000).
call(Binding, Id, Msg, Timeout) ->
    case maps:get(Binding, bindings(), none) of
        none -> {error, {unknown_binding, Binding}};
        Class -> call_cell(Class, Id, Msg, Timeout)
    end.

call_cell(Class, Id, Msg) -> call_cell(Class, Id, Msg, 5000).
call_cell(_Class, _Id, _Msg, Timeout)
  when not is_integer(Timeout); Timeout < 0 ->
    {error, {invalid_timeout, Timeout}};
call_cell(Class, Id, Msg, Timeout) ->
    Parent = self(), Ref = make_ref(),
    Pid = spawn(fun() ->
        Result = (catch nestd_router:send(Class, Id, Msg)),
        Parent ! {Ref, Result}
    end),
    receive
        {Ref, {'EXIT', Reason}} -> {error, Reason};
        {Ref, Result} -> Result
    after Timeout ->
        exit(Pid, kill), {error, timeout}
    end.
