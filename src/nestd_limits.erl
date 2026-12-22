%% Per-cell limits: heap bytes, max turns, daily budget units.
-module(nestd_limits).
-export([check_heap/2, new_budget/1, spend_turn/2, remaining/1]).
check_heap(Pid,MaxBytes) ->
    {memory,Bytes} = process_info(Pid,memory),
    case Bytes =< MaxBytes of true -> ok; false -> {error,{heap_exceeded,Bytes,MaxBytes}} end.
new_budget(MaxTurns) -> #{max_turns=>MaxTurns, used=>0}.
spend_turn(#{max_turns:=M,used:=U}=B,Cost) when U+Cost =< M -> {ok,B#{used:=U+Cost}};
spend_turn(_,_) -> {error,turn_limit_exceeded}.
remaining(#{max_turns:=M,used:=U}) -> M-U.
