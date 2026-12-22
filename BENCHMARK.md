# Nestd benchmark

Date 2026-12-22 12:43 local, OTP 25, schedulers 4, single node, local file store (/tmp), no bucket/fleet. Each metric: 3 runs, median reported, runs in parentheses.

=SUPERVISOR REPORT==== 22-Dec-2026::12:43:39.174121 ===
    supervisor: {local,nestd_sup}
    errorContext: child_terminated
    reason: normal
    offender: [{pid,<0.132.0>},
               {id,nestd_kv_fast},
               {mfargs,{nestd_kv_fast,start_link,[]}},
               {restart_type,permanent},
               {significant,false},
               {shutdown,5000},
               {child_type,worker}]

{"init terminating in do_boot",{{badmatch,{error,closed}},[{nestd_bench,recv_head,2,[{file,"bench/nestd_bench.erl"},{line,486}]},{nestd_bench,ws_echo,0,[{file,"bench/nestd_bench.erl"},{line,467}]},{nestd_bench,'-collect3/1-lc$^0/1-0-',2,[{file,"bench/nestd_bench.erl"},{line,227}]},{nestd_bench,report,1,[{file,"bench/nestd_bench.erl"},{line,59}]},{nestd_bench,run,0,[{file,"bench/nestd_bench.erl"},{line,25}]},{erl_eval,do_apply,7,[{file,"erl_eval.erl"},{line,744}]},{erl_eval,expr,6,[{file,"erl_eval.erl"},{line,492}]},{erl_eval,exprs,6,[{file,"erl_eval.erl"},{line,136}]}]}}
