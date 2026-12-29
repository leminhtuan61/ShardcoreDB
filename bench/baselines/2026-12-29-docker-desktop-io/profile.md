# Profile of the server under `get`, 2 cores

How the table "Where the time goes" in `docs/benchmarks.md` was taken. This is not a harness
invocation: the server and memtier were started by hand with the same settings as the
harness's `hw` profile, and `perf` ran in the harness's tools image.

- Server: the release binary built in the `docker/dev` container, pinned to vCPUs `0-1`,
  `--threads 2 --exact-queue-size`, 1,000,000 keys of 16 bytes with 32-byte values and a TTL.
  `main` is `c56622c`. "This branch" is a commit of this branch with deferred task running
  and reply lengths written by hand.
- Load: memtier 2.6.2 on vCPUs `2-7`, 6 threads × 25 connections, `GET` with random keys
  (`--key-pattern=R:R --distinct-client-seed`), pipeline 1 or 16, for 25 s.
- Profile: `perf record -g -F 1999 -C 0-1 -- sleep 10`, from 5 s into the load, in a
  privileged container sharing the server's PID namespace. The VM has no hardware counters,
  so `perf` samples on the CPU clock. Kernel symbols were readable only while
  `kernel.kptr_restrict` was 0; it was set back to 2 afterwards.
- Report: `perf report --no-children --sort dso` for the split between kernel and user
  space, and `perf report --children --sort sym` for the inclusive share of each function
  below. User-space symbols of the branch's profiles were not resolved when the report was
  printed again (the binary had been rebuilt), so `core::fmt::write` shows only for `main`.

Share of the samples on vCPUs `0-1`:

```text
## this branch, pipeline 1
    85.83%  [kernel.kallsyms]
    13.09%  shardcoredb      
     1.05%  libc.so.6        
     0.02%  [vdso]           
     0.01%  [unknown]        
-- inclusive (children):
io_submit_sqes                                     67.71%
io_send                                            65.36%
io_sendmsg                                         0.06%
tcp_sendmsg                                        64.13%
io_run_task_work                                   0.01%
io_recv                                            14.71%
tcp_recvmsg                                        12.81%
io_poll_task_func                                  15.32%
__wake_up_sync_key                                 9.89%
do_softirq                                         37.32%
net_rx_action                                      35.59%
tcp_v4_rcv                                         24.29%
schedule                                           0.29%
io_file_get_normal                                 0.68%
fget                                               0.64%
__fget_light                                       0.03%
fput                                               0.05%
do_idle                                            1.23%
el0_svc                                            83.78%
el1_interrupt                                      1.03%
## this branch, pipeline 16
    48.98%  [kernel.kallsyms]
    48.63%  shardcoredb      
     2.32%  libc.so.6        
     0.06%  [vdso]           
     0.01%  [unknown]        
-- inclusive (children):
io_submit_sqes                                     25.35%
io_send                                            24.44%
io_sendmsg                                         0.02%
tcp_sendmsg                                        23.97%
io_run_task_work                                   0.01%
io_recv                                            7.21%
tcp_recvmsg                                        6.29%
io_poll_task_func                                  7.46%
__wake_up_sync_key                                 3.37%
do_softirq                                         14.91%
net_rx_action                                      12.92%
tcp_v4_rcv                                         8.69%
schedule                                           0.21%
io_file_get_normal                                 0.28%
fget                                               0.27%
__fget_light                                       0.07%
fput                                               0.01%
do_idle                                            14.06%
el0_svc                                            33.92%
el1_interrupt                                      1.30%
## main, pipeline 1
    86.33%  [kernel.kallsyms]
    12.68%  shardcoredb      
     0.97%  libc.so.6        
     0.02%  [vdso]           
     0.01%  [unknown]        
-- inclusive (children):
io_submit_sqes                                     67.95%
io_send                                            65.98%
io_sendmsg                                         0.04%
tcp_sendmsg                                        64.76%
io_run_task_work                                   13.37%
io_recv                                            15.04%
tcp_recvmsg                                        13.20%
io_poll_task_func                                  15.63%
__wake_up_sync_key                                 10.07%
do_softirq                                         37.53%
net_rx_action                                      36.10%
tcp_v4_rcv                                         24.60%
schedule                                           0.25%
io_file_get_normal                                 0.50%
fget                                               0.46%
__fget_light                                       0.03%
fput                                               0.10%
core::fmt::write                                   3.18%
do_idle                                            0.90%
el0_svc                                            84.57%
el1_interrupt                                      0.86%
## main, pipeline 16
    50.86%  [kernel.kallsyms]
    46.85%  shardcoredb      
     2.24%  libc.so.6        
     0.03%  [vdso]           
     0.03%  [unknown]        
-- inclusive (children):
io_submit_sqes                                     24.66%
io_send                                            23.76%
io_sendmsg                                         0.02%
tcp_sendmsg                                        23.26%
io_run_task_work                                   5.52%
io_recv                                            7.37%
tcp_recvmsg                                        6.53%
io_poll_task_func                                  7.70%
__wake_up_sync_key                                 3.28%
try_to_wake_up                                     0.00%
do_softirq                                         14.93%
net_rx_action                                      12.70%
tcp_v4_rcv                                         8.51%
schedule                                           0.28%
io_file_get_normal                                 0.30%
fget                                               0.30%
__fget_light                                       0.05%
fput                                               0.03%
core::fmt::write                                   14.80%
do_idle                                            16.21%
el0_svc                                            32.30%
el1_interrupt                                      1.76%
```

`io_run_task_work` is where cooperative task running (`main`) runs the ring's completion
work on the server's thread: 13% of the samples at pipeline 1 and 6% at pipeline 16. With
deferred task running the same work goes through `io_run_local_work` when the thread waits
in `io_uring_enter` (not in the list above), so `io_run_task_work` falls to 0.01%; the work
itself (receiving, posting completions) is still done, and the shares of `send` and `recv`
are the same in both builds.
