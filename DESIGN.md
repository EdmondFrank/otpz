# otpz design notes

## Mapping to Erlang/OTP and Ergo v3.3

| OTP / Ergo                                   | otpz                                             |
|----------------------------------------------|--------------------------------------------------|
| `spawn`, `pid()`                             | `Node.spawn(Behavior, opts)` → `Pid`             |
| mailbox, selective receive                   | per-process FIFO queue (`ArrayList(Envelope)`)   |
| `gen_server` (`ProcessBehavior`/`act.Actor`) | `gen_server.Server(Impl)` typed behaviour vtable |
| `gen_server:call/3`, `cast/2`, `reply/2`     | `Server.call/cast`, `runtime.reply`              |
| `link/1`, `monitor/2`, `demonitor/1`         | `Node.link/monitor/demonitor`                    |
| supervisor strategies, intensity             | `supervisor.Sup`, `Spec`, `ChildSpec.worker/supervisor` |
| `application` controller, `ensure_all_started` | `application.ensureAllStarted`, `App`, `Controller` |
| EDF wire format                              | `edf.zig` (own EDF v1 subset, documented in file) |
| distribution, node cookie                    | `dist.zig` (TCP, hello/deliver frames)           |
| `code:load_file`, `sys:change_code`          | `hotload.load/upgrade/purge` two-version registry |
| logger, metrics                              | `log.Logger` (levels, fields, capture sink), `metrics.Metrics` |

## Runtime model

- **One OS thread per process** (`std.Thread.spawn`, 1 MiB stack). The process
  loop pops envelopes from its mailbox, dispatches by kind:
  `send`/`cast`/`call` → behaviour `handle`; `exit` → trap-exit or terminate;
  `stop` → terminate with reason; `system` → hot code change.
- **All payloads are EDF bytes** (locally and remotely). Handlers decode into a
  per-message arena; retaining data requires duplicating with `ctx.alloc()`.
- **Calls** register a stack `PendingCall` (mutex+condvar) in `Node.pending`
  keyed by `Ref`; replies are delivered directly to the slot by ref, bypassing
  the mailbox (so a blocked caller cannot deadlock its own reply path). On
  timeout the ref is removed under `pending_mu`; late replies are freed.
  Target death fails pending calls with `NoProcess`.
- **Memory**: `Proc` structs and their thread stacks are owned by `Node` and
  released in `Node.deinit()` after threads are joined. Topology (procs, names,
  links, watchers) is guarded by `node.mu`; mailboxes by `proc.mu`; lock order
  is always `node.mu` → `proc.mu`.
- **Exit signals**: abnormal reasons stop the target (running `terminate`);
  graceful reasons are ignored unless `trap_exit`, in which case the behaviour
  receives `handle_exit`. Supervisors use monitors, not links.
- **Supervision**: children are started in spec order and monitored; on DOWN the
  strategy restarts per `RestartType.shouldRestart` (permanent always,
  transient only abnormal, temporary never) and `max_restarts` per
  `max_seconds`; exceeding intensity stops children in reverse order and exits
  the supervisor with `shutdown_reason("reached_max_restart_intensity")`.
- **Applications**: a per-node controller process tracks records
  (loaded/running/stopping), monitors each top supervisor, handles `stop`
  synchronously via pending stop requests, keeps an env map and derives node
  shutdown from `permanent`/`transient` app failures.
- **Distribution**: `Node.id` is a hash of the node name; `connect` exchanges
  hello frames (name+cookie) and registers bidirectional peers; `deliver`
  frames address a name (resolved via registry) or a pid, and replies route by
  `from.node`. Reader threads own stream close; other threads `shutdown(.both)`
  to wake them (avoids closing an fd another thread is reading).
- **Hot loading**: module versions are stored per name; processes hold their
  vtable and EDF-encoded state; `upgrade` enqueues `system` envelopes that
  trigger `code_change`/`migrate` and registry bookkeeping; `purge` removes
  versions with no live processes.

## Deliberate simplifications

- No selective receive, no priorities, no per-process heap/GC (allocator is the
  node's allocator).
- Stackful threads instead of a work-stealing scheduler.
- Remote monitors/links and remote stop are not implemented.
- `gen_server` sends decode failures silently (no reply → caller times out)
  rather than crashing the server.
