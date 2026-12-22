# otpz Roadmap

Baseline at time of writing: `gen_server`, 4-strategy supervisors, application
controller, local + distributed events, TCP distribution, in-process hot
loading, basic logging and metrics, and the existing `zig build test` suite.

The plan closes the gaps identified against Erlang/OTP and Ergo Framework
v3.3, ordered by dependency and risk.

| Milestone | Theme | Key deliverables | Exit criteria |
|---|---|---|---|
| **v0.1.0** | Runtime foundations | Time-slice / reduction-budget preemption in the scheduler (yield CPU-bound fibers); lazy/pooled small fiber stacks with optional growth and a higher `max_procs`; mailbox priority envelopes, selective receive with timeout, configurable bound + overflow policy; actor timer API (`sendAfter`, named timers) on the timer heap; untrappable brutal `kill`; `gen_server` `handle_continue`, timeout return actions, `process_info`-style introspection | A CPU-bound fiber cannot starve siblings; 100k idle-process benchmark; preemption and selective-receive tests; existing benchmarks hold |
| **v0.2.0** | Behaviours & supervision | `gen_statem` (states, events, state/call timeouts, enter/terminate callbacks); dynamic supervisor specs (`deleteChild`, `restartChild` / replace spec, `auto_shutdown`, significant children, enforced `shutdown_ms`); application lifecycle (start phases, `prep_stop`/`stop`, included applications, layered env/config); `sys` debug protocol (get/replace state, suspend/resume, lifecycle trace) | State-machine and dynamic-supervision test suites; examples converted to use them |
| **v0.3.0** | Distribution & clustering | Remote monitor/link, remote spawn, remote stop, remote application start; automatic reconnect with backoff and node up/down events; multi-hop routing, static routes and registrar-style discovery; cookie challenge-response, optional TLS, frame compression, configurable limits; distributed name lookup and process groups; EDF HashMap/map support; documented wire format | Two-node and three-node mesh tests; disconnect/reconnect test; bad-cookie and plaintext regression test; remote-spawn and remote-monitor examples |
| **v0.4.0** | Hot code loading & releases | Hot upgrade integrated with `gen_server`/`gen_statem` (`code_change` callbacks, suspend/resume during upgrade); version registry lifecycle (old/current, sticky modules, purge rules); appup-style release plans (application upgrade/downgrade); pluggable native module loader interface; distributed application controller (takeover/failover) | Upgrade test with live callers across versions; appup upgrade example; downgrade test |
| **v0.5.0** | Observability & ops | Logger handlers/filters, JSON output, per-module levels, file sink with rotation, crash/SASL-style reports; metrics histograms/summaries, Prometheus exposition and minimal HTTP endpoint; process send/receive/call tracing with ring buffer; node/process introspection API, crash dumps, observer/CLI consumer | Metrics endpoint and tracing tests; logging handler tests; refreshed benchmark regression report |
| **v0.6.0** | Ecosystem & Ergo parity extras | Worker pool (`act.Pool`-like) and meta process layer; in-memory key-value store / `persistent_term`-like config cache; meta components (cron, lock manager, leaderboard, node monitor); pipeline/stage and saga helpers; JSON codec alongside EDF; scaffolding CLI / example project template | Each component has tests and a tour example; API docs published |
| **v1.0.0** | Stabilization | API freeze and semver policy; wire-format v1 freeze; packaging and docs site; full benchmark matrix (local, network, memory, pub/sub); portability CI matrix (macOS/Linux, x86_64/aarch64) | No P0/P1 gaps from the comparison remain; benchmarks published; docs reviewed |

Status: the node/process introspection API and embedded observer (JSON API,
single-page UI, read/manage planes) landed in `src/inspect.zig` and
`src/observer.zig`. Inspect now exposes schema-versioned node runtime stats,
process ranking/filtering/pagination by reductions, estimated memory and
mailbox depth, relation/child detail, `/api/overview`, `/api/registry` and a
Voyager-inspired UI; tracing, heap/goroutine-style profilers and Prometheus
exposition remain. From v0.1.0, untrappable `Node.kill`, the timer API
(`sendAfter`/`sendEvery`/named timers via `Node.startTimer`), and gen_server
`handle_continue`/`handle_timeout`/timeout return actions have landed, with
dedicated tests and benchmark cases (`runtime.send_after+cancel`,
`runtime.send_timer.fire`, `gen_server.continue`, `runtime.kill+wait`);
cooperative reduction budgets (`NodeOptions.reduction_budget`,
`runtime.bumpReductions`), priority mailboxes (`types.MessagePriority`,
`runtime.sendPriority`/`castPriority`, `SpawnOptions.send_priority`),
selective receive with timeout (`runtime.receive`), bounded mailboxes with
`drop_new`/`drop_oldest` overflow policy (`mailbox_max = 0` is unbounded),
and a lazy slab stack pool plus chunked `Proc` allocator with a higher default
`max_procs` (262,144) and per-spawn stack sizes have landed, including a
100k idle-process `bench-memusage --procs 100000 --stack-bytes 4096` run.
v0.1.0 runtime foundations are complete; tracing, profilers and Prometheus
exposition remain for v0.5.0.

## Cross-cutting tracks

- **CI gates:** `zig fmt --check`, `zig build`, `zig build test`, plus benchmark
  smoke runs; add Linux and aarch64 jobs.
- **Benchmarks:** extend `bench/compare` with each new feature dimension
  (preemption fairness, 100k processes, reconnect latency) and keep
  `bench/compare/RESULTS.md` current.
- **Docs:** shrink DESIGN.md "Deliberate simplifications" as gaps close; update
  README caveats per release.
- **Compatibility:** fiber assembly stays x86_64/aarch64; version the wire
  format before v0.3 adds frames.

## Sequencing and dependencies

1. **v0.1.0 → v0.2.0** are independent of network work and can proceed in
   parallel.
2. **v0.3.0** depends on v0.1 exit semantics (remote links/monitors need
   trap-exit/kill) and a stable mailbox.
3. **v0.4.0** depends on v0.2 behaviour hooks and v0.3 remote control frames.
4. **v0.5.0 / v0.6.0** can interleave once the runtime is stable.
5. **Risks:** Zig 0.17 API churn; stack growth and context-switch portability;
   time-slice preemption is cooperative (not hard real-time); interoperability
   with Erlang ETF or Go Ergo wire formats is out of scope unless requested.
