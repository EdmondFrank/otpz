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
exposition remain for v0.5.0. v0.2.0 Phase 1 (`src/gen_statem.zig`) is
implemented and tested (typed states/events, enter/terminate callbacks,
state/event timeouts, continue, deferred replies). Phase 2 (`src/supervisor.zig`)
is implemented and tested: dynamic child specs by id (start/terminate/restart/
delete), `auto_shutdown`, significant children, enforced `shutdown_ms` kill
paths, and inspect/observer tree metadata. Phase 3 (`src/application.zig`) is
implemented and tested: start phases and lifecycle hooks, included applications
with cycle detection and direct-stop guard, layered env (runtime > config >
defaults), topological `ensureAllStarted`, failure rollback, and node-shutdown
hooks in reverse start order. Phase 4 (`src/sys.zig`) is implemented and
tested: `.system`-envelope debug protocol with magic discriminator,
suspend/resume with control-only fiber wakeups, get/replace state hooks for
gen_server/gen_statem plus read-only snapshots for supervisors and the
application controller, lazy bounded trace rings (call/cast/state/suspend/
resume/terminate), generic runtime dispatch for custom behaviours, and
inspect/observer suspended+tracing metadata. Phase 5 (integration & docs) is
complete: `root.zig` exports `gen_statem` and `sys`; new tour examples
`06_dynamic_supervisor`, `07_application_lifecycle` and `08_sys` have build
steps; `examples/supervisor_tree.zig` now uses by-id dynamic children
(`startDynamicChild`/`terminateChildById`/`restartChild`/`deleteChild`); the
inspect snapshot test covers suspended/tracing processes, dynamic/significant
tree flags and app phases/included fields; README/DESIGN/ROADMAP are updated.
**v0.2.0 Behaviours & supervision is complete** (79 tests passing). Benchmarks
were refreshed for v0.2.0 with new gen_statem/supervisor/application/sys cases
and current cross-runtime tables (`bench/compare/RESULTS.md`, 2026-12-22).

## Completed milestone design — v0.2.0 Behaviours & supervision

v0.2.0 is complete (phases 1–5 landed, 79 tests passing); the design notes
below are kept as the implementation record. It was implemented in four
independently testable phases followed by integration/docs. Order mattered:
`gen_statem` first, then dynamic supervision (included applications and `sys`
status depend on it), application lifecycle, and finally the `sys` protocol
(which touches the scheduler).

### Phase 1 — `gen_statem` (`src/gen_statem.zig`)

Mirror the `gen_server.Server(Impl)` pattern with `gen_statem.Machine(Impl)`
declaration type:

```zig
pub const StateName = enum { idle, busy };
pub const State = struct { /* data */ };
pub const Request = ...;      // optional, default void
pub const Msg = ...;          // optional, default void
pub const Reply = ...;        // optional, default void
pub const Args = ...;         // optional, default void
pub const initial_state: StateName = .idle;

pub fn init(alloc, args) !State;              // or init_ctx(alloc, ctx, args)
pub fn handle_event(state: StateName, data: *State, ctx: *Context, event: Event) !Action;
pub fn enter(state: StateName, old: ?StateName, data: *State, ctx: *Context) !void; // optional
pub fn handle_continue(state: StateName, data: *State, ctx: *Context) !Action;      // optional
pub fn terminate(state: StateName, data: *State, reason: ExitReason) void;          // optional
pub fn deinit(data: *State, alloc: Allocator) void;                                // optional
```

- `Event` is a typed union: `call {from, ref, request}`, `cast`, `info {from, msg}`,
  `down {from, ref, reason}`, `exit {from, reason}`, `state_timeout`,
  `event_timeout`, `continue_`.
- `Action` fields: `state: ?StateName` (null keeps), `reply: ?Reply`,
  `state_timeout_ms: ?u32` (null unchanged, `0` cancels, `>0` arms),
  `event_timeout_ms: ?u32`, `continue_: bool`, `stop: ?ExitReason`.
- Timeouts use `Node.sendAfter` to self with a private tagged payload + token
  (stale timer messages after cancel are ignored). `state_timeout` is cancelled
  on state change; `event_timeout` is cancelled by any event. Call timeouts
  stay caller-side via `Machine.call(..., timeout_ms)` (late replies dropped);
  deferred replies use `ctx.replyTo` and the stored `{from, ref}`.
- `enter` runs after `init` (old state `null`) and on every actual state change;
  `terminate`/`deinit` mirror gen_server ordering. `Context` reuses
  `gen_server.Context`.
- Export `gen_statem` from `root.zig`; add tests for transitions/enter order,
  state vs event timeout cancel/rearm, calls/casts/infos, deferred reply,
  continue, crash/terminate, name registration, EDF round-trips and leak checks.

### Phase 2 — Supervisor dynamic specs & flags (`src/supervisor.zig`)

```zig
pub const AutoShutdown = enum { never, any_significant, all_significant };
pub const Spec = struct { ..., auto_shutdown: AutoShutdown = .never };
pub const ChildSpec = struct { ..., significant: bool = false };
```

- Slots become stateful (`spec`, `pid`, `mon_ref`, `dynamic`, `paused`),
  addressable by child `id`; duplicate ids rejected (`already_present`).
- New API (keeping existing `startChild` for `simple_one_for_one` and
  `terminateChild` by pid compatible):
  - `startDynamicChild(node, sup, spec, timeout_ms) !Pid` — dynamic spec under
    `one_for_one` / `one_for_all` / `rest_for_one`.
  - `terminateChildById(node, sup, id, timeout_ms) !void` — sets `paused`,
    stops the child, waits up to `shutdown_ms`, then brutal `kill` and waits
    for death before replying.
  - `restartChild(node, sup, id, timeout_ms) !Pid` — starts a paused/undefined
    child from its existing spec.
  - `deleteChild(node, sup, id, timeout_ms) !void` — removes an inactive slot;
    static and dynamic specs can be deleted in OTP style.
- Function pointers/args cannot be EDF-encoded: add a node-local, spinlocked
  spec handoff table (`token -> ChildSpec`). `startDynamicChild` registers a
  token, the supervisor copies the spec (duping `id`) into the slot and removes
  the entry; failures/timeouts and dead supervisors are swept. Document that
  `args` must outlive the child slot.
- Semantic changes: `terminate_child` is synchronous (child dead or killed
  before reply); `shutdown_ms = 0` means immediate kill; supervisor escalation
  and shutdown paths reuse the enforced stop path.
- `auto_shutdown`: significant children tracked; `any_significant` stops the
  supervisor (reason `shutdown`) when a significant child terminates without
  being restarted; `all_significant` does so when the last live significant
  child terminates without restart; a restarted significant child does not
  trigger shutdown. Exit reason is `shutdown`, not restart-intensity.
- Introspection: `ChildInfo`/`TreeNode` gain `significant`, `dynamic`,
  `shutdown_ms`, `auto_shutdown`; update `inspect.zig` + observer tree labels.
- Tests: dynamic add/terminate/restart/delete across strategies, id conflicts,
  synchronous shutdown timeout + kill, auto_shutdown modes, significant
  restart-vs-termination, `which_children`/`count_children` including dynamic.

### Phase 3 — Application lifecycle & layered env (`src/application.zig`)

- `AppState` adds `starting`; `App` adds `included: []const []const u8`,
  `phases: []const Phase`, and optional lifecycle hooks:
  - `Phase { name, args, run: ?fn(node, app, args) !void }`.
  - `Hooks { ctx, start(node, app, ctx) !StartResult, prep_stop, stop,
    start_phase(node, app, state, phase, args, ctx) }` where
    `StartResult { top: Pid, state: ?*anyopaque }`; default start uses
    `supervisor.Sup.start(node, app.spec, .{})`.
- Start sequence: validate deps/include graph (cycles → `CircularDependency`),
  start dependencies and included apps first (included in declaration order),
  start top (`.starting`), run phases in order, then `.running`. Any failure
  runs stop for started parts and rolls back to `.loaded`.
- `ensureAllStarted` topologically sorts the supplied app list and starts each
  once (idempotent); single `start` still requires deps running.
- Stop sequence: mark `.stopping`, call `prep_stop` once, stop top supervisor
  and wait for DOWN, call `stop`, then stop included apps in reverse order.
  Stopping an included app directly while its parent runs returns
  `error.IncludedApplication`. Node shutdown stops running apps in reverse
  start order, invoking `prep_stop`/`stop` best-effort.
- Included applications are started/stopped by the controller as a unit
  (sibling top supervisors) — documented divergence from OTP embedding them in
  the parent supervision tree.
- Layered env: per-app precedence runtime override > node config >
  `App.env` defaults (`setAppEnv(node, app, key, value, .config|.runtime)`,
  `getAppEnv`, `loadConfig`, snapshot effective env); existing global
  `putEnv`/`getEnv` stays compatible and app defaults are still merged there
  on start.
- `AppInfo`/`Snapshot` add phases completed, included / included_by, effective
  env; observer Applications view shows phases/included.
- Tests: phase order + failure rollback, prep_stop/stop ordering around top
  shutdown, included start/stop + direct stop rejection + cycles, layer
  precedence + legacy env compatibility, node shutdown hooks, topological
  ensureAllStarted, leak checks.

### Phase 4 — `sys` debug protocol & suspended processes (`src/sys.zig`, `src/runtime.zig`)

- New `sys` protocol over `.system` envelopes (priority `.max`, EDF encoded
  with a discriminator so hotload's empty system payload is unaffected):
  `get_state`, `replace_state`, `suspend`, `resume`, `get_status`, `trace`,
  `get_log`.
- Runtime:
  - `Proc` adds `suspended: bool` and a lazily allocated trace ring pointer;
    `stateName()` reports `suspended`.
  - Call path gains a `.system` envelope variant (`callSystem`/kind parameter
    through `callRaw`/`fiberCall`/`externalCall`) so sys calls work while
    suspended; `sendReply` is unchanged.
  - `Behavior.VTable` gains optional `handle_system`; `.system` envelopes route
    to it when present, else keep existing `handle` path (hotload compatible).
  - Fiber loop while suspended processes only `.system`/`.stop` control
    messages (and brutal kill), leaving normal mailboxes queued; `mbWake`
    wakes on control messages or resume.
  - Optional tracing appends fixed-size ring entries for receive/call/cast/
    info/down/exit/system/suspend/resume/terminate (plus behavior state-change
    hook); ring freed on disable or process teardown.
- `sys.zig`: public API `getState`, `replaceState` (EDF state value or custom
  hooks), `suspend`, `resume`, `getStatus` (pid, name, behaviour, state name,
  suspended, mailbox length, reductions, links/monitors, trace flag),
  `trace(node, pid, on, timeout_ms)`, `getLog`. Shared `sys.dispatch` handles
  control ops and invokes per-behaviour state hooks; unsupported operations
  reply `error_name = "unsupported"`.
- Implement hook wiring plus state snapshots for `gen_server`, `gen_statem`
  (state name + data + state transitions), `supervisor` (spec/children) and
  the application controller; custom behaviours without hooks still get
  suspend/resume/get_status.
- Inspect/observer: expose `suspended` and `trace` on process info and add UI
  badges; sys is the future manage-plane backend for observer.
- Tests: suspend queues calls/casts and resume delivers them; sys calls succeed
  while suspended; get/replace state on gen_server & gen_statem; status fields;
  trace log records call/cast/state transition; unsupported hooks; kill while
  suspended; ring leak checks.

### Phase 5 — Integration & docs

- `root.zig` exports `gen_statem`, `sys`; `build.zig` adds tour/example steps
  (`05_gen_statem`, dynamic supervisor / lifecycle / sys demos); convert
  `examples/supervisor_tree.zig` or `tour/02` to dynamic children and a tour
  application example to phases/hooks/included/env.
- Update `inspect.zig`, `observer.zig`, `observer_ui.html` and tests for new
  app/supervisor/process fields; update `README.md`, `DESIGN.md` (close the
  behaviour/supervision simplifications) and ROADMAP status/test counts.
- Verification gate: `zig fmt --check`, `zig build`, `zig build test`, run the
  new examples, and keep benchmark smoke runs green.

### Sequencing & risks

1. `gen_statem` is self-contained on the existing `Behavior` vtable.
2. Supervisor changes are isolated to `supervisor.zig` plus inspect fields;
   do them before application inclusion so lifecycle tests can use them.
3. Application lifecycle depends on supervisor shutdown semantics only for
   timeouts; hooks/env are independent.
4. `sys` is last because suspension and system-call routing touch the scheduler
   and must keep hotload's `.system` path intact; trace ring allocation must
   stay lazy to preserve the 100k-process memory profile.
5. Risk: EDF state encoding in `get_state`/`replace_state` requires state types
   to be encodable; provide optional custom hooks (`sys_get_state` /
   `sys_set_state`) and keep the default EDF path only for encodable states.

## Next milestone design — v0.3.0 Distribution & clustering

v0.1.0 runtime foundations and v0.2.0 behaviours/supervision are complete.
The next milestone hardens distribution beyond the current plain-TCP
hello/deliver/event_* frames.

### Phase 1 — Wire security, framing and limits

- Version the wire header (`[u32 len][u8 ftype][body]`) and document the frame
  catalogue; add cookie challenge-response (nonce/HMAC, no cleartext cookie),
  optional TLS, optional frame compression, and configurable frame size / peer
  / queue limits with clear error frames.
- Keep `dist.callByName`/`sendByName` and remote pid routing compatible where
  possible; add bad-cookie and plaintext-regression tests.

### Phase 2 — Remote process operations

- Remote `monitor`/`demonitor` and `link`/`unlink` with DOWN/EXIT propagation
  and disconnect handling; remote spawn (registered spawnable modules), remote
  stop and remote application start/stop control frames.

### Phase 3 — Topology and discovery

- Automatic reconnect with backoff, node-up/node-down events and peer liveness;
  multi-hop routing with static routes and registrar-style discovery;
  distributed name lookup and process groups.
- Two-node and three-node mesh tests plus disconnect/reconnect coverage.

### Phase 4 — Codec, integration and docs

- EDF HashMap/map support and a documented wire format; remote-spawn and
  remote-monitor examples; refresh cross-runtime and distributed pub/sub
  benchmarks; update README/DESIGN/ROADMAP status.

### Risks

- Wire changes must be versioned before frames grow; reconnect must not
  duplicate delivery; remote monitors/links depend on v0.1 kill/exit semantics.

## Cross-cutting tracks

- **CI gates:** `zig fmt --check`, `zig build`, `zig build test`, plus benchmark
  smoke runs; add Linux and aarch64 jobs.
- **Benchmarks:** extend `bench/compare` with each new feature dimension
  (preemption fairness, 100k processes, reconnect latency); v0.1.0 covered
  kill/timers/`handle_continue` and the 100k memory profile, v0.2.0 added
  `gen_statem.cast`, `supervisor.dynamic`, `application.start+stop` and the
  `sys.*` cases, and `bench/compare/RESULTS.md` was refreshed on 2026-12-22.
- **Docs:** shrink DESIGN.md "Deliberate simplifications" as gaps close; update
  README caveats per release.
- **Compatibility:** fiber assembly stays x86_64/aarch64; version the wire
  format before v0.3 adds frames.

## Sequencing and dependencies

1. **v0.1.0 and v0.2.0** are complete; **v0.3.0** is the next milestone.
2. **v0.3.0** depends on v0.1 exit semantics (remote links/monitors need
   trap-exit/kill) and a stable mailbox.
3. **v0.4.0** depends on v0.2 behaviour hooks and v0.3 remote control frames.
4. **v0.5.0 / v0.6.0** can interleave once the runtime is stable.
5. **Risks:** Zig 0.17 API churn; stack growth and context-switch portability;
   time-slice preemption is cooperative (not hard real-time); interoperability
   with Erlang ETF or Go Ergo wire formats is out of scope unless requested.
