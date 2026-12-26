# otpz Roadmap

**Next: v1.0.0 — production stabilization.** All five v0.9.0 phases
are implemented. See the [phase benchmarks](bench/compare/RESULTS.md) for
verification scope. Milestone completion does not imply a published release.

The [Erlang/OTP documentation](https://www.erlang.org/doc/readme.html) and
[OTP Design Principles](https://www.erlang.org/doc/system/design_principles.html)
guide behaviour and failure semantics. Ergo v3.3 informs the Zig API and EDF.
See [DESIGN.md](DESIGN.md) for current mappings and architectural boundaries.

| Milestone | Theme | Key deliverables | Exit criteria |
|---|---|---|---|
| **v0.1.0** | Runtime foundations | Time-slice / reduction-budget preemption in the scheduler (yield CPU-bound fibers); lazy/pooled small fiber stacks with optional growth and a higher `max_procs`; mailbox priority envelopes, selective receive with timeout, configurable bound + overflow policy; actor timer API (`sendAfter`, named timers) on the timer heap; untrappable brutal `kill`; `gen_server` `handle_continue`, timeout return actions, `process_info`-style introspection | A CPU-bound fiber cannot starve siblings; 100k idle-process benchmark; preemption and selective-receive tests; existing benchmarks hold |
| **v0.2.0** | Behaviours & supervision | `gen_statem` (states, events, state/call timeouts, enter/terminate callbacks); dynamic supervisor specs (`deleteChild`, `restartChild` / replace spec, `auto_shutdown`, significant children, enforced `shutdown_ms`); application lifecycle (start phases, `prep_stop`/`stop`, included applications, layered env/config); `sys` debug protocol (get/replace state, suspend/resume, lifecycle trace) | State-machine and dynamic-supervision test suites; examples converted to use them |
| **v0.3.0** | Secure distribution & remote processes | Versioned transport, authentication, TLS, node lifecycle, remote monitors/links, spawn, stop and typed RPC | Two- and three-node failure tests pass without stale references or leaked calls |
| **v0.4.0** | Cluster coordination & discovery | Distributed names, groups, peer discovery, routing and application failover | Partition and rejoin tests demonstrate documented membership and conflict policies |
| **v0.5.0** | Shared storage & standard behaviours | Typed tables, read-mostly configuration, event handlers, registry and worker pools | Ownership transfer, cleanup and overload tests pass |
| **v0.6.0** | Observability & diagnostics | Structured logging, crash reports, tracing, metrics export and inspection CLI | Diagnose restart loops, mailbox growth and memory pressure without application changes |
| **v0.7.0** | Hot upgrades & release management | State migration, release plans, rollback and rolling upgrades | Upgrade and downgrade with live callers; recover from a failed migration |
| **v0.8.0** | Testing & fault injection | Reusable multi-node harness, test clock, fault injection, fuzzing and soak tests | Reproduce a seeded failure and verify resource cleanup |
| **v0.9.0** | Ecosystem & performance | Pipelines, sagas, JSON, scaffolding, scheduler and allocator tuning | Run generated examples and publish throughput and tail-latency comparisons |
| **v1.0.0** | Production stabilization | API and wire stability, packaging, portability, security review and deployment guides | Compatibility, platform and performance gates pass; publish docs and benchmarks |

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
exposition remain for v0.6.0. v0.2.0 Phase 1 (`src/gen_statem.zig`) is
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

## Completed milestone design — v0.3.0 Secure distribution & remote processes

Today `src/dist.zig` supports named calls and sends, remote PID routing and
pub/sub over TCP. Phase 1 implements [wire v1](DESIGN.md#distribution-wire-v1).
Use verified TLS outside trusted networks. See tours 09 and 10.

### Phase 1 — Wire protocol and security (complete)

- Document the existing `[u32 len][u8 ftype][body]` framing. Version the
  handshake and negotiate capabilities before adding control frames. Reject
  unsupported versions without falling back to cleartext cookies.
- Authenticate both peers with fresh nonces and HMAC. Use verified TLS for
  transport confidentiality and integrity; cookie authentication alone does
  not protect subsequent traffic.
- Bound frame size, peers, queued bytes and connection/handshake duration.
  Reject oversized frames before allocation. Add EDF map/HashMap round trips.
- Preserve `callByName`, `sendByName`, remote PID routing and event delivery
  at the API level. Document wire incompatibilities separately.

### Phase 2 — Node lifecycle (complete)

- Distinguish a node's identity, its incarnation after restart and each peer
  connection. Use heartbeats and deadlines to detect unresponsive peers.
- Add node subscriptions and `nodeup`/`nodedown` transitions. On disconnect,
  fail pending calls promptly and release connection-owned resources.
- Reconnect with bounded exponential backoff and jitter. Test delayed frames
  and stale disconnect callbacks against a replacement connection.

### Phase 3 — Remote process operations (complete)

- Implement remote `monitor`/`demonitor` and `link`/`unlink` with `DOWN` and
  `EXIT` propagation. Reuse local trap-exit and kill semantics. Test process
  exit racing disconnect, monitor cancellation and unlink.
- Add `spawn`, `spawn_link` and `spawn_monitor` for explicitly registered
  behaviours. Establish links or monitors before reporting spawn success.
  Authorize remote spawn and stop separately from peer authentication.

### Phase 4 — RPC and integration (complete)

- Add typed `rpc.call`, `rpc.cast`, `rpc.multicall`, asynchronous request
  handles and response collection. Distinguish timeout, transport failure and
  remote errors; report multicall outcomes per node.
- Add remote spawn and monitor tours. Run two-node disconnect tests and
  three-node tests where one peer fails while another continues serving calls.
- Refresh network and distributed pub/sub benchmarks and document the wire
  format, upgrade requirements and failure semantics.

### Release acceptance criteria

- [x] Captured handshakes contain no plaintext cookie. Bad credentials,
      untrusted certificates and incompatible versions fail closed.
- [x] Oversized frames, stalled handshakes and full queues respect limits.
- [x] Each active monitor gets one terminal notification even if exit races
      disconnect. Remote links honor `trap_exit`.
- [x] Unauthorized spawn and stop requests have no side effects.
- [x] Reconnect neither replays messages nor revives stale PIDs. Repeated
      partitions leave no pending calls or monitors from the lost connection.
- [x] Two- and three-node tests, examples and local regression benchmarks pass.

## Completed milestone design — v0.4.0 Cluster coordination & discovery

**Phase 1 — static peers and pluggable discovery (complete).** Explicit,
additive refresh with bounded candidates and authenticated name checks.

**Phase 2 — distributed names (complete).** The opt-in directory resolves
exported names across direct peers. Lowest node ID wins among visible claims;
no consensus or automatic termination. Three-node tests cover partition,
rejoin, withdrawal and owner exit. See [global](https://www.erlang.org/doc/apps/kernel/global.html).

**Phase 3 — process groups (complete).** Counted membership and subscriptions
([pg](https://www.erlang.org/doc/apps/kernel/pg.html)), including cleanup and
reconciliation on reconnect. Direct peers only; see [wire semantics](DESIGN.md#distribution-wire-v1).

**Phase 4 — distributed applications (complete).** Single-coordinator
start/stop and acknowledged takeover, with externally fenced failover. Tests
cover partition, rejoin, stale generations, delayed start and failed drain.
[Ownership limits](DESIGN.md#distributed-application-ownership) exclude
unattended election and recovery after coordinator loss.

## Follow-on milestones

### v0.5.0 — Shared storage & standard behaviours (complete)

- **Phase 1 (complete):** [ETS](https://www.erlang.org/doc/apps/stdlib/ets.html)-inspired
  typed sets, access permissions, atomic updates, ownership transfer and exit
  cleanup. Tests cover concurrent readers during owner exit and writer contention.
- **Phase 2 (complete):** [persistent_term](https://www.erlang.org/doc/apps/erts/persistent_term.html)-inspired
  byte cache with immutable leases, bounded storage and safe replacement.
- **Phase 3 (complete):** local registry metadata, atomic subscription snapshots,
  name reuse, watcher cleanup and concurrent lookup tests.
- **Phase 4 (complete):** [gen_event](https://www.erlang.org/doc/apps/stdlib/gen_event.html)-inspired
  ordered dispatch, supervised recovery, owner monitoring and pub/sub integration.
- **Phase 5 (complete):** bounded FIFO admission, worker state recovery,
  deadline and overload tests. See `zig build bench -- --pool`.

### v0.6.0 — Observability & diagnostics (complete)

- **Phase 1 (complete):** filtered text/JSON handlers, size rotation, field
  redaction and supervisor/application failure reports. See `zig build bench -- --logging`.
- **Phase 2 (complete):** extended inspect and observer snapshots with
  scheduler load, mailbox pressure, arena retention, histograms and Prometheus export.
- **Phase 3 (complete):** bounded kind/sender tracing, metadata-only observer
  snapshots and read-only `otpz-diag` CLI.
- **Phase 4 (complete):** opt-in, bounded abnormal-exit snapshots, exclusive
  JSON export, read-only observer and CLI integration. See `zig build bench -- --dumps`.

### v0.7.0 — Hot upgrades & release management (complete)

1. [x] Typed `gen_server` and `gen_statem` state migration: bounded local
   `code_change` batches, ownership, suspension preservation and rollback.
2. [x] Enforce two resident versions, track starts and migrations, and refuse
   purge while old code is referenced. Report failed or timed-out upgrades.
3. [x] Plan dependency-ordered local upgrades and reverse downgrades with
   `otp.release`; commit typed state across application groups atomically.
4. [x] Exercise rolling EDF service upgrades over live RPC sessions and add
   a trusted host loader interface with version-scoped leases. This tests
   mixed application versions, not different wire protocols or a platform ABI.

See [Release Handling](https://www.erlang.org/doc/system/release_handling.html).

### v0.8.0 — Testing & fault injection (complete)

1. [x] Reusable `otp.testing.Cluster` fixtures with ephemeral listeners,
   isolated identities, bounded peer waits and partial-start cleanup.
2. [x] Manual scheduler clock, stable equal-deadline ordering, non-intrusive
   mailbox and timer assertions, and deadline-preserving selective receive.
3. [x] Inject bounded send/cast delays and drops, bidirectional peer partitions,
   actor crashes and supervisor-driven restarts.
4. [x] Seeded lifecycle tests, generated valid EDF decoder inputs and
   leak-checked soak runs. Report replay commands and recent lifecycle events.
   Coverage is generative, not arbitrary-byte or coverage-guided fuzzing.

### v0.9.0 — Ecosystem & performance (complete)

1. [x] Typed pipeline stages with bounded admission, filtering, per-worker
   state, end-to-end deadlines and a runnable example.
2. [x] Local typed saga helpers with reverse-order compensation, primary and
   compensation failure reporting, and a runnable checkout example.
3. [x] Opt-in typed JSON alongside EDF, with owned and borrowed decoding,
   observer PID compatibility and cross-codec tests.
4. [x] Offline `zig build new -- NAME` generator with tested counter and
   pipeline examples, exclusive publication and a local otpz dependency.
5. [x] Profile scheduler and allocator changes against local and loopback
   calls; publish throughput and p50/p95/p99 in [results](bench/compare/RESULTS.md).

### v1.0.0 — Production stabilization

Freeze the public API and wire v1 with semver and cross-version tests. Review
security defaults and resource limits, set benchmark regression budgets and
verify macOS/Linux on x86_64/aarch64. Publish packages, API documentation,
migration guides, deployment instructions and the full benchmark matrix.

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
