# otpz — Erlang/OTP application framework for Zig 0.17

A Zig port (std-only by default) of the Erlang OTP application framework, modelled on
Ergo Framework v3.3 (gen_server ↔ `gen.ProcessBehavior`, supervisor ↔
`act.Supervisor`, application ↔ `gen.ApplicationSpec`, EDF ↔ `app/encoding/edf`).

```
src/
  types.zig        Pid, Ref, ExitReason, Payload, Envelope
  edf.zig          EDF v1 binary codec (reflection-based encode/decode/deinit)
  runtime.zig      Node: process table, mailbox, calls/replies, links, monitors
  gen_server.zig   gen_server behaviour (typed over State/Request/Msg/Reply)
  gen_statem.zig   gen_statem behaviour (states, events, timeouts, enter/terminate)
  supervisor.zig   one_for_one / one_for_all / rest_for_one / simple_one_for_one,
                   restart types, restart intensity, dynamic specs by id,
                   auto_shutdown, significant children, enforced shutdown_ms
  application.zig  application controller: topological ensure_all_started,
                   lifecycle phases/hooks, included apps, layered env,
                   start types (permanent/transient/temporary), which_applications
  sys.zig          sys debug protocol: get/replace state, suspend/resume,
                   status, bounded trace ring, suspended-loop control messages
  events.zig       event pub/sub: register/monitor/send, local + distributed
                   fan-out with subscription sharing
  dist.zig         TCP wire protocol: versioned HMAC handshake, deliver and event
                   frames, send/cast/call by registered name, remote pid routing
  remote.zig       process relations and remote operation policy
  rpc.zig          typed calls, casts, request handles and multicall
  hotload.zig      two-version module registry: load / start / upgrade / purge
  log.zig          level-filtered logger (stderr / capture sink)
  metrics.zig      atomic counters + named counter/gauge registry
  inspect.zig      observer snapshots: node, processes, apps, tree, events, network, logs
  observer.zig     embedded HTTP observer: JSON API + single-page UI + manage plane
build.zig          `zig build test`, `zig build bench`, `zig build run-*`
examples/demo.zig  supervised app + crash recovery + hot upgrade + metrics
examples/          ping_pong, supervisor_tree, distributed demos
bench/main.zig     EDF / runtime / metrics benchmarks (+ serial-suite shapes)
bench/ping.zig     ping suite aligned with ergo-services/benchmarks/ping
bench/memusage.zig memory usage per process (upstream memusage suite)
bench/pubsub.zig   distributed pub/sub benchmark (upstream 1M subscribers)
bench/compare/     otpz vs Go Ergo vs Elixir harness, run.sh and RESULTS.md
```

## Generate a project

From the otpz checkout with Zig 0.17.0, create a new child directory:

```sh
zig build new -- demo-app
cd demo-app
zig build test
zig build run       # counter: 5
zig build pipeline  # positive total: 8
```

The starter uses `..` as its local otpz dependency. No download is needed.
If you move it, update the path in `build.zig.zon`. `zig build` installs
`zig-out/bin/counter` in the generated project.

Use a fresh name of 1–64 lowercase ASCII letters, digits, hyphens or
underscores, starting with a letter. Hyphens become underscores in the Zig
package identifier. Keywords, reserved names and paths are rejected. The
generator never replaces an existing destination, even an empty directory.

## Quick start

```zig
const Counter = struct {
    pub const State = struct { n: i64 = 0 };
    pub const Args = struct { start: i64 = 0 };
    pub const Request = union(enum) { add: i64, get };
    pub const Reply = i64;
    pub fn init(alloc: std.mem.Allocator, args: Args) !State { _ = alloc; return .{ .n = args.start }; }
    pub fn handle_call(state: *State, ctx: *gen_server.Context, from: Pid, ref: Ref, req: Request) !gen_server.CallAction(Reply) {
        _ = .{ ctx, from, ref };
        switch (req) {
            .add => |d| { state.n += d; return .{ .reply = state.n }; },
            .get => return .{ .reply = state.n },
        }
    }
};
const CounterSrv = gen_server.Server(Counter);

const node = try Node.init(alloc, init.io, "demo@127.0.0.1:49160", .{ .log_level = .info });
defer node.deinit();
const pid = try CounterSrv.start(node, .{ .start = 10 }, .{ .name = "counter" });
const req: Counter.Request = .{ .add = 5 };
const n = try CounterSrv.call(node, pid, req, 1000); // 15
```

## Behaviours & supervision (v0.2.0)

- **`gen_statem`** — `gen_statem.Machine(Impl)` with `StateName`, `State`, typed
  `Event` (`call`, `cast`, `info`, `down`, `exit`, `state_timeout`,
  `event_timeout`, `continue_`) and `Action` (`state`, `reply`,
  `state_timeout_ms`, `event_timeout_ms`, `continue_`, `stop`); optional
  `enter`/`terminate`/`handle_continue`/`deinit`. See
  `examples/tour/05_gen_statem.zig`.
- **Dynamic supervision** — supervisors address slots by id:
  `startDynamicChild(node, sup, spec, timeout_ms)`,
  `terminateChildById`, `restartChild`, `deleteChild` under
  `one_for_one`/`one_for_all`/`rest_for_one` (`simple_one_for_one` keeps
  `startChild`/`terminateChild`). `Spec.auto_shutdown`
  (`never`/`any_significant`/`all_significant`) and `ChildSpec.significant`
  stop the supervisor with reason `shutdown`; `ChildSpec.shutdown_ms` is
  enforced (stop, wait, then kill). See `examples/tour/06_dynamic_supervisor.zig`.
- **Application lifecycle** — `App` adds `phases` (`Phase { name, args, run }`),
  lifecycle `Hooks` (`start`, `start_phase`, `prep_stop`, `stop`) returning
  `StartResult { top, state }`, `included` applications (started first, stopped
  in reverse, direct stop rejected with `error.IncludedApplication`) and a
  layered env (`runtime > config > App.env`) via `setAppEnv`, `loadConfig` and
  `getAppEnv`. `ensureAllStarted` topologically sorts the supplied apps and
  rolls back partially started apps on failure. See
  `examples/tour/07_application_lifecycle.zig`.
- **`sys` debug protocol** — over `.system` envelopes: `sys.getStatus`,
  `sys.getState`, `sys.replaceState`, `sys.@"suspend"`/`sys.@"resume"`,
  `sys.trace` and `sys.getLog`. `gen_server` state uses EDF or custom
  `sys_get_state`/`sys_set_state` hooks; `gen_statem` uses
  `sys.StateSnapshot(State)` (state name + data); supervisors and the
  application controller expose read-only snapshots. Suspended processes queue
  normal messages while control messages still run; trace rings are lazily
  allocated (256 entries) and freed on disable or exit. See
  `examples/tour/08_sys.zig`.

## Typed tables (v0.5.0 Phase 1)

Create an ETS-inspired set inside a process callback. Share its ID with local
processes, not the node pointer. Example with a `gen_server` context:

```zig
const Counters = otp.ets.Table([]const u8, i64);
const counters = try Counters.create(ctx.node, .{ .access = .public, .max_entries = 1024 });
try counters.put("requests", 0);
const total = try counters.add("requests", 1);
```

A local reader can reconstruct `Counters{ .node = node, .id = id }`. Handles
are valid only until node teardown. Join external threads before `Node.deinit`.
The owner can `giveAway` to another live local PID or `drop` the table. Owner
exit drops all remaining tables; stale operations return `error.TableGone`.

- `private`: owner only. `protected` (default): shared reads, owner writes.
  `public`: shared reads and writes. External threads are never owners.
- Use pointer-free values and hashable value keys or `[]const u8` keys. String
  keys are copied. `get` and `take` return optional values, not borrowed pointers.
- `insertNew`, `compareExchange`, `take` and checked integer `add` are atomic
  per operation. Overflow leaves the old value intact. The default limit is
  65,536 distinct entries; replacement at capacity is allowed.

Run `zig build bench -- --tables` for uncontended lookup and increment timings.

## Read-mostly configuration (v0.5.0 Phase 2)

`node.persistent_term` stores immutable byte values under nonempty byte keys.
It is node-local, independent of application environment layers and never
written to disk. `put` copies inputs and returns false for an unchanged value.

```zig
_ = try node.persistent_term.put("region", "east");
if (node.persistent_term.get("region")) |value| {
    var lease = value;
    defer lease.release();
    const region = lease.bytes(); // valid through replacement or erase
    _ = region;
}
```

Treat each lease as single-owner. Never independently release copies or keep a
slice past release. Release all leases and join external users before node
teardown. `erase` returns whether the key existed. `stats()` reports entries,
charged bytes and leases. Configure `NodeOptions.persistent_term.max_entries`
(default 4,096) and `max_bytes` (16 MiB). Pinned old values still count, so
`error.CacheFull` can mean a reader must release its lease. Failed updates
preserve the published value. Use `zig build bench -- --tables` for timings.

## Local registry (v0.5.0 Phase 3)

`otp.registry` extends the local name table. Named spawns and `Node.registerName`
start with empty metadata. `register` publishes a name and copied bytes together.
`update` and `unregister` check the expected PID, so stale calls cannot change a
replacement process. This is a consistency check, not caller authentication.

```zig
const r = otp.registry;
const sub = try r.subscribe(node, "worker", watcher, alloc);
defer r.unsubscribe(node, watcher, sub.ref) catch {};
defer if (sub.initial) |entry| entry.deinit(alloc);
try r.register(node, "worker", worker, "ready");
try r.update(node, "worker", worker, "busy");
```

The watcher receives `r.Event` through `handle_info` with `ref`, `name`, `pid`,
`metadata` and `kind` (`registered`, `updated`, `unregistered`, `exited`).
Removal events include the last metadata. Watches survive name reuse, but end
when the watcher exits. Unsubscribe does not flush queued messages. Mailbox
overflow can drop notifications; recover with `r.lookup(node, name, alloc)`.
Free each non-null snapshot with `entry.deinit(alloc)`. Metadata is local only.
`NodeOptions.registry` defaults to 4,096 `max_metadata_bytes` per name and
4,096 `max_subscriptions` per node.

## Stateful event handlers (v0.5.0 Phase 4)

`otp.gen_event.Manager(E)` dispatches events in handler installation order.
Define `Impl.State`, `init(alloc) !State` and `handle_event(*State, E)
!otp.gen_event.Action` returning `.keep` or `.remove`. Optional hooks are
`terminate(*State, otp.gen_event.Reason)` and `deinit(*State, alloc)`.

```zig
const M = otp.gen_event.Manager(u32);
const catalog = [_]M.Handler{M.handler(CounterHandler, 1)};
const pid = try M.Server.start(node, &catalog, .{});
const added = try M.Server.call(node, pid, .{ .add_supervised = .{
    .id = 1, .owner = watcher, .max_restarts = 2,
} }, 1000);
if (added.status != .ok) return error.HandlerNotInstalled;
const report = try M.Server.call(node, pid, .{ .notify = 5 }, 1000);
```

Keep the catalog alive through manager shutdown. `.add`, `.delete`, `.stats`
and `.notify` are local requests. `M.Server.cast(node, pid, value)` dispatches
asynchronously. Subscribe the manager to existing typed pub/sub events with
`otp.events.monitorEvent`. Copy borrowed event data before retaining it.

A returned handler error does not stop sibling handlers. Supervised handlers
restart with fresh state up to their lifetime budget, without replaying the
failed event. The local owner receives `otp.gen_event.Notice` via `handle_info`;
owner exit removes the handler. Ordinary handlers are removed on error. All
callbacks share the manager fiber: do not block or synchronously call it from
a callback. Run `zig build bench -- --events` for dispatch benchmarks.

## JSON documents (v0.9.0 Phase 3)

Use `otp.json` at application boundaries. Actors and distribution still use EDF.

```zig
const Update = struct { pid: otp.Pid, label: []const u8 };
const doc = try otp.json.decode(Update, alloc, input);
defer doc.deinit();
const output = try otp.json.encode(alloc, doc.value);
defer alloc.free(output);
```

`decode` copies strings. `decodeBorrowed` may reference the original bytes:
keep them alive and unchanged until `doc.deinit()`. Both return a single-owner
`std.json.Parsed(T)`; release it exactly once, including for borrowed data.
Do not pass a parsed value to `edf.deinit`. `encode` returns caller-owned bytes.

- Typed structs reject duplicate and unknown fields; defaults apply to omitted
  fields. Use the observer's `"<0.node.id>"` format for PIDs.
- Integers outside ±(2⁵³ − 1) encode as decimal strings for exact interchange.
  Use typed integer fields on decode. Nonfinite floats are not portable JSON.
- Documents are limited to 1 MiB. Input is checked before parsing; output is
  checked after serialization. Use a bounded allocator for a hard memory limit.

See [Tour 13](examples/tour/13_json.zig) or run `zig build bench -- --json`.

## Local sagas (v0.9.0 Phase 2)

`otp.saga.Saga(Context)` runs 1–32 named steps on the calling thread.
Each callback receives `*Context` and returns `!void`. Store receipts needed
for compensation in that context. See [the checkout example](examples/tour/12_saga.zig).

```zig
const Checkout = otp.saga.Saga(Order);
const steps = [_]Checkout.Step{
    .{ .name = "stock", .apply = Order.reserve, .compensate = Order.release },
    .{ .name = "payment", .apply = Order.charge, .compensate = Order.refund },
};
const report = try Checkout.run(&order, &steps);
if (report.failure) |f| {
    std.debug.print("{s} failed: {s}\n", .{ steps[f.index].name, @errorName(f.cause) });
}
for (report.compensationFailures()) |f| {
    std.debug.print("undo {s} failed: {s}\n", .{ steps[f.index].name, @errorName(f.cause) });
}
```

`try` checks the plan, not the business outcome. Check `report.status()`:

- `.committed`: every step succeeded.
- `.compensated`: a step failed and all earlier successes were compensated,
  including the case where the first step failed and nothing needed undoing.
- `.incomplete`: at least one compensation failed. Inspect every failure in
  attempted order and reconcile outstanding effects.

Step names must be nonempty and unique. Callbacks run in declaration order;
compensations run in reverse and continue after errors. The failed step is
not compensated. Handle partial effects and ambiguous RPC timeouts inside
that step. There is no persistent log, automatic retry or crash recovery.
Use nonblocking callbacks on actor fibers. Run `zig build run-tour-12` or
`zig build bench -- --saga`.

## Typed pipelines (v0.9.0 Phase 1)

`otp.pipeline.Pipeline` runs 1–32 stages in sequence on a bounded worker
pool. Each stage declares `Task`, `Result`, `State`, `init(alloc) !State`,
`run(*State, Task) !?Result` and optionally `deinit(*State, alloc)`. Adjacent
result and input types must match at compile time. A `null` result filters
out the item, skipping later stages without failing the worker.

```zig
const Readings = otp.pipeline.Pipeline(&.{ Positive, Sum });
const readings = try Readings.init(alloc, io, .{ .workers = 1, .queue_capacity = 8 });
defer readings.deinit();
var ticket = try readings.submit(5, 1000);
defer ticket.deinit();
if (try ticket.collect()) |total| std.debug.print("total: {d}\n", .{total});
```

See [the complete tour](examples/tour/11_pipeline.zig) or run
`zig build run-tour-11`. Use one worker for a single ordered accumulator;
multiple workers have independent state and may finish out of order. A stage
error fails that item and resets the whole worker chain within the restart
budget. Filtering counts as completion. A single submission deadline covers
queueing and all stages. Expiration skips subsequent stages but cannot undo
state changes or interrupt running code.

The worker pool rules below apply to overload, shutdown and ownership. Keep
owned buffers in stage state, not in tickets or intermediate results. Never
return a pointer into a worker's state. Benchmark with `zig build bench -- --pipeline`.

## Bounded worker pools (v0.5.0 Phase 5)

`otp.worker_pool.Pool(Impl)` runs blocking jobs on fixed OS threads, separate
from the cooperative scheduler. Define `Task`, `Result`, `State`, `init(alloc)
!State`, `run(*State, Task) !Result` and optionally `deinit(*State, alloc)`.
Use a thread-safe allocator and I/O backend. Example from an external thread:

```zig
const Pool = otp.worker_pool.Pool(Worker);
const workers = try Pool.init(alloc, io, .{ .workers = 4, .queue_capacity = 32 });
defer workers.deinit();
var ticket = try workers.submit(task, 1000);
defer ticket.deinit();
const result = try ticket.collect();
```

Admission never waits for capacity. `error.Overloaded` means all worker and
queue slots are reserved. Zero queue capacity allows only worker slots.
Deadlines start at submission (milliseconds, zero disables). Expired queued
jobs are skipped; running callbacks cannot be interrupted. A timeout is not
cancellation. `collect` consumes a ticket except for `error.WouldBlock` from
the scheduler; use `ready()` before collecting there. Never copy tickets.
`ticket.deinit()` abandons the result, not the job. Tasks and results are
shallow copies: use self-contained values or externally managed memory that
outlives execution, even after timeout. Never return pointers into worker state.

A returned error fails that job without replay. The worker resets its state
within a shared lifetime budget (`max_restarts`, default 3). Failed resets or
exhaustion retire the worker. The last retirement fails pending work with
`error.NoWorkers`. `stats()` reports occupancy, outcomes and restart attempts.
`close()` rejects new submissions and cancels queued jobs. Quiesce users and
release tickets before `deinit()` joins workers from an external thread.

## Distributed nodes

Node names embed the listen address (`name@host:port`, id = 32-bit hash of the
name). `node.dist.connect("127.0.0.1:49151")` performs the cookie handshake and
returns the remote node id. Afterwards:

- `node.dist.callByName(remote_id, "counter", typed_req, ReplyT, timeout_ms, alloc)`
- `node.dist.sendByName(remote_id, "counter", .cast, typed_msg)`
- `runtime.send(remote_pid, typed_msg)` — remote pids obtained in replies work
  because replies are routed back by `Pid.node`.

Use a nonempty, high-entropy `NodeOptions.cookie` shared by both nodes. The
[wire v1 handshake](DESIGN.md#distribution-wire-v1) rejects legacy peers;
upgrade both ends together. HMAC only authenticates the handshake.

For mutual TLS build with `zig build -Dtls=true` (OpenSSL 3+ via pkg-config)
and configure `NodeOptions.distribution.tls` on **both** nodes. `ca` is a
trusted PEM root, `certificate` is the leaf and optional intermediate chain,
`private_key` is in-memory PEM, and `peer_dns` is the expected peer DNS SAN.
Keep these NUL-terminated buffers alive until node teardown. This policy applies
to all peers on the node. A TLS configuration without the backend fails closed.
Run `zig build test -Dtls=true` for the mutual TLS tests.

`try node.dist.subscribe(local_pid)` delivers future `otp.dist.NodeEvent`
messages (`nodeup`/`nodedown`) through `handle_info`. Use `dist.session(id)`
for the current snapshot and `dist.unsubscribe(local_pid)` to stop notifications.
Lost connections fail in-flight calls with `error.TargetDown`; a call attempted
without a connection returns `error.NoProcess`. Neither outcome retries a call.

Heartbeats default to 5 seconds with a 15-second idle deadline. Set
`distribution.reconnect = true` on the dialer for automatic reconnect after
an authenticated connection drops (jittered exponential backoff; defaults
`retry_min_ms = 100`, `retry_max_ms = 10000`). `dist.disconnect(id)` cancels
local retries. `heartbeat_ms` must be positive and below `peer_timeout_ms`.

Every payload is EDF-encoded, so local and remote messaging share one path.
`node.monitor`, `demonitor`, `link` and `unlink` also work with remote PIDs.
Disconnection ends these relations with `noconnection`; reconnect does not
recreate them. Linked processes use the same `trap_exit` rules as local links.

`dist.spawn`, `spawnLink`, `spawnMonitor` and `stop` require explicit server
policy (`distribution.remote`). Supply named `otp.dist.remote.Factory` entries
and independent `allow_spawn` and `allow_stop` callbacks. Factory arguments
are borrowed EDF bytes: decode or copy before returning a newly spawned PID.
Callbacks run on the scheduler; never block them. Stop acknowledges a request,
not process death. Monitor first if you need to wait for termination.

### Peer discovery

Call `otp.discovery.refresh(node, sources, alloc)` outside process fibers.
`sources.peers` is a list of `{name, address}` seeds; an optional `provider`
resolves more entries into a temporary arena. Use literal IP:port addresses.
The first entry for each name wins (static first); self is skipped. Refresh
checks the expected peer identity during authentication, preserves connected
sessions and never disconnects absent peers. The default cap is 256 entries
before deduplication. Provider errors abort before dialing. Inspect each
returned `result` for dial failures and free the outcome slice with `alloc`.
Only use trusted providers. The caller controls refresh scheduling.

### Distributed names

Start `otp.global.start(node)` once on every participating node. The directory
uses the reserved `$otpz_global_v1` local name. `try otp.global.register(node,
"counter", pid)` exports the owner's existing local name or registers it if
unnamed. `try otp.global.unregister(node, "counter", pid)` withdraws only the
export. Local unregistration and owner exit also clear it.

`try otp.global.resolve(node, "counter", 1000)` returns `winner` (optional
PID), `claims` and `unavailable`. It queries the local directory and a snapshot
of direct peers. The lowest unsigned node ID wins; other owners keep running.
`unavailable` counts failed queries, **not disconnected nodes**. Different
partitions can see different winners. This is routing, not a lock or authority
to start a replacement. Export affects directory visibility, not RPC permissions.

Run `zig build bench -- --cluster` to measure refresh and lookup costs.

### Process groups

`otp.pg.join(node, "workers", pid)` and `leave` accept live local PIDs only.
Names are 1–128 bytes. Each join adds one membership; each leave removes one.
`members(node, name, alloc)` includes direct peers; `localMembers` excludes them.
Free both snapshots with `alloc.free`. Order is unspecified and repeated PIDs
represent repeated joins. Groups are not forwarded through intermediate nodes.

```zig
const sub = try otp.pg.subscribe(node, "workers", watcher, alloc);
defer alloc.free(sub.initial);
defer otp.pg.unsubscribe(node, "workers", watcher, sub.ref) catch {};
try otp.pg.join(node, "workers", worker);
```

Subscription returns an initial snapshot and installs the watcher in one
scheduler turn. Its `handle_info` receives `otp.pg.Event` with `ref`, `group`,
`pid`, `kind` (`join` or `leave`) and the number of memberships changed
(`count`). Mailbox overflow can drop notifications; resnapshot if needed.
Exit removes all memberships and subscriptions. Disconnect removes a peer's
members; reconnect restores its current view, not missed event history.
`distribution.max_group_memberships` defaults to 65,536 locally and separately
for each peer. A local excess returns `GroupLimit`; an oversized remote view
closes the connection. Use compatible limits across peers.

### Distributed applications

`otp.distributed_application` provides explicit placement with one trusted
coordinator. Install a local allowlist once on each candidate; the coordinator
and candidates must be directly connected. Use mutual TLS for remote control.

```zig
const D = otp.distributed_application;
const config = D.Config{
    .coordinator = D.Host.of(coordinator),
    .applications = &.{.{ .name = "example" }},
};
_ = try D.install(first, config);
_ = try D.install(second, config);
var placement = D.Placement{ .coordinator = coordinator, .name = "example" };
try placement.start(D.Host.of(first));
try placement.takeover(D.Host.of(second));
try placement.stop();
```

Keep one `Placement` per app for the coordinator's lifetime. Never copy it,
change its name, or mix it with direct lifecycle calls. Keep definitions and
hook contexts alive. Definitions with children, custom starts or phases require
`Config.quiescent` to confirm workers and external effects have drained.
Included applications are unsupported. `takeover` waits for confirmed stop;
it can leave the app stopped if starting the destination fails.

**A partition is not a fence.** An ambiguous start or stop retains the claim.
Retry stop after rejoin, or call `placement.failover(expected_grant, target,
fence)` only with an independent authority that prevents the previous owner
from running, including delayed starts. There is no automatic election or
persistent lease. See [ownership limits](DESIGN.md#distributed-application-ownership).

### Typed RPC

```zig
const rpc = otp.rpc;
var pending = try rpc.request(node, remote_id, "counter", get_req, i64, 1000);
defer pending.deinit(); // also cancels an uncollected request locally
const count = try pending.collect(alloc);
const results = try rpc.multicall(node, ids, "counter", get_req, i64, 1000, alloc);
defer rpc.freeOutcomes(i64, alloc, results);
```

`rpc.call` submits and collects one request. `rpc.cast` confirms admission,
not execution. `multicall` submits all calls before waiting and preserves input
order, including duplicates. Each `result` is a Zig error union: distinguish
`Timeout`, `Transport`, `NoProcess`, `RemoteFailure` (remote handler threw) and
`InvalidReply`. A deadline of zero waits indefinitely. Deadlines run from
submission. Request handles are single-owner: do not copy or concurrently use
them. Collect or deinit before node teardown. Free owned single replies with
`otp.edf.deinit`. Cancellation and timeout never roll back remote work.

## Typed behaviour migration

From a management thread, migrate up to 256 distinct local actors together:

```zig
try otp.hotload.changeCode(node, &.{ server_pid, machine_pid }, .{
    .from = 1, .to = 2, .extra = "v2",
});
```

Implement the appropriate hook inside each behaviour. For example, for
`State` with a single integer `count` field and a reversible scale change:

```zig
// gen_server
pub fn code_change(_: std.mem.Allocator, m: otp.runtime.Migration, old: *const State) !State {
    if (m.from == 1 and m.to == 2) return .{ .count = try std.math.mul(u64, old.count, 2) };
    if (m.from == 2 and m.to == 1 and old.count % 2 == 0) return .{ .count = old.count / 2 };
    return error.UnsupportedVersion;
}

// gen_statem (in a separate implementation with a .ready state)
pub fn code_change(_: std.mem.Allocator, m: otp.runtime.Migration, name: StateName, old: *const State) !State {
    if (name != .ready or m.from != 1 or m.to != 2) return error.UnsupportedVersion;
    return old.*; // Only for independently copyable data.
}
```

`sys.getStatus` reports `behavior_version` (initially 1). Both versions must
be nonzero and different. All targets must match `from`, implement the hook
and be parked at a mailbox boundary. Retry `ProcessBusy` after quiescing work.
Existing suspension, queued messages, state names and timers are preserved.
A downgrade is another explicit change, not a saved snapshot.

Hooks run on the scheduler: never block, yield, reenter the runtime or cause
external side effects. Treat `extra` as borrowed and old data as deeply
read-only. Return independently owned state; clean up partial work on error.
On failure no version or state changes; `deinit` releases prepared candidates
on rollback or replaced states on success. This does not load native code.
Benchmark with `zig build bench -- --upgrade`.

## Application release plans

Use `otp.release` from a management thread to coordinate typed state changes
across local applications. Supply a closed graph and explicit actor membership:

```zig
const steps = [_]otp.release.Step{
    .{ .app = .{ .name = "api", .deps = &.{"db"} },
       .targets = &.{api_pid}, .from = 1, .to = 7 },
    .{ .app = .{ .name = "db" }, .targets = &.{db_pid},
       .from = 1, .to = 3, .upgrade_extra = "expand", .downgrade_extra = "shrink" },
};
const order = try otp.release.plan(alloc, &steps, .upgrade);
defer alloc.free(order); // indices { 1, 0 }: db before api
try otp.release.apply(node, &steps, .upgrade);
// Later, with inverse code_change hooks: api before db.
try otp.release.apply(node, &steps, .downgrade);
```

Each application needs at least one target. Include every dependency and
included application exactly once, with at most 256 distinct PIDs in total.
`plan` checks the manifest offline. `apply` plans again and checks all live
versions and safe points before preparing any state. A failure leaves all
participants unchanged. A successful downgrade runs the inverse callbacks
against current data; it does not restore a snapshot.

Only `App.name`, `deps` and `included` determine ordering. The caller is
responsible for matching the manifest to running actors. Versions refer to
behaviour state, not `App.version`. Plans do not restart applications, replace
EDF modules, load binaries or coordinate peers. Run `zig build bench -- --release`.

## Hot code loading

`hotload.module(Impl)` erases a typed module (State/Args/Request/Msg/Reply) into
a `ModuleVTable` operating on EDF-encoded state bytes.

```zig
try hotload.load(node, hot_v1.name, 1, &hot_v1.vtable);
const pid = try hotload.start(node, hot_v1.name, args, .{ .name = "svc" });
try hotload.load(node, hot_v2.name, 2, &hot_v2.vtable); // new version current
_ = try hotload.upgrade(node, hot_v2.name);             // migrates every old proc
_ = hotload.purge(node, hot_v2.name);                   // drop unused old versions
```

`Impl.migrate(alloc, old_vsn, old_state_bytes) !State` converts state across
versions; without it the state is re-decoded as the new `State` shape.The generated adapter gives `migrate` a temporary arena and encodes its
result before releasing it. Raw vtable callbacks must return independently
allocated bytes. Keep vtables immutable and alive while registered.

- `load` copies the nonempty name. Versions are nonzero IDs, not an ordering.
  Repeating the current ID and identical vtable pointer is a no-op. Reusing a
  resident ID otherwise returns `VersionConflict`. A third version requires
  explicit retirement of the old one (`PurgeRequired`).
- `softPurge` returns `true` on retirement, `false` for current-only,
  `ModuleNotLoaded` for unknown names and `ModuleBusy` for pinned old code
  or an active upgrade. Legacy `purge` returns 1 on retirement and 0 otherwise.
  Neither kills actors. Retirement releases a host-provided lease, if any.
- Call `upgrade` outside the scheduler. `upgradeTimeout(node, name, ms)`
  overrides the 2,000 ms default. Deadlines are cooperative: synchronous
  delivery or a blocking callback can delay return. Success counts confirmed
  migrations. Unlike `changeCode`, a failure can leave a mixed population:
  completed changes stand, failed actors keep their old state and queued
  requests expire. Inspect `whichModules` (`old_procs`, `old_starting`,
  `upgrading`) and retry remaining actors before purging.

### Host loaders and rolling upgrades

For host-managed code, pass a trusted local adapter instead of a bare vtable:

```zig
const loader = otp.hotload.Loader{ .context = &host, .acquire = Host.acquire };
try otp.hotload.loadWith(node, "counter", 2, loader);
_ = try otp.hotload.upgrade(node, "counter");
_ = try otp.hotload.softPurge(node, "counter");
```

`acquire(context, name, vsn)` returns `!otp.hotload.LoadedModule` with
`name`, `vsn`, `vt`, `handle` and `release`. Return an independent lease
on every success. The registry checks identity and releases redundant or
rejected acquisitions immediately. A resident version keeps its lease until
safe retirement or node teardown. Call from a management thread. The host
must authenticate artifacts, check ABI compatibility and keep callbacks and
handles valid. No paths or loading commands are accepted over RPC.

Roll one node at a time: keep request and reply formats compatible, migrate,
check service replies and old references, then retire and advance. Pause on
failure; other nodes are not rolled back automatically. The loopback test
keeps a caller connected to two service nodes, queues a call across each
upgrade and retries a refused second deployment. It uses compiled-in vtables,
not OS dynamic linking or different otpz runtime builds.

Run `zig build bench -- --modules` to measure registry operations.

## Testing

```
zig build test    # coverage: edf, gen_server, gen_statem, events/pubsub, supervisor, application, sys, dist, hotload, metrics, log, inspect, observer, runtime
zig build run     # examples/demo.zig
```

### Multi-node integration tests

```zig
var cluster = try otp.testing.Cluster.init(std.testing.allocator, std.testing.io,
    &.{ "client", "worker", "backup" });
defer cluster.deinit();
try cluster.mesh();
const worker = try cluster.node(1);
const endpoint = try cluster.address(1); // borrowed until deinit
try std.testing.expect(endpoint.len > 0);
try cluster.disconnect(0, 1);
try cluster.waitLink(0, 2, true, 0); // one immediate check at both ends
try cluster.connect(0, 1);
try std.testing.expect(worker.dist.connected((try cluster.node(0)).id));
```

Fixtures start disconnected. Supply 1–16 distinct labels of 1–64 bytes;
use the returned node's `name` for discovery, not the label. `initWith`
accepts `Cluster.Spec` entries with per-node options, except `listen` and
`cookie`, which the fixture owns. Manage the fixture from one non-actor
thread. Join callers and dispose of request handles before `deinit`; never
individually free fixture nodes. Run `zig build bench -- --harness` to
measure two-node setup, connection, teardown and link probes.

### Manual scheduler time

Set `.manual_clock = true` in `NodeOptions` (also available in
`Cluster.initWith`). The node starts at zero milliseconds. For an idle
server that accepts `Worker.Msg.tick`, suspend delivery to observe its queue:

```zig
try otp.sys.@"suspend"(node, pid, 1000);
_ = try node.sendAfter(10, .{ .pid = pid }, @as(Worker.Msg, .tick));
try node.advanceClock(9);
const before = try otp.testing.snapshot(node, pid);
try before.expectMailbox(0);
try before.expectTimers(1, 1); // node-wide count and ms until next deadline
try node.advanceClock(1);
const after = try otp.testing.snapshot(node, pid);
try after.expectMailbox(1);
try after.expectTimers(0, null);
try otp.sys.@"resume"(node, pid, 1000);
```

Advance from a non-scheduler thread. Expiration finishes before return, but
actor callbacks can still be pending. Use a reply or observed state as a
barrier. A large jump fires each periodic send once and rearms it from the
new time. `snapshot(node, null)` skips the mailbox. Timer counts include
actor waits and asynchronous requests, not just delayed sends.

Scheduler timers, including fiber sleeps and `rpc.request` deadlines, use
manual time. Do not block the only driver collecting a pending request.
External synchronous call timeouts, network deadlines, metrics and OS sleeps
remain real. Run `zig build bench -- --clock` to measure clock operations.

### Injecting faults

`otp.testing.Cluster` enables fault injection. For a standalone test node,
set `.test_faults = true` explicitly. Use a non-scheduler driver thread.
For a receiver with manual time, the following delays its next two casts:

```zig
try otp.testing.inject(receiver, .{
    .target = pid, .kind = .cast, .action = .{ .delay_ms = 25 }, .remaining = 2,
});
// Submit casts and confirm arrival before advancing a remote receiver.
const view = try otp.testing.snapshot(receiver, pid);
try std.testing.expectEqual(2, view.delayed);
try receiver.advanceClock(25);
try otp.testing.inject(receiver, null); // disarm future interception
```

One rule per node matches `.send` or `.cast` at local mailbox admission,
including incoming remote messages. `.action = .drop` simulates silent loss:
the sender sees acceptance, and the receiver counts a drop. `remaining`
defaults to one. `snapshot` reports `fault_remaining` and `delayed`. Up to
256 delayed messages share the node's timer heap. Replacing a rule leaves
already delayed messages intact. Calls and control traffic are not intercepted.

- `try cluster.partition(0, 1)` closes and fences the direct link in both
  directions. `try cluster.heal(0, 1)` removes the fences and reconnects.
- `try otp.testing.crash(node, pid, 1000)` kills a local actor and waits for exit.
- `const next = try otp.testing.restart(node, sup, child, 1000)` kills a
  uniquely identified child and waits for its supervisor to replace it.
  Temporary children are not forced to restart. A timeout does not undo a kill.

Run `zig build bench -- --faults` for injection and link recovery measurements.

### Seeded lifecycle and EDF checks

`zig build test` includes short scenarios. The extended targets rerun even
when cached, using the Zig test allocator for leak detection:

```sh
zig build soak -Dscenario-seed=700 -Dsoak-rounds=20 -Dsoak-steps=512
zig build fuzz-edf -Dscenario-seed=700 -Dedf-cases=16384
```

Defaults: seed 42, eight independent two-node rounds of 256 actions each,
and 4,096 generated EDF cases. Each round increments the seed modulo 2⁶⁴.
On a returned lifecycle error, use the printed single-round command to
replay the action stream; the last 32 actions include the failing step.
The seed controls operations, not TCP timing, thread ordering or node IDs.

The EDF target generates valid frames and compares owned, borrowed and tree
results. It also checks independently encoded integer frames. This is
property-based testing, not coverage-guided fuzzing of arbitrary bytes.

## Benchmarks

`zig build bench -- --profile` measures serial local PID calls and named TCP
loopback calls. It checks every reply and reports calls/s and p50/p95/p99 in
nanoseconds. A separate pass counts allocator requests, buffer pool fallbacks
and host scheduler idle time. See [measured comparisons](bench/compare/RESULTS.md).
These are small-message measurements, not loaded-service latency guarantees.

```
zig build bench            # EDF codec, runtime, gen_statem, supervisor, application, sys, metrics
zig build bench-ping       # ping suite aligned with ergo-services/benchmarks/ping
zig build bench-memusage   # memory usage per process (upstream memusage suite)
zig build bench-pubsub     # distributed pub/sub: 1 event -> N subscribers
```

`zig build bench` auto-calibrates each case to ~200 ms and prints ns/op and
ops/s. Benchmarks (and the library module they import) are built ReleaseFast
by default even when the rest of the build is Debug. EDF codec cases include
the shapes from `ergo-services/benchmarks/serial` (complex/nested structs,
entry-list maps, process ids). Encode cases use `edf.Buffer`, a reusable
growable buffer (matching Go Ergo's pooled `lib.TakeBuffer()` methodology), so
large payloads are not measured through fresh page allocation each iteration;
`edf.encode` / `edf.encodeInto` remain the one-shot and preallocated APIs.
`bench/main.zig` also carries the v0.2.0 cases (`gen_statem.cast`,
`supervisor.dynamic`, `application.start+stop`, `sys.get_status`/`sys.get_state`/
`sys.suspend+resume`/`sys.trace+log`); current numbers are recorded in
[`bench/compare/RESULTS.md`](bench/compare/RESULTS.md) (refreshed 2026-12-22).

### Ping suite (aligned with `ergo-services/benchmarks/ping`)

`zig build bench-ping -- [flags]` runs the four upstream scenarios:

| Flag | Scenario | Default messages |
|---|---|---|
| `--local11` | 1 process -> 1 local process | 3,000,000 |
| `--localNN` | CPU-count processes -> same number of local processes | 1,000,000 each |
| `--network11` | 1 process -> 1 remote process over TCP | 3,000,000 |
| `--networkNN` | CPU-count processes -> remote processes over TCP | 1,000,000 each |

With no scenario flag all four run. Also `--quick` (smaller counts),
`--messages N` (override per-process count), `--senders N` (override N-N
sender count), `--help`.

Differences from the Go upstream: the scheduler is a single cooperative
thread, so senders yield every 64 messages (the scheduler's per-turn receive
budget) and check the pong's count at the end. To exclude startup time,
network pongs are pre-registered on the server node (`pong_0..`) and
addressed by name over the TCP wire protocol; a `count` call after each
2048-message batch is both the completion check and a FIFO barrier that keeps
the remote mailbox bounded. Each scenario prints upstream-style `msg/sec`
plus a canonical `ping.* ... ops ... ns/op ... ops/s` line.

### Memory usage (aligned with `ergo-services/benchmarks/memusage`)

`zig build bench-memusage -- [--procs N] [--stack-bytes N]` spawns N idle
`gen_server` processes and reports OS resident/virtual deltas before and after
spawn plus static sizes (`@sizeOf(Proc)`, `@sizeOf(IdleSrv)`). Defaults:
10,000 processes, 16 KiB fiber stacks.

otpz fibers use lazy slab-pooled stacks (default 64 KiB, per-spawn override
via `SpawnOptions.stack_bytes`) and a chunked `Proc` allocator, so a large
`max_procs` has no upfront reservation. A 100k idle-process run with 4 KiB
stacks (`zig build bench-memusage -- --procs 100000 --stack-bytes 4096`) uses
~488 MiB resident (~4.98 KiB/process) and spawns/initializes all 100k in
~338 ms. It also prints a canonical `memusage.per_proc ... B/op ... MiB` line
used by the cross-runtime comparison.

### Events / pub/sub and distributed benchmark

`otp.events` implements Ergo-style events: `registerEvent`, `unregisterEvent`,
`sendEvent` (owner token), `monitorEvent` / `demonitorEvent`, with
`gen_server` subscribers declaring `EventMsg` and `handle_event`. Local
fan-out shares one ref-counted encoded payload (`runtime.SharedPayload`), and
distributed subscription sharing sends one `event_sub` frame per
(event, consumer node) and one `event_send` frame per subscribed node (an
`event_sub_ack` frame lets callers observe when the owner registered the
node via `node.events.acked`). Exiting processes unsubscribe automatically.

`zig build bench-pubsub -- [--nodes N] [--per-node N] [--stack-bytes N] [--quick]`
mirrors `ergo-services/benchmarks/distributed-pub-sub-1M`: default 10 nodes x
100,000 subscribers = 1,000,000 (4 KiB fiber stacks; `--quick` runs 10 x
10,000). It prints steps, `Time to publish`, `Time to deliver all`, network
message count (= consumer nodes), delivery rate, and the canonical
`pubsub.deliver ... ops ... ns/op ... ops/s` line.

Cross-runtime comparison against Go Ergo and Elixir/OTP 28 (codec, runtime,
ping, memory per process): see [`bench/compare/RESULTS.md`](bench/compare/RESULTS.md);
reproduce with `bench/compare/run.sh` (builds otpz + Go harnesses, runs 3
rounds each, prints combined timing and memory tables). Set `ERGO_DIR` to the
Ergo checkout and `ERL_BIN` / `ELIXIR_BIN` if they are not on `PATH`.

## Examples

```
zig build run                 # supervised app + crash recovery + hot upgrade + metrics
zig build run-ping-pong       # ctx.call loop, send/handle_info, monitor/DOWN
zig build run-supervisor-tree # nested supervisors + dynamic children by id
zig build run-observer        # embedded observer UI/API (http://127.0.0.1:9911)
zig build run-distributed     # two nodes: handshake, call/cast by name, remote pid
```

### Guided tour (aligned with ergo-services/examples)

A tour mirroring the [Ergo examples tour](https://github.com/ergo-services/examples/tree/master/tour), plus three v0.2.0 tours for the new behaviours:

```
zig build run-tour-01   # first actor: async send, sync call, registered name
zig build run-tour-02   # supervision: crash restart, name survives, restart intensity
zig build run-tour-03   # application: env, supervisor, results collector, graceful stop
zig build run-tour-04   # two nodes: remote call/send by name, immediate failure on disconnect
zig build run-tour-05   # gen_statem: states, transitions, state/event timeouts
zig build run-tour-06   # dynamic children by id, auto_shutdown and significant children
zig build run-tour-07   # application phases, hooks, included apps, layered env
zig build run-tour-08   # sys debug protocol: state, trace and suspend/resume
zig build run-tour-09   # authorized remote spawn, monitor and shutdown
zig build run-tour-10   # async RPC and partial results across three nodes
zig build run-tour-11   # filter readings and accumulate a running total
zig build run-tour-12   # compensate a failed checkout
zig build run-tour-13   # external JSON to EDF and back
```

- `01_first_actor` — `TaskWorker` registered as `"worker"`; five tasks sent
  asynchronously (`handle_info`) and a synchronous `stats` call; cooperative
  `runtime.sleep` keeps the worker "busy" without blocking other processes.
- `02_supervision` — a task with `items == 0` fails (`error.DivideByZero`,
  the Zig equivalent of Ergo's divide-by-zero panic); the supervisor restarts
  the worker under the same name with fresh state, then exceeds its restart
  budget (5 restarts in 5 s).
- `03_application` — the `taskrunner` application (`application.App`) with
  env config, a supervised results collector that owns `tour03-results.log`
  for the app's lifetime, worker-crash isolation and `application.stop`.
- `04_network` — the same app on a `runner` node and a client node calling
  and sending by registered name over `dist`; after the runner goes away,
  sends fail immediately and calls return `NoProcess` after microseconds.
- `05_gen_statem` — a typed traffic-light state machine with `enter`/
  `terminate` callbacks, `state_timeout` phase changes and an `event_timeout`
  `hurry` command.
- `06_dynamic_supervisor` — an empty `one_for_one` pool receives workers with
  `startDynamicChild`, crashes/restarts one in place, terminates/restarts/deletes
  by id, and shows `auto_shutdown = .any_significant` stopping a supervisor with
  reason `shutdown` when its significant child is terminated.
- `07_application_lifecycle` — `ensureAllStarted` starts an included `audit`
  app before `runner`; phases, `prep_stop`/`stop` hooks, layered env
  (`runtime > config > App.env`), the included-stop guard and unit stop.
- `08_sys` — `sys.getStatus`, typed `getState`/`replaceState` for `gen_server`
  and `gen_statem` (`StateSnapshot`), trace-ring call/cast/state events, and
  `suspend`/`resume` with normal mailbox work queued until resume.

`gen_server` behaviours may declare `init_ctx(alloc, ctx, args) !State`
instead of `init(alloc, args)` to get a process `Context` during start (used
here to register the process name and to open the results collector's file).

## Caveats / out of scope

- Without `distribution.tls`, traffic is neither encrypted nor protected from
  modification after authentication. Use trusted networks only. The build flag
  alone does not enable TLS.
- Messages must be EDF-serializable. Pass typed values to `call`/`send`
  (`anytype` parameters do not coerce enum literals — use `const r: Req = .get;`).
- Spawn/stop require TLS unless `allow_unencrypted_control` is explicitly
  enabled for isolated tests. All cookie holders are trusted cluster members;
  a node name is not an independent credential. Restrict certificates and
  cookies to a single trust domain.
- Preemption is cooperative and reduction-based: a CPU-bound loop that never
  calls runtime functions should call `runtime.bumpReductions`/`runtime.yield`.
  Fiber stacks are pooled lazily by size and do not grow mid-execution; pass
  `SpawnOptions.stack_bytes` when a process needs a larger stack.
- Hot code loading is in-process (two-version module registry, Erlang-style);
  `hotload.loadWith` takes a trusted host adapter, not a built-in shared-library loader.

## Structured logging

`NodeOptions.logging` configures the primary format and additional handlers.
The existing `log_level` is the global minimum. Each `otp.log.Handler` can
further restrict `min_level` and exact `module`, and select text or JSON.
`log_sink = .none` disables primary output, not handlers or the observer ring.

```zig
var file = otp.log.RotatingFile{ .dir = dir, .name = "node.jsonl",
    .backup = "previous.jsonl", .max_bytes = 4 * 1024 * 1024 };
defer file.close(io);
const handlers = [_]otp.log.Handler{file.handler()};
const node = try otp.Node.init(alloc, io, "worker", .{
    .logging = .{ .format = .json, .handlers = &handlers },
});
defer node.deinit();
node.log.scoped("jobs", .info, &.{.{ .key = "status", .value = "ok" }}, "finished", .{});
```

Use a trusted directory, a fresh active filename and a dedicated backup name.
The sink creates files exclusively with mode 0600 and replaces the backup on
rotation. Existing active files are refused, not truncated. Handlers, strings
and contexts are borrowed through logger shutdown. Callbacks are synchronous:
never reenter this logger, yield or retain the borrowed line. File writes can
block the calling thread. Check `node.log.stats()` for drops and handler errors.

Mark sensitive fields with `.sensitive = true`. Common credential field names
are also masked. Never put secrets in messages, module names or field keys.
JSON records contain a `fields` array of key/value pairs. Limits: 32 fields,
2 KiB formatted message, 4 KiB encoded line and 1 MiB default capture buffer
(`capture_limit`). Invalid UTF-8 and oversized records are dropped.

## Redacted process crash history

Set `NodeOptions.crash_capacity` to 1–64 to retain abnormal process exits.
The default is zero (disabled). Only `crash` and `killed` count. The oldest
record is overwritten when full. Read `GET /api/crashes?limit=16` (0–64) or
`zig-out/bin/otpz-diag 9911 crashes` on the loopback observer.

```zig
const view = try otp.crash_dump.snapshot(node, 16, alloc);
defer alloc.free(view.records);
// From an external thread, with a trusted directory and fresh filename:
try otp.crash_dump.writeFile(node, dir, "crashes.json", 64);
```

The JSON file is capped at 64 KiB and created exclusively with mode 0600.
No automatic file writes occur. Entries include process IDs, exit categories,
mailbox and relation counts and the last retained message kind if traced.
Names, raw reasons, payloads, state and trace details are omitted. This is not
a native crash handler: a VM or host failure can lose unexported records.

## Message tracing and diagnostics

Enable tracing locally. Both optional filters must match when set. For example:

```zig
try otp.sys.configureTrace(node, pid, .{ .kind = .call, .limit = 64 });
defer otp.sys.configureTrace(node, pid, null) catch {};
// After the workload, copy the newest 10 matching entries.
const view = try otp.sys.traceSnapshot(node, pid, 10, alloc);
defer alloc.free(view.events);
```

Set `.from` to restrict capture to one PID. Reconfiguration clears history.
The retention limit is 1–256 entries. The observer's read-only
`GET /api/trace?pid=42&limit=10` returns metadata in chronological order,
without payloads or state detail. The default read limit is 64, maximum 256.
A disabled trace returns `enabled: false`; reads do not enable tracing.

```sh
zig build diag -- 9911 node
zig-out/bin/otpz-diag 9911 processes
zig-out/bin/otpz-diag 9911 process 42
zig-out/bin/otpz-diag 9911 trace 42 10
zig-out/bin/otpz-diag 9911 metrics
```

Use the numeric ID from `<0.node.id>` on the local observer. The CLI connects
only to `127.0.0.1`, accepts fixed GET routes and limits responses to 1 MiB.
Run `zig build bench -- --trace` for trace timings.

## Runtime metrics

The observer serves Prometheus text at `GET /metrics` on its existing listener.
The endpoint exposes fixed runtime series only, without node names, PIDs or
user-defined keys. `GET /api/metrics` retains the named counters and gauges
and adds `pressure` and `sync_call_latency`. `GET /api/node` includes pressure.

- `otpz_scheduler_busy_seconds_total` and `otpz_scheduler_idle_seconds_total`
  measure elapsed time outside and inside the scheduler wait. Use rates over a
  window, not the lifetime totals, to estimate recent load. This is not CPU usage.
- `otpz_mailboxes_full` counts bounded mailboxes at capacity. `otpz_mailbox_max_depth`
  is the current maximum, not a historical peak. `otpz_arena_capacity_bytes`
  sums live process message arenas, not RSS.
- `otpz_sync_call_duration_seconds` measures completed synchronous runtime call
  attempts, including errors and timeouts, excluding split-phase requests.
  JSON reports inclusive `upper_us`, `cumulative`, `count` and `sum_ns`.

Run `zig build bench -- --metrics` for observation and scrape timings.

## Observer

`otp.observer` embeds a small std-only HTTP server that exposes the live node as
a JSON API and a built-in single-page UI (modelled on Ergo's observer: read
plane under `/api/*`, optional manage plane, loopback by default). Start it with
`otp.observer.Server.start(node, .{ .listen = "127.0.0.1:9911" })` and call
`deinit()` to stop. Endpoints: `/api/node`, `/api/overview`, `/api/processes`
(supports `sort`, `order`, `offset`, `min_mailbox`, `min_reductions`,
`min_memory`), `/api/process?pid=...`, `/api/applications`, `/api/tree?app=...`,
`/api/events`, `/api/registry`, `/api/network`, `/api/modules`, `/api/metrics`,
`/api/logs`; manage endpoints (`POST /api/process/kill`, `/api/process/exit`,
`PUT /api/log-level`, `/api/applications/stop`) are refused when
`Options.read_only = true`. Responses carry `schema_version` and
`/api/capabilities` advertises supported surfaces.
Reads are marshalled to the scheduler via `Node.runOnScheduler`, so observer
threads never race runtime state. The snapshots are also available directly as
`otp.inspect`. The UI marks `suspended`/`tracing` processes, application
phases/included apps and tree badges for dynamic, significant and
`auto_shutdown` supervisors. Demo: `zig build run-observer`.

## Roadmap

**Implemented through v0.3.0:** runtime foundations, behaviours and supervision,
authenticated distribution, optional mutual TLS, peer lifecycle, remote process
operations and typed RPC. See the [phase benchmarks](bench/compare/RESULTS.md).

- **v0.4.0 implemented:** discovery, distributed names, process groups and
  explicit distributed application placement.
- **v0.5.0 implemented:** typed sets, persistent terms, registry metadata,
  supervised event handlers and bounded worker pools.
- **v0.6.0 implemented:** diagnostics and observability.
- **v0.7.0 implemented:** typed migration, safe purge, local release plans,
  mixed-version service tests and host loader leases.
- **v0.8.0 implemented:** multi-node fixtures, manual scheduler time, fault
  injection, seeded lifecycle tests, generated EDF checks and soak runs.
- **v0.9.0 implemented:** typed pipelines, local sagas, JSON, project
  scaffolding and scheduler/allocator profiling.
- **v1.0.0:** API and wire stabilization.

See [ROADMAP.md](ROADMAP.md) for release criteria and [DESIGN.md](DESIGN.md)
for the mapping to [Erlang/OTP](https://www.erlang.org/doc/readme.html) and
[OTP Design Principles](https://www.erlang.org/doc/system/design_principles.html).

## License

MIT — see [LICENSE](LICENSE).

## Message memory

`NodeOptions.message_arena_retain_bytes` controls the capacity kept per GenServer or GenStatem after a callback. The default `null` keeps capacity as before. Set `0` to release it, or e.g. `64 * 1024` to target 64 KiB per process. This does not cap a single decode. Copy retained data out of the callback arena.

`inspect.processInfo(...).info` exposes `arena_bytes`, `arena_high_water_bytes` (capacity sampled before reset) and `mailbox_payload_bytes`. The memory estimate includes logical queued payload bytes, including each shared delivery, not physical RSS. `inspect.nodeInfo` reports aggregate queued bytes and `payload_pool`: per-class block size, capacity, occupancy, peak and failed acquisition attempts, plus envelope exhaustion and cumulative scheduler encoding fallback allocations/bytes (not off-scheduler traffic). Do not add pool capacity to logical mailbox bytes to estimate RSS.

### Retention benchmark

```sh
zig build bench-memusage -Doptimize=ReleaseSafe -- --retention
zig build bench-memusage -Doptimize=ReleaseSafe -- --retention --retain-bytes 65536
```

Compare separate runs on the same idle host. Each run warms 256 GenServers with 64-byte mutable payloads, sends one 256 KiB request per actor, measures 8,192 small calls, then repeats the burst. Each phase reports external call latency in nanoseconds, process RSS and total retained message arena capacity in MiB. RSS includes allocator and runtime overhead; capacity is not physical memory. Omit `--retain-bytes` for the default, or pass `0` to release after every callback. The idle benchmark's `--procs` and `--stack-bytes` flags do not apply here.
