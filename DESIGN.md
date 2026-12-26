# otpz design notes

## Mapping to Erlang/OTP and Ergo v3.3

| OTP / Ergo                                   | otpz                                             |
|----------------------------------------------|--------------------------------------------------|
| `spawn`, `pid()`                             | `Node.spawn(Behavior, opts)` → `Pid`             |
| mailbox, selective receive                   | per-process FIFO queue (`ArrayList(Envelope)`)   |
| `gen_server` (`ProcessBehavior`/`act.Actor`) | `gen_server.Server(Impl)` typed behaviour vtable |
| `gen_server:call/3`, `cast/2`, `reply/2`     | `Server.call/cast`, `runtime.reply`              |
| `gen_statem` states/events/timeouts          | `gen_statem.Machine(Impl)` typed `Event`/`Action`, state & event timeouts, `enter`/`terminate` |
| `link/1`, `monitor/2`, `demonitor/1`         | `Node.link/monitor/demonitor`                    |
| supervisor strategies, intensity, dynamic    | `supervisor.Sup`, `Spec`, `ChildSpec.worker/supervisor`, `startDynamicChild`/`terminateChildById`/`restartChild`/`deleteChild`, `auto_shutdown`, significant children, enforced `shutdown_ms` |
| `application` controller, `ensure_all_started` | `application.ensureAllStarted`, `App` (phases, hooks, included, layered env), `Controller` |
| `sys` debug protocol                         | `sys.getStatus`/`getState`/`replaceState`/`suspend`/`resume`/`trace`/`getLog`, `.system` wire with magic |
| events (`RegisterEvent`/`SendEvent`/`MonitorEvent`) | `events.registerEvent/sendEvent/monitorEvent`, `gen_server` `EventMsg`/`handle_event` |
| EDF wire format                              | `edf.zig` (own EDF v1 subset, documented in file) |
| distribution, node cookie                    | `dist.zig` (TCP, hello/deliver/event_* frames)   |
| `code:load_file`, `sys:change_code`          | `hotload.load/upgrade/purge` two-version registry |
| logger, metrics                              | `log.Logger` (levels, fields, capture sink, ring buffer), `metrics.Metrics` |
| observer (inspect/manage + HTTP UI)          | `inspect.zig` snapshots, `observer.zig` embedded HTTP server + UI |

## Architectural boundaries

otpz follows [OTP Design Principles](https://www.erlang.org/doc/system/design_principles.html)
without emulating BEAM. Keep the core Zig-native and std-only by default;
isolate optional integrations. EDF is the native codec, not an Erlang ETF or
Go Ergo wire compatibility promise. A distributed database, SNMP, ASN.1 and
standalone GUI tooling are outside the current roadmap.

New APIs must identify who owns decoded messages, shared table entries and
migrated state, including cleanup on cancellation or failure. Make mailbox,
connection, frame, trace and cache limits configurable and specify what callers
observe at each limit.

### Distributed failure semantics (v0.3.0)

`rpc.zig` uses heap-stable runtime pending slots and the existing timer heap,
not one thread per call. External collectors wait on a condition; process
collectors yield their fiber. The scheduler unregisters the reference and timer
before freeing a cancelled slot. Late replies are discarded. Deliver reply
error byte 1 means no process, 2 means a remote callback failed; exception
text is not exposed.

| OTP reference | otpz target | Failure contract |
|---|---|---|
| `net_kernel`, node monitoring | Peer lifecycle in `dist.zig` | Emit one down transition per lost connection. Ignore late events from superseded connections. |
| Process monitors | Remote monitor references | Exit or disconnect completes an active monitor once. A lost connection reports `DOWN` with `noconnection`, not confirmed process death. |
| Process links | Remote links in the runtime | Propagate `noconnection` through ordinary exit handling, including `trap_exit`. |
| `rpc`, `erpc` | Typed requests and response handles | Timeout or disconnect ends the local wait, not necessarily remote execution. Discard late replies; never retry implicitly. |

A reconnect creates a new connection, not a replay of the old one. A restarted
node has a new incarnation, so a reused process slot cannot receive messages
addressed to its predecessor. Cluster membership and application failover
(v0.4.0) must distinguish network isolation from confirmed termination.

## Distributed application ownership

A node runs one `$otpz_applications_v1` agent, with an allowlist of local
application definitions and a pinned coordinator ID and incarnation. Management
calls use typed RPC. Remote control requires mutual TLS unless a test explicitly
sets `allow_unencrypted_control`. All cluster members must be trusted: names
and incarnations are not credentials. Only the agent should manage those apps.

The coordinator serializes operations and rejects stale placement handles.
Each candidate remembers an in-memory generation per app; stop advances it even
when a delayed start has not arrived. A new node incarnation rejects requests
for the old one. Reinstallation in the same incarnation is disallowed. An RPC
acknowledges controller state, not application-specific readiness. A planned
move requires the prior supervisor to be dead and the configured drain check
to succeed. Disconnect, name resolution and group membership never grant ownership.

Unplanned moves require an external `Fence.confirm` for the exact app, host
incarnation and grant epoch. Its implementation must be authoritative and fail
closed. Tests use completed node teardown, not a production fencing service.
After coordinator loss, fence all possible owners before configuring a new
coordinator and restarting agents. No quorum, durable journal or automatic
split-brain recovery is provided.

## Blocking worker pool

`worker_pool.zig` is independent of the runtime object allocator in `pool.zig`.
A mutex protects admission, FIFO order, terminal results and counters. Running
plus queued jobs cannot exceed the live worker count plus queue capacity at
admission. Worker retirement may temporarily reduce capacity below that load.
A ticket and the pool each own one job reference. Completing or abandoning a
ticket cannot free storage still used by a worker. Completed tickets retained
by the caller are outside the queue bound. Saturation checks compact expired
jobs only when the earliest known deadline has passed. No callback runs under
the queue mutex. Supervision resets state on returned errors, not panics or
hung callbacks. Shutdown waits for running callbacks to return.

## Stateful event dispatch

`gen_event.Manager(E)` runs as a typed `gen_server`. Its borrowed catalog holds
local adapter functions, not serialized pointers. Each active ID owns one
allocated state. Dispatch is serial; removing an entry preserves sibling order.
A callback error destroys the failed state before attempting reinitialization.
A failed restart consumes the slot and its monitor, not a second destructor.
Supervision is tied to a live local process and a per-installation restart
budget. Monitor references distinguish stale owner notifications. Notices use
ordinary mailbox delivery. This isolates returned errors, not panics, hangs or
memory faults. A restarted manager starts with an inactive catalog.

## Local registry consistency

`registry.zig` uses the existing scheduler-owned name table. Metadata is keyed
by local process ID because each process has at most one name. Unregister and
exit free the metadata before the next registration. A watch owns a copy of
the name, not a PID binding. Initial lookup and subscription occur in one
scheduler turn. Updates notify matching watches only when bytes change.
Notification fan-out and watcher cleanup scan the bounded watch list. Lookup
copies bytes into caller storage; metadata is not exported by `global` or the
observer. Concurrent callers serialize through the scheduler.

## Persistent term lifetime

A shared lock protects the interval between lookup and pinning a version.
The reader then uses the immutable slice without a lock or value copy. Unlike
BEAM persistent terms, lookup itself is not lock-free. Writers publish under
an exclusive lock, dropping only the map reference to the old version. The
last release frees it. The byte limit covers live keys and all retained value
bytes, excluding allocator and map overhead and temporary replacement storage.
Cache allocation uses the node allocator; concurrent users require a
thread-safe allocator. This cache is intended for trusted, infrequent writes.

## Table ownership and concurrency

`ets.Table(K,V)` stores a node reference and a typed registry ID. A shared
registry lock pins storage from permission check through value copy. Each
set has a reader/writer lock; operations acquire the registry lock first.
Exclusive registry access serializes transfer, drop and process cleanup with
outstanding operations. The scheduler scans registered tables on process
exit. No operation yields a fiber, calls user code or returns a storage pointer
while holding a lock. Table permissions are runtime conventions for trusted
in-process code, not a sandbox. Shutdown requires external users to quiesce.

## Scheduler ingress and small replies

The scheduler drains the command queue under `ingress_mu`. A producer signals
only on transition from empty to nonempty. Clearing the flag and checking the
queue before sleeping use the same mutex, so subsequent producers in a batch
need not signal again. This does not change the scheduler's actor batch limit.

A synchronous external typed PID call supplies 64 bytes of caller-owned
scratch space. The scheduler copies a small pooled EDF reply there before
signaling completion and releases the pool lease on the scheduler. The caller
decodes before its frame returns; the response wrapper never frees borrowed
scratch. A timeout waits for cancellation acknowledgment before returning.
Larger payloads retain the owned fallback. Fiber calls, raw payload APIs,
split-phase tickets and remote replies do not borrow this storage. Decoded
values retain their existing ownership rules.

## Offline project generator

`zig build new -- NAME` runs a host tool from the checkout root, independent
of the runtime target. Templates are embedded from `src/starter/`. The
manifest uses the normalized Zig identifier, a fresh package fingerprint and
a relative dependency on the parent. No SDK code is copied into the project.

The generator creates an exclusive staging directory beside the destination,
writes fixed filenames and publishes with `renamePreserve`. A failed publish
cleans up only the staging directory. Concurrent generators cannot overwrite
one another. This requires filesystem support for no-replace rename. Cleanup
on returned errors is best effort; interruption can leave `.otpz-new-*` behind.

## JSON boundary

`otp.json` delegates typed documents to Zig's JSON implementation rather than
adding a second transport protocol. No handshake, EDF tags or observer output
change. `Pid.jsonParse` accepts only the canonical decimal observer spelling,
checking the node and process components against their native widths. Parsing
an identifier does not authenticate a peer or confer authority over an actor.

Owned parsing requests `alloc_always`; borrowed parsing uses `alloc_if_needed`.
Both retain an arena for containers and escaped text. Convert to EDF while the
parsed value remains valid; the new encoded bytes have independent ownership.
The encoder validates the serialized document and releases it on failure.
The size check is a document policy, not a bound on temporary allocations.
JSON follows Zig's mappings, not an isomorphic encoding of all EDF values.

## Local saga execution

`Saga(Context).run` borrows an immutable step list and an exclusive mutable
context. It checks the step count and all names before invoking callbacks.
The successful prefix is the compensation stack, so the runner needs no
allocator or separate registration step. Only a successful return extends
that prefix. Forward execution stops at the first returned error.

The report owns a bounded array of compensation failures, indexed into the
original plan. `completed` counts forward successes and `compensated` counts
successful reversals. On failure their difference equals the number of failed
reversals. `compensationFailures()` borrows the report; only this prefix of
the array is initialized. Context cleanup and external reconciliation remain
with the caller. Separate runs can share a plan but must not race on context.

This is synchronous orchestration, not an atomic transaction. Callbacks can
use actor APIs, but must set their own deadlines and handle uncertainty. No
undo runs on native panic or process loss. A failed compensation never masks
the original error or prevents the remaining attempts.

## Bounded pipeline stages

A pipeline composes a compile-time list of worker types into a single pool
implementation. Each worker initializes its stages in declaration order and
destroys them in reverse, including partial initialization. A job passes
values directly between stages. This avoids intermediate queues and workers
waiting on one another. It does not provide independently scheduled stages,
fan-out or cross-node streaming. Capacity is the worker count plus the queue
limit; parallelism is across items, not within an item.

The pool supplies the same absolute awake-clock deadline to every stage.
If it expires between stages, the adapter stops and the pool reports a timeout
without restarting the worker. Callback errors use the ordinary restart path;
no earlier stage is replayed. A result arriving after expiration is discarded.
This is why inputs and outputs must be self-contained or externally managed.
A pending ticket cannot block the scheduler, including scheduler inspection
callbacks without a current actor. Close cancels queued jobs but allows an
already-running chain to finish. Release all tickets before destroying the pool.

## Seeded test model and teardown

`src/scenarios.zig` drives a two-node fixture with a seeded action stream
and compares the actor with a scalar counter after every operation. Local
casts, delayed and dropped delivery, cancellation, crash and replacement,
link isolation, timed-out requests and remote updates share the same oracle.
A synchronous read orders prior work. At each boundary the driver checks
pending calls, timers, fault budgets, delayed work and mailbox depth; final
spawn and exit counts must balance. The ring of recent action names and
amounts contains no node credentials. Returned errors print replay details;
panics and forced termination do not run Zig `errdefer` handlers.

The listener uses a cancellable `std.Io` task. Shutdown stops admission,
cancels and joins the accept task, then closes the listener. This avoids
needing a spare local TCP port to wake a blocking accept during teardown.
The I/O backend must support concurrent operations and accept cancellation.

## Test fault boundaries

Only the local test driver can arm faults; no management frame or remote
permission is added. Cluster fixtures opt in, ordinary nodes default off.
The scheduler owns one finite rule and marks only its target process. The
normal enqueue path checks that marker alongside liveness. The slow path
retains the original message, priority, sender and buffer lease until expiry.
A delayed message bypasses later rules but still faces normal mailbox limits.
At capacity or allocation failure the local enqueue fails, releases the
payload and preserves the remaining budget. The 256-entry limit is by count,
not bytes. Exit cancels held messages and clears the target rule. Neither
rules nor pending messages follow a registered name to a new PID.

Partitions use a per-manager deny set bounded by `max_peers`. Under the
publication mutex each endpoint blocks the identity, removes retry state
and closes the current peer. The admission check covers in-flight handshakes
and unnamed dials. The two updates are sequential, not a distributed atomic
operation. Healing unblocks before dialing. Traffic already admitted at the
receiver, including delayed casts, is not recalled. Other links stay live.

Crash injection uses the normal priority kill path, not a native crash or
forced fiber interruption. Restart checks membership before killing, copies
the child ID on the scheduler and observes a different live PID in that slot.
Ambiguous template IDs are refused. A new PID is not a readiness guarantee;
restart intensity, child policy and real-time driver deadlines still apply.

## Manual scheduler time

`NodeOptions.manual_clock` selects a node-local, monotonic millisecond counter
instead of the awake clock for scheduler heap deadlines. The counter is atomic
because split-phase RPCs sample time at submission off the scheduler. Only the
scheduler advances it. Checked addition rejects overflow without changing time.
Ordinary nodes retain timed condition waits; manual nodes wait for ingress
rather than passing virtual deadlines to the OS. `advanceClock(0)` processes
already-due timers without advancing time.

The timer heap compares deadline then insertion sequence. Equal deadlines
therefore fire in arm order, independent of heap removal and cancellation.
Periodic sends coalesce missed intervals. Selective receive computes one
absolute deadline so unrelated wakeups cannot extend the timeout. Shutdown
of a manual node wakes timed fiber waits and discards future sends, including
repeating ones, without requiring a driver to keep ticking.

`testing.snapshot` reads aggregate heap size, send count, next deadline and
optional mailbox depth, payload bytes and selective-wait flag in a single
scheduler turn. It does not enqueue an actor message or cancel idle timeouts.
Scheduling, transport and external watchdogs are not virtualized. This gives
deterministic deadline tests, not deterministic interleaving across threads.

## Loopback cluster fixtures

`otp.testing.Cluster` owns independent nodes on the real runtime. Each fixture
uses an independent authentication cookie, a random name prefix to separate
process-global node IDs and OS-assigned loopback ports. The member array owns
formatted endpoint storage. A failed start unwinds initialized nodes in reverse
order, just like normal teardown. Tests can hold multiple fixtures at once.

`connect` pins the target identity. After dialing or disconnecting, both
endpoints must report the expected link state within two seconds; dialing
has its own distribution timeouts. `mesh` visits each unordered pair once,
leaving established links alone. A failed mesh preserves the partial topology
for inspection. A link probe is not an application readiness barrier, and
`disconnect` closes a session rather than enforcing a partition. Automatic
reconnection can restore it if enabled. Time and TCP scheduling remain real.

## Host-managed module lifetime

`hotload.loadWith` acquires a host lease outside the registry lock. The host
must allowlist identities and verify image provenance and compatibility before
executing code. This Zig vtable is not a stable cross-compiler C ABI. An
adapter can bridge a native ABI, but otpz never resolves arbitrary file paths.
A bare `load` is a borrowed vtable; it cannot substitute for a leased registration
of the same version. Each successful acquisition needs an independent reference
because a duplicate or racing install may immediately release its own handle.

Publication transfers the lease only after registry allocation succeeds.
Startup reservations, actor membership through termination and active upgrades
protect the resident version. Purge detaches the version under the mutex and
runs the host release callback after unlocking. Node teardown releases remaining
leases after scheduler shutdown. The host trampoline must outlive the image,
be thread-safe and infallible, and not reenter a tearing-down node. The host
must track any code references outside the registry, including background work;
releasing a registry lease alone does not prove a library can be unmapped.

## Local release plans

`release.plan` reuses the application startup dependency walk. Unlike startup,
a release cannot implicitly depend on an already-running application outside
the manifest. Duplicate names, missing prerequisites, multiple inclusion,
cycles and overlapping PID sets fail before scheduler dispatch. The walk
preserves declared included-sibling order and visits shared prerequisites
once. Downgrade reverses the resulting application order and swaps version
pairs, retaining PID order within each step. IDs need not be consecutive.

`release.apply` borrows the graph, PID slices and direction-specific payloads
through return. It converts ordered steps to `hotload.changeGroups`, not a
sequence of independently committed `changeCode` calls. A later failure
therefore discards earlier candidates without requiring inverse callbacks.
Dependency order governs preparation and commit, not visibility of intermediate
state: hooks cannot query earlier candidates. No controller lock is held and
no actor ownership is inferred. A supervisor restart can invalidate a manifest;
refresh PID membership and versions before retrying. The 256-target limit is
shared by the entire plan, not multiplied by the number of applications.

## Typed migration boundary

`hotload.changeCode` rejects scheduler callers, including inspection callbacks
that have no current actor. One scheduler turn validates 1–256 distinct local
PIDs, hooks and source versions before suspending any participant. Only
`waiting_mailbox` is safe: a yielded callback can retain a pointer into live
state. Duplicate checks are quadratic but bounded. Larger batches require
separate transactions, with no atomicity across them.

Each adapter stages a new value of the same compiled Zig type. Allocation
failure destroys the unstaged candidate; preparation failure unwinds earlier
candidates in reverse order. After all preparations succeed, infallible swaps,
old-state cleanup and version updates finish before mailbox dispatch resumes.
Prior suspension flags are restored on both paths. State-machine names and
timer tokens stay outside the swap. The EDF registry and purge rules are
independent of these per-process versions.

Atomicity is relative to scheduler dispatch, not independent reads spanning
multiple turns. Hooks and destructors must be short, nonblocking and
non-reentrant. Zig const pointers do not guarantee deep immutability; sharing
owned buffers without independent lifetime management, external side effects
and native panics are outside the rollback guarantee.

## Crash snapshot boundary

A node preallocates a bounded ring when enabled. `finishProc` copies only
numeric metadata and closed enums before mailbox, trace and relation teardown.
Reads copy at most 64 records in scheduler order, oldest first within the
requested suffix. `total` counts all captured exits including overwritten ones.
Serialization and file I/O occur outside the scheduler in the observer or
external exporter. No API accepts a remote filesystem path. Protect the
observer: IDs, timing and workload counts are still operational information.

## Trace retention and inspection

The local `sys` API and observer share one lazily allocated ring per traced
process. The configured limit changes logical retention, not the 256-slot
allocation. Kind and sender checks precede timestamping and sequence assignment.
A scheduler callback copies the newest requested entries without enqueueing
an observable system message. Snapshots contain only sequence, timestamp,
kind, sender and reference. They own no process memory. Disable or process
exit releases the ring. The CLI cannot change filters or enable tracing.

## Metrics collection

The scheduler accumulates idle time around condition waits, not every context
switch. The existing process scan computes current mailbox and arena pressure.
Scrapes are O(live processes); formatting happens outside the scheduler.
Synchronous calls use monotonic timestamps. A short lock protects disjoint
histogram bins and the saturating nanosecond sum. Snapshot conversion makes
counts cumulative; the total includes values beyond the last finite bound.
Prometheus export omits dynamic keys to bound cardinality. Individual counters
and the histogram are not a single point-in-time transaction.

## Logging and crash reports

An atomic level check precedes formatting. The logger mutex serializes use of
lazy scratch space, observer retention, capture and handler calls. Redaction
precedes both encoders. Handler failures increment a counter without stopping
later handlers. Supervisor reports identify the child and supervisor and note
restart-limit escalation. Application reports identify a failed top supervisor
and application. Reports use reason categories, not raw exit messages, process
state or mailbox contents. These are diagnostic events, not durable crash dumps.

## Runtime model

- **Cooperative fiber scheduler**: each `Node` owns one scheduler OS thread and
  a run queue of processes. A process is a stackful fiber (`fiber.zig`, saved
  callee-saved registers and stack pointer, aarch64/x86_64) running on a
  lazily allocated slab-pooled stack (default 64 KiB; `SpawnOptions.stack_bytes`
  selects a larger/smaller stack). Stacks are recycled on exit and slabs grow
  on demand; `Proc` structs use a lazy chunked allocator so a large
  `max_procs` (default 262,144) has no upfront cost. Fibers yield on receive,
  call wait, when the reduction budget (`NodeOptions.reduction_budget`, default
  4000) is exhausted, or explicitly via `runtime.yield`/`bumpReductions`.
  Timers live in a per-node min-heap; external threads and the distribution
  layer post commands through a bounded ingress queue and wait on condition
  variables. Mailboxes have four priority lanes (`max > high > normal > low`,
  FIFO per lane), a configurable bound with `drop_new`/`drop_oldest` overflow
  policy, and support selective receive (`runtime.receive`) with timeout and
  payload predicates.
- **Messages are EDF bytes** everywhere (local and remote). Each process has a
  priority-lane mailbox of `Envelope`s (FIFO per lane); senders enqueue encoded
  payloads. Payload and
  message buffers come from size-class pools, and benchmarks use reusable
  `edf.Buffer` encoders. Event fan-out shares one ref-counted encoded payload
  (`runtime.SharedPayload`) across local subscribers.
- **Calls** allocate a caller-owned `PendingCall` slot keyed by `Ref` in
  `Node.pending`. When the callee replies, the slot is completed directly and
  the waiting fiber is made runnable; on timeout the ref is removed and late
  replies are freed. Target death completes pending calls with `NoProcess`.
- **Memory**: process structs come from a lazy chunked allocator and fiber
  stacks from a lazy slab pool per size class (recycled on exit), all released
  in `Node.deinit()`. The node allocator owns dynamic mailboxes, names, trace
  rings and event subscriptions.
- **Exit signals**: abnormal reasons stop the target (running `terminate`);
  graceful reasons are ignored unless `trap_exit`, in which case the behaviour
  receives `handle_exit`. Supervisors use monitors, not links.
- **Supervision**: children are started in spec order and monitored; on DOWN the
  strategy restarts per `RestartType.shouldRestart` (permanent always,
  transient only abnormal, temporary never) and `max_restarts` per
  `max_seconds`; exceeding intensity stops children in reverse order and exits
  the supervisor with `shutdown_reason("reached_max_restart_intensity")`.
  Dynamic specs (`startDynamicChild`, `terminateChildById`, `restartChild`,
  `deleteChild`) address slots by id under one_for_one/one_for_all/rest_for_one;
  stopping sends `shutdown`, waits up to `shutdown_ms`, then brutally kills and
  waits for death before replying. `auto_shutdown` stops the supervisor with
  reason `shutdown` when significant children terminate without being restarted.
- **Applications**: a per-node controller process tracks records
  (loaded/starting/running/stopping), monitors each top supervisor, keeps the
  global env map and per-app layered env (`runtime > config > App.env`
  defaults), and derives node shutdown from `permanent`/`transient` failures.
  Starts validate dependency/include graphs (cycles rejected), start included
  apps in declaration order (as sibling supervisors under the controller),
  run phases, and roll back started parts on failure. `ensureAllStarted`
  topologically orders the supplied apps. Stops run `prep_stop` once, stop and
  wait for the top process, run `stop`, then stop included apps in reverse
  order; directly stopping an included app while its parent runs is rejected.
  Node shutdown invokes `prep_stop`/`stop` best-effort in reverse start order.
- **Events / pub-sub**: `events.Manager` tracks owned event names, local
  subscriber lists and remote consumer nodes. Local delivery fans out to
  subscriber mailboxes; distributed delivery shares one `event_sub` subscription
  per (event, consumer node), acknowledged by `event_sub_ack`, and sends one
  `event_send` delivery frame per subscribed consumer node. Exiting processes
  unsubscribe automatically.
- **Distribution**: `Node.id` is a hash of the node name; `connect` exchanges
  authenticated hellos and registers bidirectional peers. Framed TCP
  messages carry `hello`, `deliver`, `bye` and event frames; each peer has a
  dedicated reader thread. Replies route by `from.node`, and remote pids are
  resolved through the peer table.
- **Hot loading**: module versions are stored per name; processes hold their
  vtable and EDF-encoded state; `upgrade` enqueues `system` envelopes that
  trigger `code_change`/`migrate` and registry bookkeeping; `purge` removes
  only unreferenced old versions. See [OTP code management](https://www.erlang.org/doc/apps/kernel/code.html).

  Each name has a current and at most one old version. Under the registry
  mutex, start reserves a PID slot and pins the selected version. The scheduler
  publishes the PID before initialization can run. Spawn failure cancels the
  reservation; destruction releases the PID after termination. Never hold the
  registry mutex across scheduler dispatch or migration callbacks.

  An upgrade snapshots old PIDs and claims a per-module request reference.
  Each actor checks the reference and deadline before preparing and again
  before publication. The old PID pins both versions during preparation:
  a third load requires retiring the old version first. Re-find entries after
  unlocking because other module loads may move registry storage. Reserve
  destination capacity (including concurrent starts) before transferring
  membership, vtable and state under the lock. Only then count a migration.
  Delivery failure, exit, timeout or callback error is not success. Recovery
  is per actor, not a distributed or module-wide rollback.

- **Sys debug protocol**: `.system` envelopes (priority `.max`, EDF wire
  with a magic discriminator, leaving hotload's empty system payload intact)
  carry `get_status`/`get_state`/`replace_state`/`suspend`/`resume`/`trace`/
  `get_log`. `Behavior.VTable.handle_system` lets behaviours answer; generic
  control ops dispatch at runtime for behaviours without hooks. Suspended
  processes dequeue only control messages (`.system`, `.stop`, untrappable
  exit) while normal mailboxes stay queued. State hooks cover `gen_server`
  (EDF state or `sys_get_state`/`sys_set_state`), `gen_statem` (state name +
  data + transition trace), supervisors and the application controller.
  Trace rings are lazily allocated and freed on disable or process exit.
- **Observer**: `inspect.zig` takes scheduler-consistent, schema-versioned
  snapshots of the process table (including cumulative reductions, estimated
  memory, mailbox lanes and link/monitor/child relations), applications,
  supervision trees, events, registries, dist peers, modules, metrics and the
  log ring via `Node.runOnScheduler`. Process lists support filtering, sorting
  and pagination. `observer.zig` runs a thread-per-connection HTTP listener
  serving a JSON API (`/api/overview`, `/api/registry`, ...) and an embedded
  Voyager-inspired UI. Mutating endpoints are gated by `Options.read_only`.

## Distribution wire v1

All integers are little-endian. Each frame is `[u32 body_len][u8 type][body]`.
If configured, mutual TLS 1.3 precedes all frames. Otherwise this is plain TCP:
the handshake proves cookie possession but does not secure later traffic.
No protocol or transport fallback is permitted.

1. Dialer sends hello (1); acceptor replies with its own. Body: `OTPZ`,
   `u8 version=1`, `u32 capabilities` (bits 0–2 required for HMAC,
   lifecycle and process relations), `u32 max_frame`, 32 secure random bytes, `u16 name_len`, `u64 incarnation`,
   1–1024 name bytes. The smaller advertised frame limit wins.
2. Dialer sends proof (8), then acceptor verifies and responds with proof (8).
   Each body is a 32-byte HMAC-SHA256 keyed by the cookie over `otpz/client`
   or `otpz/server` followed by the dialer and acceptor hello bodies in order.
   Reject mismatched proofs, legacy hellos and unsupported versions.
3. Application frames: deliver (2, layout in `src/dist.zig`), bye (3), event
   subscribe (4), unsubscribe (5), send (6), subscription ack (7). Event names
   use `u16 len` and bytes. Send prepends `u32 node, u64 pid` and appends
   `u32 payload_len` plus EDF bytes. Empty ping (9) and pong (10) are handled
   by peer readers. Unknown types close the connection.
4. Relation (11), operation (12) and result (13) carry EDF `Signal`,
   `{ref, op}` and `{ref, result}` respectively. See `src/remote.zig`. Terminal
   signals must match a live relation. The scheduler installs a spawned child's
   relation before the child runs, and the caller's half before waking it.
   A control timeout closes the session to clean up uncertain relations; it
   does not imply rollback of a remote operation.

5. Optional capability bit 3 enables group updates (14). The body is
   `[u64 process_id][u32 absolute_count][1–128 group bytes]`. The source
   node is the authenticated session, never a field chosen by the sender.
   Peers without the capability exchange no group frames. A zero count
   withdraws membership. Only local counts are advertised, including on
   connection establishment. The receiving scheduler discards old session
   state on withdrawal and ignores superseded readers. The view converges
   per direct peer; it is neither transitive nor a cluster-wide atomic view.

An authenticated peer has a stable name hash, a random startup incarnation
and a connection reference local to each endpoint. PID and reference counters
start in randomized ranges to avoid reuse across restarts without widening EDF.
Treat these IDs as opaque, not sequential across boots. Publication, delivery
and withdrawal run on the scheduler. Only the current session can withdraw
its peer; replacement fails the old calls before notifying local subscribers.
The dialer optionally retries the same address and node ID. It never replays
messages. Event subscriptions are renewed, not event history.

`NodeOptions.distribution` defaults to `max_frame` 16 MiB per body, `max_peers`
256 including handshakes, `max_queued_bytes` 32 MiB per peer including active
and waiting frame writes (headers included), `connect_ms` and `handshake_ms`
5000 each. Handshake frames have separate fixed bounds. Oversized inbound frames
close the connection before body allocation. Local frame or queue overflow
rejects the send without dropping the peer. Payload encoding happens before
write admission; this is not a limit on application allocations.

## Deliberate simplifications

v0.2.0 closed the behaviour/supervision gaps (`gen_statem`, dynamic specs by
id, `auto_shutdown`/significant children, lifecycle phases/hooks/included apps,
layered env, and the `sys` protocol). Remaining simplifications:

- No per-process heap/GC (allocator is the node's allocator).
- Cooperative scheduling on a single thread per node (no work stealing or
  parallel process execution). Preemption is reduction-budget based; a tight
  loop that never calls runtime functions must call `runtime.bumpReductions` or
  `runtime.yield` to stay cooperative. Stacks are pooled by size (lazy slabs)
  rather than growing mid-execution.
- EDF v1 supports `std.StringHashMap` and `std.StringHashMapUnmanaged`.
  Other key types need entry lists. Order is unspecified; duplicate keys are
  rejected. Release borrowed decodes with `edf.deinitBorrowed`.
- Remote process operations require a direct connection. The receiving node
  explicitly authorizes spawn and stop; neither can be sent as mailbox control.
- `gen_server` sends decode failures silently (no reply → caller times out)
  rather than crashing the server.
